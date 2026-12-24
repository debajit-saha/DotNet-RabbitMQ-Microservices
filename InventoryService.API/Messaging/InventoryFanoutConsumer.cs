using System.Text;
using RabbitMQ.Client;
using RabbitMQ.Client.Events;
using RabbitMQ.Infrastructure.Connections;
using InventoryService.API.Data;

namespace InventoryService.API.Messaging;

public class InventoryFanoutConsumer : BackgroundService
{
    private readonly RabbitMqConnectionProvider _connectionProvider;
    private readonly InventoryMessageProcessor _messageProcessor;
    private IChannel? _channel;

    public InventoryFanoutConsumer(RabbitMqConnectionProvider connectionProvider, InventoryMessageProcessor messageProcessor)
    {
        _connectionProvider = connectionProvider;
        _messageProcessor = messageProcessor;
    }

    protected override async Task ExecuteAsync(
        CancellationToken stoppingToken)
    {
        var channelOptions = new CreateChannelOptions(
            publisherConfirmationsEnabled: true,
            publisherConfirmationTrackingEnabled: true
        );

        _channel = await _connectionProvider.Connection.CreateChannelAsync(
            channelOptions,
            stoppingToken
        );

        // Limit each consumer to one unacknowledged message at a time.
        await _channel.BasicQosAsync(
            prefetchSize: 0,
            prefetchCount: 1,
            global: false
        );

        // Declare exchanges.

        // Fanout exchange: broadcast new order events to every bound queue.
        await _channel.ExchangeDeclareAsync(
            exchange: "order-fanout-exchange",
            type: ExchangeType.Fanout,
            durable: true,
            autoDelete: false
        );

        // Dead-letter exchange: route permanently failed messages to the dead-letter queue.
        await _channel.ExchangeDeclareAsync(
            exchange: "order-dlx",
            type: ExchangeType.Direct,
            durable: true,
            autoDelete: false
        );

        // Retry exchange: route expired retry messages back to the main queue.
        await _channel.ExchangeDeclareAsync(
            exchange: "inventory-retry-exchange",
            type: ExchangeType.Direct,
            durable: true,
            autoDelete: false
        );

        // Declare queues.

        // Main inventory queue: dead-letter rejected messages when retries are exhausted.
        var inventoryArguments = new Dictionary<string, object?>
        {
            ["x-dead-letter-exchange"] = "order-dlx",
            ["x-dead-letter-routing-key"] = "inventory.failed"
        };

        await _channel.QueueDeclareAsync(
            queue: "inventory-queue",
            durable: true,
            exclusive: false,
            autoDelete: false,
            arguments: inventoryArguments
        );


        // Retry queue: hold failed messages for 10 seconds.
        // Expired messages are routed back to the inventory queue through the retry exchange.
        var retryArguments = new Dictionary<string, object?>
        {
            ["x-message-ttl"] = 10000,
            ["x-dead-letter-exchange"] = "inventory-retry-exchange",
            ["x-dead-letter-routing-key"] = "inventory.retry"
        };

        await _channel.QueueDeclareAsync(
            queue: "inventory-retry-queue",
            durable: true,
            exclusive: false,
            autoDelete: false,
            arguments: retryArguments
        );


        // Dead-letter queue: store messages that exhaust retries.
        await _channel.QueueDeclareAsync(
            queue: "inventory-dlq",
            durable: true,
            exclusive: false,
            autoDelete: false
        );

        // Bind queues to exchanges.

        // Bind the inventory queue to all order events from the fanout exchange.
        await _channel.QueueBindAsync(
            queue: "inventory-queue",
            exchange: "order-fanout-exchange",
            routingKey: ""
        );

        // Bind the inventory queue to expired retry messages.
        await _channel.QueueBindAsync(
            queue: "inventory-queue",
            exchange: "inventory-retry-exchange",
            routingKey: "inventory.retry"
        );

        // Bind the dead-letter queue to permanently failed inventory messages.
        await _channel.QueueBindAsync(
            queue: "inventory-dlq",
            exchange: "order-dlx",
            routingKey: "inventory.failed"
        );

        // Configure the consumer with delayed retries and dead-lettering on failure.
        var inventoryConsumer = new AsyncEventingBasicConsumer(_channel);

        const int maxRetries = 3;

        inventoryConsumer.ReceivedAsync += async (sender, args) =>
        {
            try
            {
                var message = Encoding.UTF8.GetString(args.Body.ToArray());

                Console.WriteLine($"Inventory received: {message}");

                // Read message metadata from RabbitMQ properties, not the order payload.
                var messageId = args.BasicProperties.MessageId;
                var correlationId = args.BasicProperties.CorrelationId;
                var contentType = args.BasicProperties.ContentType;
                var eventType = args.BasicProperties.Type;

                Console.WriteLine($"Message ID: {messageId}");
                Console.WriteLine($"Correlation ID: {correlationId}");
                Console.WriteLine($"Content Type: {contentType}");
                Console.WriteLine($"Event Type: {eventType}");

                // Simulate business processing.
                // Replace this with your actual inventory operation.
                // throw new Exception("Simulated database failure");

                if (string.IsNullOrWhiteSpace(messageId))
                    throw new InvalidOperationException("MessageId is required for idempotent processing.");

                var firstDelivery = await _messageProcessor.TryProcessAsync(
                    "InventoryService:inventory-queue", messageId);

                if (!firstDelivery)
                    Console.WriteLine($"Duplicate inventory message skipped: {messageId}");

                // ACK only after the idempotency record (and business transaction) commits.
                await _channel.BasicAckAsync(
                    args.DeliveryTag,
                    multiple: false);
            }
            catch (Exception ex)
            {
                Console.WriteLine($"Processing failed: {ex.Message}");

                var headers = args.BasicProperties.Headers;

                var retryCount = 0;

                if (headers != null && headers.TryGetValue("x-retry-count", out var value))
                {
                    retryCount = Convert.ToInt32(value);
                }

                if (retryCount < maxRetries)
                {
                    var newRetryCount = retryCount + 1;
                    var retryHeaders = args.BasicProperties.Headers is null
                        ? new Dictionary<string, object?>()
                        : new Dictionary<string, object?>(args.BasicProperties.Headers);

                    // Retain application headers while recording this retry attempt.
                    retryHeaders["x-retry-count"] = newRetryCount;

                    var properties = new BasicProperties
                    {
                        MessageId = args.BasicProperties.MessageId,
                        CorrelationId = args.BasicProperties.CorrelationId,
                        ContentType = args.BasicProperties.ContentType,
                        Type = args.BasicProperties.Type,
                        AppId = args.BasicProperties.AppId,
                        Timestamp = args.BasicProperties.Timestamp,
                        DeliveryMode = DeliveryModes.Persistent,
                        Headers = retryHeaders
                    };

                    // Publish to the retry queue through the default exchange with confirmations.
                    await _channel.BasicPublishAsync(
                        exchange: "",
                        routingKey: "inventory-retry-queue",
                        mandatory: true,
                        basicProperties: properties,
                        body: args.Body
                    );

                    // Acknowledge original only after retry publish succeeds.
                    await _channel.BasicAckAsync(
                        args.DeliveryTag,
                        multiple: false);

                    Console.WriteLine(
                        $"Message moved to retry queue. Retry: {newRetryCount}");
                }
                else
                {
                    // Retry limit reached.
                    // Existing main queue DLX will route it to the DLQ.
                    await _channel.BasicNackAsync(
                        args.DeliveryTag,
                        multiple: false,
                        requeue: false);

                    Console.WriteLine("Maximum retries reached. Sent to DLQ.");
                }
            }
        };

        // Start consuming with manual acknowledgements.
        await _channel.BasicConsumeAsync(
            queue: "inventory-queue",
            autoAck: false,
            consumer: inventoryConsumer,
            cancellationToken: stoppingToken);

        // Keep the consumer running until the host requests shutdown.
        await Task.Delay(
            Timeout.Infinite,
            stoppingToken);
    }

    public override async Task StopAsync(CancellationToken cancellationToken)
    {
        // Stop the consumer loop before disposing its channel. The shared connection
        // is owned by RabbitMqConnectionProvider and must not be disposed here.
        await base.StopAsync(cancellationToken);
        if (_channel is not null)
            await _channel.DisposeAsync();
    }
}