
using InventoryService.API.Data;
using RabbitMQ.Client;
using RabbitMQ.Client.Events;
using RabbitMQ.Infrastructure.Connections;
using System.Text;
using System.Threading.Channels;

namespace InventoryService.API.Messaging;

public class InventoryDirectConsumer : BackgroundService
{
    private readonly RabbitMqConnectionProvider _connectionProvider;
    private readonly InventoryMessageProcessor _messageProcessor;
    private IChannel? _channel;

    public InventoryDirectConsumer(RabbitMqConnectionProvider connectionProvider, InventoryMessageProcessor messageProcessor)
    {
        _connectionProvider = connectionProvider;
        _messageProcessor = messageProcessor;
    }

    protected override async Task ExecuteAsync(CancellationToken stoppingToken)
    {
        _channel = await _connectionProvider.Connection.CreateChannelAsync(cancellationToken: stoppingToken);

        await _channel.BasicQosAsync(
            prefetchSize: 0,
            prefetchCount: 1,
            global: false);

        // Declare the direct exchange.
        await _channel.ExchangeDeclareAsync(
            exchange: "order-direct-exchange",
            type: ExchangeType.Direct,
            durable: true,
            autoDelete: false
        );

        // Declare the durable inventory queue.
        await _channel.QueueDeclareAsync(
            queue: "order-created-queue",
            durable: true,
            exclusive: false,
            autoDelete: false,
            arguments: null
        );

        // Bind only order.created messages from the direct exchange to this queue.
        await _channel.QueueBindAsync(
            queue: "order-created-queue",
            exchange: "order-direct-exchange",
            routingKey: "order.created"
        );

        var arguments = new Dictionary<string, object?>
        {
            ["x-queue-type"] = "quorum",
            ["x-quorum-initial-group-size"] = 3
        };

        await _channel.QueueDeclareAsync(
            queue: "inventory-ha-queue",
            durable: true,
            exclusive: false,
            autoDelete: false,
            arguments: arguments
        );

        var consumer = new AsyncEventingBasicConsumer(_channel);

        consumer.ReceivedAsync += async (sender, eventArgs) =>
        {
            try
            {
                var body = eventArgs.Body.ToArray();
                var message = Encoding.UTF8.GetString(body);

                Console.WriteLine("Order received!");
                Console.WriteLine(message);

                // Simulate successful message processing.
                var messageId = eventArgs.BasicProperties.MessageId;
                if (string.IsNullOrWhiteSpace(messageId))
                    throw new InvalidOperationException("MessageId is required for idempotent processing.");

                var firstDelivery = await _messageProcessor.TryProcessAsync(
                    "InventoryService:order-created-queue", messageId);
                if (!firstDelivery)
                    Console.WriteLine($"Duplicate message skipped: {messageId}");

                // Manual acknowledgement removes the message only after processing succeeds.
                await _channel.BasicAckAsync(
                    deliveryTag: eventArgs.DeliveryTag,
                    multiple: false);
            }
            catch (Exception ex)
            {
                Console.WriteLine($"Processing failed: {ex.Message}");

                // Requeue failed messages so this consumer can attempt them again.
                await _channel.BasicNackAsync(
                    deliveryTag: eventArgs.DeliveryTag,
                    multiple: false,
                    requeue: true);
            }
        };

        await _channel.BasicConsumeAsync(
            queue: "order-created-queue",
            autoAck: false,
            consumer: consumer,
            cancellationToken: stoppingToken);

        Console.WriteLine("Inventory Service is listening for orders.");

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
