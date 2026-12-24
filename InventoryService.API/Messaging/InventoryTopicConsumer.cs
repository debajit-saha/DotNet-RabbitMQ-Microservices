using System.Text;
using RabbitMQ.Client;
using RabbitMQ.Client.Events;
using RabbitMQ.Infrastructure.Connections;
using InventoryService.API.Data;

namespace InventoryService.API.Messaging;

public class InventoryTopicConsumer : BackgroundService
{
    private readonly RabbitMqConnectionProvider _connectionProvider;
    private readonly InventoryMessageProcessor _messageProcessor;
    private IChannel? _channel;

    public InventoryTopicConsumer(RabbitMqConnectionProvider connectionProvider, InventoryMessageProcessor messageProcessor)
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

        // Declare the topic exchange.
        await _channel.ExchangeDeclareAsync(
            exchange: "ecommerce-topic-exchange",
            type: ExchangeType.Topic,
            durable: true,
            autoDelete: false);

        // Declare the durable inventory topic queue.
        await _channel.QueueDeclareAsync(
            queue: "inventory-topic-queue",
            durable: true,
            exclusive: false,
            autoDelete: false,
            arguments: null);

        // Bind the queue: '*' matches exactly one word after 'order', such as order.created.
        await _channel.QueueBindAsync(
            queue: "inventory-topic-queue",
            exchange: "ecommerce-topic-exchange",
            routingKey: "order.*");

        var consumer = new AsyncEventingBasicConsumer(_channel);
        consumer.ReceivedAsync += async (_, args) =>
        {
            try
            {
                var message = Encoding.UTF8.GetString(args.Body.ToArray());
                Console.WriteLine($"Inventory topic event ({args.RoutingKey}): {message}");

                var messageId = args.BasicProperties.MessageId;
                if (string.IsNullOrWhiteSpace(messageId))
                    throw new InvalidOperationException("MessageId is required for idempotent processing.");

                var firstDelivery = await _messageProcessor.TryProcessAsync(
                    "InventoryService:inventory-topic-queue", messageId);
                if (!firstDelivery)
                    Console.WriteLine($"Duplicate message skipped: {messageId}");

                await _channel.BasicAckAsync(args.DeliveryTag, multiple: false);
            }
            catch (Exception ex)
            {
                Console.WriteLine($"Inventory topic processing failed: {ex.Message}");

                await _channel.BasicNackAsync(
                    args.DeliveryTag,
                    multiple: false,
                    requeue: true);
            }
        };

        await _channel.BasicConsumeAsync(
            queue: "inventory-topic-queue",
            autoAck: false,
            consumer: consumer,
            cancellationToken: stoppingToken);

        await Task.Delay(Timeout.Infinite, stoppingToken);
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
