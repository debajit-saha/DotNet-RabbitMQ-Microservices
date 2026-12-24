using System.Text;
using RabbitMQ.Client;
using RabbitMQ.Client.Events;
using RabbitMQ.Infrastructure.Connections;

namespace NotificationService.API.Messaging;

public class NotificationDirectConsumer : BackgroundService
{
    private readonly RabbitMqConnectionProvider _connectionProvider;
    private IChannel? _channel;

    public NotificationDirectConsumer(RabbitMqConnectionProvider connectionProvider)
    {
        _connectionProvider = connectionProvider;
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
            autoDelete: false);

        // Declare the durable notification queue.
        await _channel.QueueDeclareAsync(
            queue: "notification-direct-queue",
            durable: true,
            exclusive: false,
            autoDelete: false,
            arguments: null);

        // Bind the notification queue to order.created messages.
        await _channel.QueueBindAsync(
            queue: "notification-direct-queue",
            exchange: "order-direct-exchange",
            routingKey: "order.created");

        var consumer = new AsyncEventingBasicConsumer(_channel);
        consumer.ReceivedAsync += async (_, args) =>
        {
            try
            {
                var message = Encoding.UTF8.GetString(args.Body.ToArray());
                Console.WriteLine($"Direct notification ({args.RoutingKey}): {message}");

                await _channel.BasicAckAsync(args.DeliveryTag, multiple: false);
            }
            catch (Exception ex)
            {
                Console.WriteLine($"Direct notification processing failed: {ex.Message}");

                await _channel.BasicNackAsync(
                    args.DeliveryTag,
                    multiple: false,
                    requeue: true);
            }
        };

        await _channel.BasicConsumeAsync(
            queue: "notification-direct-queue",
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
