using System.Text;
using RabbitMQ.Client;
using RabbitMQ.Client.Events;
using RabbitMQ.Infrastructure.Connections;

namespace NotificationService.API.Messaging;

public class NotificationFanoutConsumer : BackgroundService
{
    private readonly RabbitMqConnectionProvider _connectionProvider;
    private IChannel? _channel;

    public NotificationFanoutConsumer(RabbitMqConnectionProvider connectionProvider)
    {
        _connectionProvider = connectionProvider;
    }

    protected override async Task ExecuteAsync(
        CancellationToken stoppingToken)
    {
        _channel = await _connectionProvider.Connection.CreateChannelAsync(
            cancellationToken: stoppingToken);

        await _channel.BasicQosAsync(
            prefetchSize: 0,
            prefetchCount: 1,
            global: false);

        // 1. DECLARE EXCHANGES
        await _channel.ExchangeDeclareAsync(
            exchange: "order-fanout-exchange",
            type: ExchangeType.Fanout,
            durable: true,
            autoDelete: false
        );

        // 2. DECLARE QUEUES
        await _channel.QueueDeclareAsync(
            queue: "notification-queue",
            durable: true,
            exclusive: false,
            autoDelete: false,
            arguments: null
        );

        // 3. CREATE BINDINGS
        await _channel.QueueBindAsync(
            queue: "notification-queue",
            exchange: "order-fanout-exchange",
            routingKey: ""
        );

        // 4. CONFIGURE THE CONSUMER
        var notificationConsumer = new AsyncEventingBasicConsumer(_channel);

        notificationConsumer.ReceivedAsync += async (sender, args) =>
        {
            try
            {
                var message = Encoding.UTF8.GetString(
                    args.Body.ToArray());

                Console.WriteLine(
                    $"Notification received: {message}");

                await _channel.BasicAckAsync(
                    args.DeliveryTag,
                    multiple: false);
            }
            catch (Exception ex)
            {
                Console.WriteLine(ex.Message);

                await _channel.BasicNackAsync(
                    args.DeliveryTag,
                    multiple: false,
                    requeue: true);
            }
        };

        // 5. START CONSUMING
        await _channel.BasicConsumeAsync(
            queue: "notification-queue",
            autoAck: false,
            consumer: notificationConsumer,
            cancellationToken: stoppingToken);

        // Keep the background service alive until the host requests shutdown.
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