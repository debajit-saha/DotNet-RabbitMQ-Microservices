using RabbitMQ.Client;
using System.Text;
using RabbitMQ.Infrastructure.Connections;

namespace OrderService.API.Messaging;

public class RabbitMqService : IHostedService, IAsyncDisposable
{
    private readonly RabbitMqConnectionProvider _connectionProvider;
    private IChannel? _channel;
    private readonly SemaphoreSlim _publishLock = new(1, 1);
    private int _disposed;

    public RabbitMqService(RabbitMqConnectionProvider connectionProvider)
    {
        _connectionProvider = connectionProvider;
    }

    public async Task StartAsync(CancellationToken cancellationToken = default)
    {
        var channelOptions = new CreateChannelOptions(
             publisherConfirmationsEnabled: true,
             publisherConfirmationTrackingEnabled: true
        );

        _channel = await _connectionProvider.Connection.CreateChannelAsync(
            channelOptions,
            cancellationToken);

        // Declare exchanges. Queues and bindings are configured by the consumers.
        // Direct exchange: route messages by an exact routing-key match.
        await _channel.ExchangeDeclareAsync(
            exchange: "order-direct-exchange",
            type: ExchangeType.Direct,
            durable: true,
            autoDelete: false);

        // Fanout exchange: broadcast messages to every bound queue.
        await _channel.ExchangeDeclareAsync(
           exchange: "order-fanout-exchange",
           type: ExchangeType.Fanout,
           durable: true,
           autoDelete: false);

        // Topic exchange: route messages using routing-key patterns.
        await _channel.ExchangeDeclareAsync(
           exchange: "ecommerce-topic-exchange",
           type: ExchangeType.Topic,
           durable: true,
           autoDelete: false);
    }

    public Task StopAsync(CancellationToken cancellationToken) => Task.CompletedTask;

    public async ValueTask DisposeAsync()
    {
        // Both DI registrations share this instance, so cleanup must run only once.
        if (Interlocked.Exchange(ref _disposed, 1) != 0)
            return;

        if (_channel is not null)
            await _channel.DisposeAsync();
        _publishLock.Dispose();
    }

    public Task PublishDirectAsync(string message, string messageId, string correlationId)
    {
        return PublishAsync(
            exchange: "order-direct-exchange",
            routingKey: "order.created",
            message: message,
            messageId: messageId,
            correlationId: correlationId
        );
    }

    public Task PublishFanoutAsync(string message, string messageId, string correlationId)
    {
        // Fanout exchanges broadcast to every bound queue and ignore the routing key.
        return PublishAsync(
            exchange: "order-fanout-exchange",
            routingKey: "",
            message: message,
            messageId: messageId,
            correlationId: correlationId
        );
    }

    public Task PublishTopicAsync(string message, string messageId, string correlationId)
    {
        // The topic routing key allows consumers to bind to selected event patterns.
        return PublishAsync(
            exchange: "ecommerce-topic-exchange",
            routingKey: "order.created",
            message: message,
            messageId: messageId,
            correlationId: correlationId
        );
    }

    private async Task PublishAsync(
        string exchange,
        string routingKey,
        string message,
        string messageId,
        string correlationId)
    {
        var channel = _channel ?? throw new InvalidOperationException("RabbitMQ publisher has not started.");

        await _publishLock.WaitAsync();
        try
        {
        // Set message metadata before publishing the persistent order event.
        var properties = new BasicProperties
        {
            MessageId = messageId,
            CorrelationId = correlationId,
            DeliveryMode = DeliveryModes.Persistent,
            ContentType = "application/json",
            Timestamp = new AmqpTimestamp(DateTimeOffset.UtcNow.ToUnixTimeSeconds()),
            Type = exchange switch
            {
                "order-direct-exchange" => "OrderCreatedDirect",
                "order-fanout-exchange" => "OrderCreatedFanout",
                "ecommerce-topic-exchange" => "OrderCreatedTopic",
                _ => throw new ArgumentException("Unsupported order exchange.", nameof(exchange))
            },
            AppId = "OrderService"
        };

        // Retry transient failures with the SAME MessageId. If RabbitMQ accepted the
        // first attempt but its confirm was lost, the consumer's idempotency check
        // prevents the repeated publish from applying the business operation twice.
        var body = Encoding.UTF8.GetBytes(message);
        const int maxPublishAttempts = 5;

        for (var attempt = 1; attempt <= maxPublishAttempts; attempt++)
        {
            try
            {
                if (!channel.IsOpen)
                    throw new InvalidOperationException("RabbitMQ publisher channel is not open yet.");

                // Publisher confirms + mandatory routing detection are enabled on this channel.
                await channel.BasicPublishAsync(
                    exchange: exchange,
                    routingKey: routingKey,
                    mandatory: true,
                    basicProperties: properties,
                    body: body);
                return;
            }
            catch (Exception ex) when (attempt < maxPublishAttempts)
            {
                var delay = TimeSpan.FromSeconds(Math.Min(attempt * 2, 10));
                Console.WriteLine($"Publish attempt {attempt} failed: {ex.Message}. Retrying in {delay.TotalSeconds}s.");
                await Task.Delay(delay);
            }
        }

        // The final attempt's exception is propagated to the API caller. The outcome
        // may still be unknown if the broker accepted the publish but its confirm was lost.
        }
        finally
        {
            _publishLock.Release();
        }
    }
}
