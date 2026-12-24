using Microsoft.Extensions.Configuration;
using Microsoft.Extensions.Hosting;
using RabbitMQ.Client;
using RabbitMQ.Infrastructure.Configuration;

namespace RabbitMQ.Infrastructure.Connections;

/// <summary>Owns one RabbitMQ TCP connection per application process. Consumers create their own channels.</summary>
public sealed class RabbitMqConnectionProvider : IHostedService, IAsyncDisposable
{
    private readonly RabbitMqOptions _options;
    private IConnection? _connection;

    public RabbitMqConnectionProvider(IConfiguration configuration)
    {
        _options = new RabbitMqOptions
        {
            HostName = configuration["RabbitMQ:HostName"] ?? "localhost",
            Port = int.TryParse(configuration["RabbitMQ:Port"], out var port) ? port : 5672,
            UserName = configuration["RabbitMQ:UserName"] ?? "guest",
            Password = configuration["RabbitMQ:Password"] ?? "guest",
            VirtualHost = configuration["RabbitMQ:VirtualHost"] ?? "/"
        };
    }

    public IConnection Connection => _connection
        ?? throw new InvalidOperationException("RabbitMQ connection has not been initialized.");

    public async Task StartAsync(CancellationToken cancellationToken)
    {
        var factory = new ConnectionFactory
        {
            HostName = _options.HostName,
            Port = _options.Port,
            UserName = _options.UserName,
            Password = _options.Password,
            VirtualHost = _options.VirtualHost,
            AutomaticRecoveryEnabled = true,
            TopologyRecoveryEnabled = true,
            NetworkRecoveryInterval = TimeSpan.FromSeconds(10)
        };

        var delay = TimeSpan.FromSeconds(5);
        while (!cancellationToken.IsCancellationRequested)
        {
            try
            {
                _connection = await factory.CreateConnectionAsync(cancellationToken);
                Console.WriteLine("RabbitMQ connection established.");
                return;
            }
            catch (Exception ex) when (!cancellationToken.IsCancellationRequested)
            {
                Console.WriteLine($"RabbitMQ unavailable: {ex.Message}. Retrying in {delay.TotalSeconds}s.");
                await Task.Delay(delay, cancellationToken);
            }
        }
    }

    public async Task StopAsync(CancellationToken cancellationToken)
    {
        if (_connection is not null)
        {
            await _connection.DisposeAsync();
            _connection = null;
        }
    }

    public async ValueTask DisposeAsync()
    {
        if (_connection is not null)
            await _connection.DisposeAsync();
    }
}
