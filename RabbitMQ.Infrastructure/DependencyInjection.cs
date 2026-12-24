using Microsoft.Extensions.DependencyInjection;
using RabbitMQ.Infrastructure.Connections;

namespace RabbitMQ.Infrastructure;

public static class DependencyInjection
{
    public static IServiceCollection AddRabbitMqConnection(this IServiceCollection services)
    {
        services.AddSingleton<RabbitMqConnectionProvider>();
        services.AddHostedService(sp => sp.GetRequiredService<RabbitMqConnectionProvider>());
        return services;
    }
}
