using RabbitMQ.Infrastructure;
using NotificationService.API.Messaging;

DotEnvLoader.Load();

var builder = WebApplication.CreateBuilder(args);

// Run the direct, fanout, and topic notification consumers as background services.
builder.Services.AddControllers();
builder.Services.AddRabbitMqConnection();
builder.Services.AddHostedService<NotificationDirectConsumer>();
builder.Services.AddHostedService<NotificationFanoutConsumer>();
builder.Services.AddHostedService<NotificationTopicConsumer>();

var app = builder.Build();

app.UseHttpsRedirection();

app.UseAuthorization();

app.MapControllers();

app.Run();
