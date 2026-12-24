using OrderService.API.Messaging;
using RabbitMQ.Infrastructure;

DotEnvLoader.Load();

var builder = WebApplication.CreateBuilder(args);

// Register the API endpoints, development documentation, and shared RabbitMQ publisher.
builder.Services.AddControllers();
builder.Services.AddEndpointsApiExplorer();
builder.Services.AddSwaggerGen();

builder.Services.AddRabbitMqConnection();
builder.Services.AddSingleton<RabbitMqService>();
builder.Services.AddHostedService(sp => sp.GetRequiredService<RabbitMqService>());

var app = builder.Build();

if (app.Environment.IsDevelopment())
{
    // Keep Swagger endpoints out of production environments.
    app.UseSwagger();
    app.UseSwaggerUI();
}

app.UseHttpsRedirection();

app.UseAuthorization();

app.MapControllers();

app.Run();
