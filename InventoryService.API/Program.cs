using InventoryService.API.Data;
using Microsoft.EntityFrameworkCore;
using RabbitMQ.Infrastructure;
using InventoryService.API.Messaging;

DotEnvLoader.Load();

var builder = WebApplication.CreateBuilder(args);

// Run each Inventory consumer as a background service alongside the API host.
builder.Services.AddControllers();
builder.Services.AddRabbitMqConnection();
builder.Services.AddDbContextFactory<InventoryDbContext>(options =>
    options.UseSqlite(builder.Configuration.GetConnectionString("InventoryDb")
        ?? "Data Source=inventory-idempotency.db"));
builder.Services.AddSingleton<InventoryMessageProcessor>();
builder.Services.AddHostedService<InventoryDatabaseInitializer>();
builder.Services.AddHostedService<InventoryDirectConsumer>();
builder.Services.AddHostedService<InventoryFanoutConsumer>();
builder.Services.AddHostedService<InventoryTopicConsumer>();

var app = builder.Build();

app.UseHttpsRedirection();

app.UseAuthorization();

app.MapControllers();

app.Run();

