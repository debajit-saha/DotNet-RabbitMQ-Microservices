using InventoryService.API.Data;
using Microsoft.EntityFrameworkCore;
using RabbitMQ.Infrastructure;
using InventoryService.API.Messaging;

DotEnvLoader.Load();

var builder = WebApplication.CreateBuilder(args);

// Run each Inventory consumer as a background service alongside the API host.
builder.Services.AddControllers();
builder.Services.AddRabbitMqConnection();
var inventoryConnectionString = builder.Configuration.GetConnectionString("InventoryDb")
    ?? throw new InvalidOperationException(
        "Connection string 'InventoryDb' is not configured. Set ConnectionStrings__InventoryDb in .env or configuration.");

builder.Services.AddDbContextFactory<InventoryDbContext>(options =>
    options.UseSqlServer(inventoryConnectionString));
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

