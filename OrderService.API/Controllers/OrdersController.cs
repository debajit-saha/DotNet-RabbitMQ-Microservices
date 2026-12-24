
using Microsoft.AspNetCore.Mvc;
using OrderService.API.DTOs;
using OrderService.API.Messaging;
using OrderService.API.Models;
using System.Text.Json;

namespace OrderService.API.Controllers;

[ApiController]
[Route("api/[controller]")]
public class OrdersController : ControllerBase
{
    private readonly RabbitMqService _rabbitMqService;

    public OrdersController(RabbitMqService rabbitMqService)
    {
        _rabbitMqService = rabbitMqService;
    }

    [HttpPost("direct")]
    [ProducesResponseType<Order>(StatusCodes.Status200OK)]
    public async Task<IActionResult> CreateDirectOrder(CreateOrderRequest request)
    {
        var order = await CreateOrderAsync(request, _rabbitMqService.PublishDirectAsync);
        return Ok(order);
    }

    [HttpPost("fanout")]
    [ProducesResponseType<Order>(StatusCodes.Status200OK)]
    public async Task<IActionResult> CreateFanoutOrder(CreateOrderRequest request)
    {
        var order = await CreateOrderAsync(request, _rabbitMqService.PublishFanoutAsync);
        return Ok(order);
    }

    [HttpPost("topic")]
    [ProducesResponseType<Order>(StatusCodes.Status200OK)]
    public async Task<IActionResult> CreateTopicOrder(CreateOrderRequest request)
    {
        var order = await CreateOrderAsync(request, _rabbitMqService.PublishTopicAsync);
        return Ok(order);
    }

    // Share order creation and publishing across the three endpoints.
    private async Task<Order> CreateOrderAsync(
        CreateOrderRequest request,
        Func<string, string, string, Task> publishAsync)
    {
        var order = new Order
        {
            Id = Guid.NewGuid(),
            CustomerName = request.CustomerName,
            ProductName = request.ProductName,
            Quantity = request.Quantity,
            TotalAmount = request.TotalAmount,
            Status = "Pending"
        };

        // Keep messaging IDs in RabbitMQ properties, separate from the order payload.
        var messageId = order.Id.ToString();
        var correlationId = order.Id.ToString();
        await publishAsync(JsonSerializer.Serialize(order), messageId, correlationId);

        return order;
    }
}
