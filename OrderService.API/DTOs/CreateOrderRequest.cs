
namespace OrderService.API.DTOs;

/// <summary>Fields accepted when a client submits a new order.</summary>
public class CreateOrderRequest
{
    public string CustomerName { get; set; } = string.Empty;
    public string ProductName { get; set; } = string.Empty;
    public int Quantity { get; set; }
    public decimal TotalAmount { get; set; }
}
