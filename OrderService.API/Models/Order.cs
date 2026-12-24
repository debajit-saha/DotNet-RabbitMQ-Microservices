
namespace OrderService.API.Models;

/// <summary>Order data returned by the API and published to downstream services.</summary>
public class Order
{
    public Guid Id { get; set; }

    public string CustomerName { get; set; } = string.Empty;

    public string ProductName { get; set; } = string.Empty;

    public int Quantity { get; set; }

    public decimal TotalAmount { get; set; }

    public string Status { get; set; } = "Pending";

    // Use UTC so consumers in different time zones interpret the creation time consistently.
    public DateTime CreatedAt { get; set; } = DateTime.UtcNow;
}
