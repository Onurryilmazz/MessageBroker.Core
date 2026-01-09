using MessageBroker.Core.Abstractions;
using MessageBroker.Core.Models;
using MessageBroker.Core.Outbox.Services;
using MessageBroker.Samples.Events;
using Microsoft.AspNetCore.Mvc;

namespace MessageBroker.Samples.Controllers;

[ApiController]
[Route("api/[controller]")]
public class OrdersController : ControllerBase
{
    private readonly IMessageProducer _producer;
    private readonly IOutboxService _outboxService;
    private readonly ILogger<OrdersController> _logger;

    public OrdersController(
        IMessageProducer producer,
        IOutboxService outboxService,
        ILogger<OrdersController> logger)
    {
        _producer = producer;
        _outboxService = outboxService;
        _logger = logger;
    }

    [HttpPost]
    public async Task<ActionResult<OrderResponse>> CreateOrder([FromBody] CreateOrderRequest request)
    {
        var orderId = Guid.NewGuid();

        var orderEvent = new OrderCreatedEvent
        {
            OrderId = orderId,
            CustomerId = request.CustomerId,
            Items = request.Items.Select(i => new OrderItem
            {
                ProductId = i.ProductId,
                ProductName = i.ProductName,
                Quantity = i.Quantity,
                UnitPrice = i.UnitPrice
            }).ToList(),
            TotalAmount = request.Items.Sum(i => i.Quantity * i.UnitPrice),
            Currency = request.Currency ?? "USD",
            ShippingAddress = request.ShippingAddress != null ? new ShippingAddress
            {
                Street = request.ShippingAddress.Street,
                City = request.ShippingAddress.City,
                State = request.ShippingAddress.State,
                Country = request.ShippingAddress.Country,
                ZipCode = request.ShippingAddress.ZipCode
            } : null
        };

        await _outboxService.StoreMessageAsync("orders", orderEvent, "order.created", "rabbitmq");

        _logger.LogInformation("Order created and saved to outbox: OrderId={OrderId}", orderId);

        return CreatedAtAction(
            nameof(GetOrder),
            new { orderId },
            new OrderResponse
            {
                OrderId = orderId,
                Status = "Pending",
                TotalAmount = orderEvent.TotalAmount,
                Currency = orderEvent.Currency,
                CreatedAt = orderEvent.CreatedAt
            });
    }

    [HttpGet("{orderId:guid}")]
    public ActionResult<OrderResponse> GetOrder(Guid orderId)
    {
        return Ok(new OrderResponse
        {
            OrderId = orderId,
            Status = "Processing",
            TotalAmount = 99.99m,
            Currency = "USD",
            CreatedAt = DateTime.UtcNow.AddMinutes(-5)
        });
    }

    [HttpPost("{orderId:guid}/pay")]
    public async Task<ActionResult> PayOrder(Guid orderId, [FromBody] PaymentRequest request)
    {
        var paymentEvent = new OrderPaidEvent
        {
            OrderId = orderId,
            PaymentId = Guid.NewGuid(),
            Amount = request.Amount,
            PaymentMethod = request.PaymentMethod
        };

        var result = await _producer.PublishAsync("orders", "order.paid", paymentEvent);

        if (!result.IsSuccess)
        {
            return StatusCode(500, new { error = "Failed to process payment" });
        }

        return Ok(new { message = "Payment processed", paymentId = paymentEvent.PaymentId });
    }
}

public class CreateOrderRequest
{
    public Guid CustomerId { get; set; }
    public List<OrderItemRequest> Items { get; set; } = new();
    public string? Currency { get; set; }
    public ShippingAddressRequest? ShippingAddress { get; set; }
}

public class OrderItemRequest
{
    public Guid ProductId { get; set; }
    public string ProductName { get; set; } = string.Empty;
    public int Quantity { get; set; }
    public decimal UnitPrice { get; set; }
}

public class ShippingAddressRequest
{
    public string Street { get; set; } = string.Empty;
    public string City { get; set; } = string.Empty;
    public string State { get; set; } = string.Empty;
    public string Country { get; set; } = string.Empty;
    public string ZipCode { get; set; } = string.Empty;
}

public class PaymentRequest
{
    public decimal Amount { get; set; }
    public string PaymentMethod { get; set; } = "CreditCard";
}

public class OrderResponse
{
    public Guid OrderId { get; set; }
    public string Status { get; set; } = string.Empty;
    public decimal TotalAmount { get; set; }
    public string Currency { get; set; } = string.Empty;
    public DateTime CreatedAt { get; set; }
}
