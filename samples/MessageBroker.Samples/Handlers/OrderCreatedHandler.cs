using MessageBroker.Core.Abstractions;
using MessageBroker.Core.Models;
using MessageBroker.Samples.Events;

namespace MessageBroker.Samples.Handlers;

/// <summary>
/// Handler for OrderCreatedEvent
/// Demonstrates: Basic message handling, logging, and triggering subsequent actions
/// </summary>
public class OrderCreatedHandler(
    ILogger<OrderCreatedHandler> logger,
    IMessageProducer producer)
    : MessageHandlerBase<OrderCreatedEvent>
{
    public override async Task HandleAsync(ConsumeContext<OrderCreatedEvent> context)
    {
        var order = context.Message;

        logger.LogInformation(
            "Processing new order: OrderId={OrderId}, CustomerId={CustomerId}, Amount={Amount} {Currency}",
            order.OrderId, order.CustomerId, order.TotalAmount, order.Currency);

        // Simulate order processing
        await ProcessOrderAsync(order);

        // Send confirmation notification
        var notification = new EmailNotificationEvent
        {
            UserId = order.CustomerId,
            Title = "Order Confirmation",
            Message = $"Your order #{order.OrderId} has been received!",
            Type = NotificationType.OrderConfirmation,
            ToEmail = "customer@example.com", // Would come from user service
            TemplateName = "order-confirmation",
            TemplateData = new Dictionary<string, object>
            {
                ["orderId"] = order.OrderId,
                ["totalAmount"] = order.TotalAmount,
                ["currency"] = order.Currency,
                ["itemCount"] = order.Items.Count
            }
        };

        // Publish notification event to Kafka (or RabbitMQ)
        var result = await producer.PublishAsync(
            "notifications",
            order.CustomerId.ToString(),
            notification);

        if (result.IsSuccess)
        {
            logger.LogInformation(
                "Order confirmation notification sent for OrderId={OrderId}",
                order.OrderId);
        }
        else
        {
            logger.LogWarning(
                "Failed to send notification for OrderId={OrderId}: {Error}",
                order.OrderId, result.Error);
        }
    }

    public override async Task HandleErrorAsync(ConsumeContext<OrderCreatedEvent> context, Exception exception)
    {
        var order = context.Message;

        logger.LogError(
            exception,
            "Error processing order: OrderId={OrderId}, CorrelationId={CorrelationId}",
            order.OrderId, context.CorrelationId);

        // You could:
        // 1. Send to dead letter queue
        // 2. Retry with backoff
        // 3. Send alert to operations team
        // 4. Store for manual review

        await Task.CompletedTask;
    }

    private async Task ProcessOrderAsync(OrderCreatedEvent order)
    {
        // Simulate async processing
        await Task.Delay(100);

        // Here you would:
        // 1. Validate inventory
        // 2. Calculate shipping costs
        // 3. Apply discounts
        // 4. Update order status in database
        // 5. Reserve inventory

        logger.LogDebug("Order {OrderId} processed successfully", order.OrderId);
    }
}
