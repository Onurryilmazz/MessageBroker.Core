using MessageBroker.Core.Abstractions;
using MessageBroker.Core.Models;
using MessageBroker.Samples.Events;

namespace MessageBroker.Samples.Handlers;

/// <summary>
/// Handler for NotificationEvent
/// Demonstrates: Multi-channel notification handling, priority-based processing
/// </summary>
public class NotificationHandler(ILogger<NotificationHandler> logger) : MessageHandlerBase<NotificationEvent>
{
    public override async Task HandleAsync(ConsumeContext<NotificationEvent> context)
    {
        var notification = context.Message;

        logger.LogInformation(
            "Processing notification: Id={Id}, Type={Type}, Channel={Channel}, Priority={Priority}",
            notification.NotificationId, notification.Type, notification.Channel, notification.Priority);

        // Route to appropriate channel handler
        switch (notification.Channel)
        {
            case NotificationChannel.Email:
                await SendEmailAsync(notification);
                break;

            case NotificationChannel.Sms:
                await SendSmsAsync(notification);
                break;

            case NotificationChannel.Push:
                await SendPushNotificationAsync(notification);
                break;

            case NotificationChannel.InApp:
                await SaveInAppNotificationAsync(notification);
                break;

            case NotificationChannel.Webhook:
                await SendWebhookAsync(notification);
                break;

            default:
                logger.LogWarning("Unknown notification channel: {Channel}", notification.Channel);
                break;
        }
    }

    public override async Task HandleErrorAsync(ConsumeContext<NotificationEvent> context, Exception exception)
    {
        var notification = context.Message;

        logger.LogError(
            exception,
            "Error sending notification: Id={Id}, Type={Type}, Channel={Channel}",
            notification.NotificationId, notification.Type, notification.Channel);

        // For high priority notifications, you might want to:
        // 1. Retry immediately
        // 2. Try alternative channel
        // 3. Alert operations

        if (notification.Priority == NotificationPriority.Urgent)
        {
            logger.LogWarning(
                "Urgent notification failed! NotificationId={Id}, UserId={UserId}",
                notification.NotificationId, notification.UserId);
        }

        await Task.CompletedTask;
    }

    private async Task SendEmailAsync(NotificationEvent notification)
    {
        // Simulate email sending
        await Task.Delay(50);
        logger.LogDebug("Email sent for notification {Id}", notification.NotificationId);
    }

    private async Task SendSmsAsync(NotificationEvent notification)
    {
        // Simulate SMS sending
        await Task.Delay(30);
        logger.LogDebug("SMS sent for notification {Id}", notification.NotificationId);
    }

    private async Task SendPushNotificationAsync(NotificationEvent notification)
    {
        // Simulate push notification
        await Task.Delay(20);
        logger.LogDebug("Push notification sent for {Id}", notification.NotificationId);
    }

    private async Task SaveInAppNotificationAsync(NotificationEvent notification)
    {
        // Simulate saving to database
        await Task.Delay(10);
        logger.LogDebug("In-app notification saved for {Id}", notification.NotificationId);
    }

    private async Task SendWebhookAsync(NotificationEvent notification)
    {
        // Simulate webhook call
        await Task.Delay(100);
        logger.LogDebug("Webhook called for notification {Id}", notification.NotificationId);
    }
}

/// <summary>
/// Specialized handler for Email notifications
/// Demonstrates: Handling specific message subtypes
/// </summary>
public class EmailNotificationHandler(ILogger<EmailNotificationHandler> logger)
    : MessageHandlerBase<EmailNotificationEvent>
{
    public override async Task HandleAsync(ConsumeContext<EmailNotificationEvent> context)
    {
        var email = context.Message;

        logger.LogInformation(
            "Sending email: To={To}, Subject={Title}, Template={Template}",
            email.ToEmail, email.Title, email.TemplateName);

        // Here you would:
        // 1. Load email template
        // 2. Render template with data
        // 3. Send via SMTP or email service (SendGrid, Mailgun, etc.)
        // 4. Track delivery status

        await Task.Delay(100); // Simulate sending

        logger.LogDebug("Email sent successfully: NotificationId={Id}", email.NotificationId);
    }
}
