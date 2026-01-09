using MessageBroker.Core.Abstractions;
using MessageBroker.Samples.Events;
using Microsoft.AspNetCore.Mvc;

namespace MessageBroker.Samples.Controllers;

/// <summary>
/// Notifications API - Demonstrates publishing events via Kafka
/// </summary>
[ApiController]
[Route("api/[controller]")]
public class NotificationsController : ControllerBase
{
    private readonly IMessageProducer _producer;
    private readonly ILogger<NotificationsController> _logger;

    public NotificationsController(
        IMessageProducer producer,
        ILogger<NotificationsController> logger)
    {
        _producer = producer;
        _logger = logger;
    }

    /// <summary>
    /// Send a notification
    /// </summary>
    [HttpPost]
    public async Task<ActionResult> SendNotification([FromBody] SendNotificationRequest request)
    {
        var notification = new NotificationEvent
        {
            UserId = request.UserId,
            Title = request.Title,
            Message = request.Message,
            Type = request.Type,
            Priority = request.Priority,
            Channel = request.Channel,
            Metadata = request.Metadata ?? new Dictionary<string, string>(),
            ScheduledAt = request.ScheduledAt
        };

        // Use UserId as partition key for ordered delivery per user
        var result = await _producer.PublishAsync(
            destination: "notifications",
            routingKey: request.UserId.ToString(),
            message: notification);

        if (!result.IsSuccess)
        {
            _logger.LogError("Failed to send notification: {Error}", result.Error);
            return StatusCode(500, new { error = "Failed to send notification" });
        }

        _logger.LogInformation(
            "Notification sent: Id={Id}, UserId={UserId}, Channel={Channel}",
            notification.NotificationId, notification.UserId, notification.Channel);

        return Ok(new
        {
            notificationId = notification.NotificationId,
            status = "Queued",
            metadata = result.Metadata
        });
    }

    /// <summary>
    /// Send an email notification
    /// </summary>
    [HttpPost("email")]
    public async Task<ActionResult> SendEmail([FromBody] SendEmailRequest request)
    {
        var notification = new EmailNotificationEvent
        {
            UserId = request.UserId,
            Title = request.Subject,
            Message = request.Body,
            Type = request.Type,
            Priority = request.Priority,
            Channel = NotificationChannel.Email,
            ToEmail = request.ToEmail,
            FromEmail = request.FromEmail,
            TemplateName = request.TemplateName,
            TemplateData = request.TemplateData ?? new Dictionary<string, object>(),
            CcEmails = request.CcEmails ?? new List<string>(),
            IsHtml = request.IsHtml
        };

        var result = await _producer.PublishAsync(
            destination: "notifications.email",
            routingKey: request.UserId.ToString(),
            message: notification);

        if (!result.IsSuccess)
        {
            return StatusCode(500, new { error = "Failed to send email notification" });
        }

        return Ok(new
        {
            notificationId = notification.NotificationId,
            status = "Queued"
        });
    }

    /// <summary>
    /// Send batch notifications
    /// </summary>
    [HttpPost("batch")]
    public async Task<ActionResult> SendBatchNotifications([FromBody] SendBatchNotificationsRequest request)
    {
        var notifications = request.UserIds.Select(userId => new NotificationEvent
        {
            UserId = userId,
            Title = request.Title,
            Message = request.Message,
            Type = request.Type,
            Priority = request.Priority,
            Channel = request.Channel
        });

        var results = await _producer.PublishBatchAsync(
            destination: "notifications",
            messages: notifications);

        var successCount = results.Count(r => r.IsSuccess);
        var failureCount = results.Count - successCount;

        _logger.LogInformation(
            "Batch notifications sent: Success={Success}, Failed={Failed}",
            successCount, failureCount);

        return Ok(new
        {
            totalSent = successCount,
            totalFailed = failureCount,
            status = failureCount == 0 ? "AllQueued" : "PartiallyQueued"
        });
    }
}

#region Request Models

public class SendNotificationRequest
{
    public Guid UserId { get; set; }
    public string Title { get; set; } = string.Empty;
    public string Message { get; set; } = string.Empty;
    public NotificationType Type { get; set; } = NotificationType.Custom;
    public NotificationPriority Priority { get; set; } = NotificationPriority.Normal;
    public NotificationChannel Channel { get; set; } = NotificationChannel.Email;
    public Dictionary<string, string>? Metadata { get; set; }
    public DateTime? ScheduledAt { get; set; }
}

public class SendEmailRequest
{
    public Guid UserId { get; set; }
    public string ToEmail { get; set; } = string.Empty;
    public string? FromEmail { get; set; }
    public string Subject { get; set; } = string.Empty;
    public string Body { get; set; } = string.Empty;
    public NotificationType Type { get; set; } = NotificationType.Custom;
    public NotificationPriority Priority { get; set; } = NotificationPriority.Normal;
    public string? TemplateName { get; set; }
    public Dictionary<string, object>? TemplateData { get; set; }
    public List<string>? CcEmails { get; set; }
    public bool IsHtml { get; set; } = true;
}

public class SendBatchNotificationsRequest
{
    public List<Guid> UserIds { get; set; } = new();
    public string Title { get; set; } = string.Empty;
    public string Message { get; set; } = string.Empty;
    public NotificationType Type { get; set; } = NotificationType.Custom;
    public NotificationPriority Priority { get; set; } = NotificationPriority.Normal;
    public NotificationChannel Channel { get; set; } = NotificationChannel.Email;
}

#endregion
