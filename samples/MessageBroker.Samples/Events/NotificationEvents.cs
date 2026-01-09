namespace MessageBroker.Samples.Events;

/// <summary>
/// Notification event - For sending notifications via different channels
/// </summary>
public class NotificationEvent
{
    public Guid NotificationId { get; set; } = Guid.NewGuid();
    public Guid UserId { get; set; }
    public string Title { get; set; } = string.Empty;
    public string Message { get; set; } = string.Empty;
    public NotificationType Type { get; set; }
    public NotificationPriority Priority { get; set; } = NotificationPriority.Normal;
    public NotificationChannel Channel { get; set; } = NotificationChannel.Email;
    public Dictionary<string, string> Metadata { get; set; } = new();
    public DateTime CreatedAt { get; set; } = DateTime.UtcNow;
    public DateTime? ScheduledAt { get; set; }
}

/// <summary>
/// Email notification event
/// </summary>
public class EmailNotificationEvent : NotificationEvent
{
    public string ToEmail { get; set; } = string.Empty;
    public string? FromEmail { get; set; }
    public string? TemplateName { get; set; }
    public Dictionary<string, object> TemplateData { get; set; } = new();
    public List<string> CcEmails { get; set; } = new();
    public bool IsHtml { get; set; } = true;
}

/// <summary>
/// SMS notification event
/// </summary>
public class SmsNotificationEvent : NotificationEvent
{
    public string PhoneNumber { get; set; } = string.Empty;
    public string? SenderId { get; set; }
}

/// <summary>
/// Push notification event
/// </summary>
public class PushNotificationEvent : NotificationEvent
{
    public string DeviceToken { get; set; } = string.Empty;
    public string? ImageUrl { get; set; }
    public string? ActionUrl { get; set; }
    public Dictionary<string, string> Data { get; set; } = new();
}

/// <summary>
/// Notification types
/// </summary>
public enum NotificationType
{
    OrderConfirmation,
    OrderShipped,
    OrderDelivered,
    PaymentReceived,
    PasswordReset,
    AccountVerification,
    PromotionalOffer,
    SystemAlert,
    Custom
}

/// <summary>
/// Notification priority
/// </summary>
public enum NotificationPriority
{
    Low,
    Normal,
    High,
    Urgent
}

/// <summary>
/// Notification channel
/// </summary>
public enum NotificationChannel
{
    Email,
    Sms,
    Push,
    InApp,
    Webhook
}
