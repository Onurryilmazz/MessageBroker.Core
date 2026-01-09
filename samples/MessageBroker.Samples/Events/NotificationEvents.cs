namespace MessageBroker.Samples.Events;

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

public class EmailNotificationEvent : NotificationEvent
{
    public string ToEmail { get; set; } = string.Empty;
    public string? FromEmail { get; set; }
    public string? TemplateName { get; set; }
    public Dictionary<string, object> TemplateData { get; set; } = new();
    public List<string> CcEmails { get; set; } = new();
    public bool IsHtml { get; set; } = true;
}


public class SmsNotificationEvent : NotificationEvent
{
    public string PhoneNumber { get; set; } = string.Empty;
    public string? SenderId { get; set; }
}

public class PushNotificationEvent : NotificationEvent
{
    public string DeviceToken { get; set; } = string.Empty;
    public string? ImageUrl { get; set; }
    public string? ActionUrl { get; set; }
    public Dictionary<string, string> Data { get; set; } = new();
}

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

public enum NotificationPriority
{
    Low,
    Normal,
    High,
    Urgent
}

public enum NotificationChannel
{
    Email,
    Sms,
    Push,
    InApp,
    Webhook
}
