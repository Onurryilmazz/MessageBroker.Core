using System.ComponentModel.DataAnnotations;

namespace MessageBroker.Core.Outbox.Models;

public class OutboxMessage
{
    [Key]
    public Guid Id { get; set; } = Guid.NewGuid();
    
    [Required]
    public string MessageId { get; set; } = string.Empty;
    
    [Required]
    public string ContentType { get; set; } = string.Empty;
    
    [Required]
    public byte[] PayloadData { get; set; } = Array.Empty<byte>();
    
    public string? Payload { get; set; } // Keep for backward compatibility or text-based debugging
    
    [Required]
    public string Destination { get; set; } = string.Empty;
    
    public string? RoutingKey { get; set; }
    
    public string? Broker { get; set; } // "rabbitmq" or "kafka"
    
    public DateTime CreatedAt { get; set; } = DateTime.UtcNow;
    
    public DateTime? ProcessedAt { get; set; }
    
    public int RetryCount { get; set; }
    
    public string? Error { get; set; }
}
