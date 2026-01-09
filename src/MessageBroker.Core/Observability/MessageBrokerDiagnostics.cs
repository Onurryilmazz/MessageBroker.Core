using System.Diagnostics;

namespace MessageBroker.Core.Observability;

/// <summary>
/// Diagnostics constants and ActivitySource for MessageBroker.Core
/// </summary>
public static class MessageBrokerDiagnostics
{
    public const string ServiceName = "MessageBroker.Core";
    public static readonly ActivitySource ActivitySource = new(ServiceName);

    /// <summary>
    /// OpenTelemetry semantic conventions for messaging
    /// </summary>
    public static class Tags
    {
        public const string MessagingSystem = "messaging.system";
        public const string MessagingDestination = "messaging.destination";
        public const string MessagingDestinationKind = "messaging.destination_kind";
        public const string MessagingOperation = "messaging.operation";
        public const string MessagingProtocol = "messaging.protocol";
        public const string MessagingMessageId = "messaging.message_id";
        public const string MessagingConversationId = "messaging.conversation_id";
        public const string MessagingRabbitMqRoutingKey = "messaging.rabbitmq.routing_key";
        public const string MessagingKafkaPartition = "messaging.kafka.partition";
        public const string MessagingKafkaOffset = "messaging.kafka.offset";
    }
}
