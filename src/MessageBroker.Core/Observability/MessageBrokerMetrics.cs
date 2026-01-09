using System.Diagnostics.Metrics;

namespace MessageBroker.Core.Observability;

/// <summary>
/// Metrics for MessageBroker.Core
/// </summary>
public static class MessageBrokerMetrics
{
    private static readonly Meter Meter = new(MessageBrokerDiagnostics.ServiceName);

    public static readonly Counter<long> PublishedMessagesCounter = Meter.CreateCounter<long>(
        "messaging.publish.count",
        description: "Number of messages published");

    public static readonly Counter<long> ConsumedMessagesCounter = Meter.CreateCounter<long>(
        "messaging.consume.count",
        description: "Number of messages consumed");

    public static readonly Counter<long> FailedMessagesCounter = Meter.CreateCounter<long>(
        "messaging.failed.count",
        description: "Number of failed message operations");

    public static readonly Histogram<double> PublishDuration = Meter.CreateHistogram<double>(
        "messaging.publish.duration",
        unit: "ms",
        description: "Duration of publish operations");

    public static readonly Histogram<double> ProcessDuration = Meter.CreateHistogram<double>(
        "messaging.process.duration",
        unit: "ms",
        description: "Duration of message processing");
}
