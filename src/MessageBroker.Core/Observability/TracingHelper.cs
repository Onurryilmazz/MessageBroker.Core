using System.Diagnostics;
using OpenTelemetry;
using OpenTelemetry.Context.Propagation;

namespace MessageBroker.Core.Observability;

/// <summary>
/// Helper for tracing activities in message broker
/// </summary>
public static class TracingHelper
{
    private static readonly TextMapPropagator Propagator = Propagators.DefaultTextMapPropagator;

    /// <summary>
    /// Inject activity context into message headers
    /// </summary>
    public static void InjectContext(ActivityContext context, Dictionary<string, string> headers)
    {
        Propagator.Inject(new PropagationContext(context, Baggage.Current), headers, (dict, key, value) =>
        {
            dict[key] = value;
        });
    }

    /// <summary>
    /// Extract activity context from message headers
    /// </summary>
    public static PropagationContext ExtractContext(IReadOnlyDictionary<string, string> headers)
    {
        return Propagator.Extract(default, headers, (dict, key) =>
        {
            if (dict.TryGetValue(key, out var value))
            {
                return new[] { value };
            }
            return Array.Empty<string>();
        });
    }
}
