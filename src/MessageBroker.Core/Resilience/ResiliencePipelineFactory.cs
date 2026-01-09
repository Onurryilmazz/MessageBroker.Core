using Microsoft.Extensions.Logging;
using Polly;
using Polly.CircuitBreaker;
using Polly.Retry;
using Polly.Timeout;

namespace MessageBroker.Core.Resilience;

/// <summary>
/// Factory for creating resilience pipelines using Polly
/// </summary>
public class ResiliencePipelineFactory
{
    private readonly ILogger<ResiliencePipelineFactory> _logger;

    public ResiliencePipelineFactory(ILogger<ResiliencePipelineFactory> logger)
    {
        _logger = logger;
    }

    /// <summary>
    /// Create a resilience pipeline for message publishing
    /// </summary>
    public ResiliencePipeline CreatePublishPipeline(ResilienceSettings settings)
    {
        var builder = new ResiliencePipelineBuilder();

        // Add timeout policy
        if (settings.Timeout.Enabled)
        {
            builder.AddTimeout(new TimeoutStrategyOptions
            {
                Timeout = TimeSpan.FromMilliseconds(settings.Timeout.TimeoutMs),
                OnTimeout = args =>
                {
                    _logger.LogWarning("Publish operation timed out after {Timeout}ms", settings.Timeout.TimeoutMs);
                    return default;
                }
            });
        }

        // Add retry policy
        if (settings.Retry.Enabled)
        {
            builder.AddRetry(new RetryStrategyOptions
            {
                MaxRetryAttempts = settings.Retry.MaxRetries,
                Delay = TimeSpan.FromMilliseconds(settings.Retry.InitialDelayMs),
                MaxDelay = TimeSpan.FromMilliseconds(settings.Retry.MaxDelayMs),
                BackoffType = settings.Retry.UseExponentialBackoff
                    ? DelayBackoffType.Exponential
                    : DelayBackoffType.Constant,
                UseJitter = settings.Retry.JitterFactor > 0,
                OnRetry = args =>
                {
                    _logger.LogWarning(
                        args.Outcome.Exception,
                        "Retry attempt {AttemptNumber} after {Delay}ms. Error: {Error}",
                        args.AttemptNumber,
                        args.RetryDelay.TotalMilliseconds,
                        args.Outcome.Exception?.Message ?? "Unknown");
                    return default;
                }
            });
        }

        // Add circuit breaker policy
        if (settings.CircuitBreaker.Enabled)
        {
            builder.AddCircuitBreaker(new CircuitBreakerStrategyOptions
            {
                FailureRatio = settings.CircuitBreaker.FailureRateThreshold,
                SamplingDuration = TimeSpan.FromSeconds(settings.CircuitBreaker.SamplingDurationSeconds),
                MinimumThroughput = settings.CircuitBreaker.MinimumThroughput,
                BreakDuration = TimeSpan.FromSeconds(settings.CircuitBreaker.BreakDurationSeconds),
                OnOpened = args =>
                {
                    _logger.LogError(
                        args.Outcome.Exception,
                        "Circuit breaker opened. Break duration: {BreakDuration}s",
                        settings.CircuitBreaker.BreakDurationSeconds);
                    return default;
                },
                OnClosed = args =>
                {
                    _logger.LogInformation("Circuit breaker closed. Operations will proceed normally.");
                    return default;
                },
                OnHalfOpened = args =>
                {
                    _logger.LogInformation("Circuit breaker half-opened. Testing with next operation.");
                    return default;
                }
            });
        }

        return builder.Build();
    }

    /// <summary>
    /// Create a resilience pipeline for message consumption
    /// </summary>
    public ResiliencePipeline CreateConsumePipeline(ResilienceSettings settings)
    {
        var builder = new ResiliencePipelineBuilder();

        // For consumption, we typically want simpler retry without circuit breaker
        // Circuit breaker doesn't make as much sense for consumption
        if (settings.Retry.Enabled)
        {
            builder.AddRetry(new RetryStrategyOptions
            {
                MaxRetryAttempts = settings.Retry.MaxRetries,
                Delay = TimeSpan.FromMilliseconds(settings.Retry.InitialDelayMs),
                MaxDelay = TimeSpan.FromMilliseconds(settings.Retry.MaxDelayMs),
                BackoffType = settings.Retry.UseExponentialBackoff
                    ? DelayBackoffType.Exponential
                    : DelayBackoffType.Constant,
                UseJitter = settings.Retry.JitterFactor > 0,
                OnRetry = args =>
                {
                    _logger.LogWarning(
                        args.Outcome.Exception,
                        "Message processing retry attempt {AttemptNumber}. Error: {Error}",
                        args.AttemptNumber,
                        args.Outcome.Exception?.Message ?? "Unknown");
                    return default;
                }
            });
        }

        return builder.Build();
    }
}
