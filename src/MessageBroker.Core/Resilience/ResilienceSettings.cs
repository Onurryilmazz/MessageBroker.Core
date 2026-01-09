namespace MessageBroker.Core.Resilience;

/// <summary>
/// Settings for resilience policies (retry, circuit breaker, etc.)
/// </summary>
public class ResilienceSettings
{
    /// <summary>
    /// Retry settings
    /// </summary>
    public RetrySettings Retry { get; set; } = new();

    /// <summary>
    /// Circuit breaker settings
    /// </summary>
    public CircuitBreakerSettings CircuitBreaker { get; set; } = new();

    /// <summary>
    /// Timeout settings
    /// </summary>
    public TimeoutSettings Timeout { get; set; } = new();
}

/// <summary>
/// Settings for retry policy
/// </summary>
public class RetrySettings
{
    /// <summary>
    /// Whether retry is enabled
    /// </summary>
    public bool Enabled { get; set; } = true;

    /// <summary>
    /// Maximum number of retry attempts
    /// </summary>
    public int MaxRetries { get; set; } = 3;

    /// <summary>
    /// Initial delay between retries in milliseconds
    /// </summary>
    public int InitialDelayMs { get; set; } = 1000;

    /// <summary>
    /// Maximum delay between retries in milliseconds
    /// </summary>
    public int MaxDelayMs { get; set; } = 30000;

    /// <summary>
    /// Use exponential backoff
    /// </summary>
    public bool UseExponentialBackoff { get; set; } = true;

    /// <summary>
    /// Jitter factor for randomizing delays (0-1)
    /// </summary>
    public double JitterFactor { get; set; } = 0.5;
}

/// <summary>
/// Settings for circuit breaker policy
/// </summary>
public class CircuitBreakerSettings
{
    /// <summary>
    /// Whether circuit breaker is enabled
    /// </summary>
    public bool Enabled { get; set; } = true;

    /// <summary>
    /// Number of failures before circuit opens
    /// </summary>
    public int FailureThreshold { get; set; } = 5;

    /// <summary>
    /// Sampling duration in seconds
    /// </summary>
    public int SamplingDurationSeconds { get; set; } = 30;

    /// <summary>
    /// Duration the circuit stays open before allowing a test request
    /// </summary>
    public int BreakDurationSeconds { get; set; } = 60;

    /// <summary>
    /// Minimum throughput before circuit breaker activates
    /// </summary>
    public int MinimumThroughput { get; set; } = 10;

    /// <summary>
    /// Failure rate threshold (0-1) that triggers the circuit breaker
    /// </summary>
    public double FailureRateThreshold { get; set; } = 0.5;
}

/// <summary>
/// Settings for timeout policy
/// </summary>
public class TimeoutSettings
{
    /// <summary>
    /// Whether timeout is enabled
    /// </summary>
    public bool Enabled { get; set; } = true;

    /// <summary>
    /// Timeout in milliseconds
    /// </summary>
    public int TimeoutMs { get; set; } = 30000;
}
