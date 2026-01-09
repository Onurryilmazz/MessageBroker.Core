using System.Diagnostics;
using MessageBroker.Core.Abstractions;
using MessageBroker.Samples.Events;
using MessageBroker.Samples.Handlers;
using Microsoft.AspNetCore.Mvc;

namespace MessageBroker.Samples.Controllers;

[ApiController]
[Route("api/[controller]")]
public class LoadTestController(
    IMessageBroker broker,
    ILogger<LoadTestController> logger)
    : ControllerBase
{
    [HttpPost("analytics")]
    public async Task<ActionResult<LoadTestResult>> GenerateAnalyticsEvents([FromBody] AnalyticsLoadTestRequest request)
    {
        var stopwatch = Stopwatch.StartNew();
        var successCount = 0;
        var failureCount = 0;

        AnalyticsEventHandler.ResetStats();

        logger.LogInformation(
            "Starting analytics load test: Count={Count}, Parallel={Parallel}, BatchSize={BatchSize}",
            request.MessageCount, request.ParallelDegree, request.BatchSize);

        var eventTypes = new[] { "page_view", "click", "scroll", "form_submit", "purchase", "search" };

        var batches = Enumerable.Range(0, request.MessageCount)
            .Select(i => new AnalyticsEvent
            {
                EventType = eventTypes[i % eventTypes.Length],
                UserId = Guid.NewGuid(),
                SessionId = Guid.NewGuid().ToString("N")[..16],
                PageUrl = $"/page/{i % 100}",
                Referrer = i % 3 == 0 ? "https://google.com" : "",
                UserAgent = "Mozilla/5.0",
                IpAddress = $"192.168.{i % 256}.{(i / 256) % 256}",
                SequenceNumber = i,
                Properties = new Dictionary<string, string>
                {
                    ["device"] = i % 2 == 0 ? "mobile" : "desktop",
                    ["browser"] = i % 3 == 0 ? "chrome" : "firefox"
                }
            })
            .Chunk(request.BatchSize)
            .ToList();

        await Parallel.ForEachAsync(
            batches,
            new ParallelOptions { MaxDegreeOfParallelism = request.ParallelDegree },
            async (batch, ct) =>
            {
                if (broker.Kafka != null)
                {
                    var results = await broker.Kafka.PublishBatchAsync("analytics", batch, ct);
                    Interlocked.Add(ref successCount, results.Count(r => r.IsSuccess));
                    Interlocked.Add(ref failureCount, results.Count(r => !r.IsSuccess));
                }
                else if (broker.RabbitMQ != null)
                {
                    var results = await broker.RabbitMQ.PublishBatchAsync("analytics", "analytics.event", batch, ct);
                    Interlocked.Add(ref successCount, results.Count(r => r.IsSuccess));
                    Interlocked.Add(ref failureCount, results.Count(r => !r.IsSuccess));
                }
            });

        stopwatch.Stop();

        var result = new LoadTestResult
        {
            TestType = "Analytics",
            TotalMessages = request.MessageCount,
            SuccessCount = successCount,
            FailureCount = failureCount,
            Duration = stopwatch.Elapsed,
            MessagesPerSecond = request.MessageCount / stopwatch.Elapsed.TotalSeconds,
            BatchSize = request.BatchSize,
            ParallelDegree = request.ParallelDegree
        };

        logger.LogInformation(
            "Analytics load test completed: Success={Success}, Failed={Failed}, Duration={Duration}s, Throughput={Throughput:F2} msg/s",
            successCount, failureCount, stopwatch.Elapsed.TotalSeconds, result.MessagesPerSecond);

        return Ok(result);
    }

    [HttpPost("metrics")]
    public async Task<ActionResult<LoadTestResult>> GenerateMetricsEvents([FromBody] MetricsLoadTestRequest request)
    {
        var stopwatch = Stopwatch.StartNew();
        var successCount = 0;
        var failureCount = 0;

        var metricNames = new[] { "cpu_usage", "memory_usage", "disk_io", "network_in", "network_out", "request_latency" };
        var sources = Enumerable.Range(1, request.SourceCount).Select(i => $"server-{i:D3}").ToArray();

        var random = new Random();

        var messages = Enumerable.Range(0, request.MessageCount)
            .Select(i => new MetricsEvent
            {
                MetricName = metricNames[i % metricNames.Length],
                Source = sources[i % sources.Length],
                Value = random.NextDouble() * 100,
                Unit = i % 3 == 0 ? "percent" : i % 3 == 1 ? "bytes" : "ms",
                Type = (MetricType)(i % 4),
                Tags = new Dictionary<string, string>
                {
                    ["region"] = i % 3 == 0 ? "us-east" : i % 3 == 1 ? "eu-west" : "ap-south",
                    ["environment"] = i % 2 == 0 ? "production" : "staging"
                }
            })
            .Chunk(request.BatchSize)
            .ToList();

        await Parallel.ForEachAsync(
            messages,
            new ParallelOptions { MaxDegreeOfParallelism = request.ParallelDegree },
            async (batch, ct) =>
            {
                if (broker.Kafka != null)
                {
                    var results = await broker.Kafka.PublishBatchAsync("metrics", batch, ct);
                    Interlocked.Add(ref successCount, results.Count(r => r.IsSuccess));
                    Interlocked.Add(ref failureCount, results.Count(r => !r.IsSuccess));
                }
            });

        stopwatch.Stop();

        return Ok(new LoadTestResult
        {
            TestType = "Metrics",
            TotalMessages = request.MessageCount,
            SuccessCount = successCount,
            FailureCount = failureCount,
            Duration = stopwatch.Elapsed,
            MessagesPerSecond = request.MessageCount / stopwatch.Elapsed.TotalSeconds,
            BatchSize = request.BatchSize,
            ParallelDegree = request.ParallelDegree
        });
    }

    [HttpPost("stock-prices")]
    public async Task<ActionResult<LoadTestResult>> GenerateStockPrices([FromBody] StockLoadTestRequest request)
    {
        var stopwatch = Stopwatch.StartNew();
        var successCount = 0;
        var failureCount = 0;

        var symbols = new[] { "AAPL", "GOOGL", "MSFT", "AMZN", "META", "TSLA", "NVDA", "AMD", "INTC", "NFLX" };
        var random = new Random();

        var messages = Enumerable.Range(0, request.MessageCount)
            .Select(i =>
            {
                var symbol = symbols[i % symbols.Length];
                var basePrice = 100 + (i % symbols.Length) * 50m;
                var change = (decimal)(random.NextDouble() - 0.5) * 2;

                return new StockPriceEvent
                {
                    Symbol = symbol,
                    Price = basePrice + change,
                    Change = change,
                    ChangePercent = change / basePrice * 100,
                    Volume = random.Next(100000, 10000000),
                    Bid = basePrice + change - 0.01m,
                    Ask = basePrice + change + 0.01m,
                    Exchange = i % 2 == 0 ? "NASDAQ" : "NYSE"
                };
            })
            .Chunk(request.BatchSize)
            .ToList();

        await Parallel.ForEachAsync(
            messages,
            new ParallelOptions { MaxDegreeOfParallelism = request.ParallelDegree },
            async (batch, ct) =>
            {
                foreach (var price in batch)
                {
                    var result = await broker.PublishToKafkaAsync("stock-prices", price.Symbol, price, ct);
                    if (result.IsSuccess) Interlocked.Increment(ref successCount);
                    else Interlocked.Increment(ref failureCount);
                }
            });

        stopwatch.Stop();

        return Ok(new LoadTestResult
        {
            TestType = "StockPrices",
            TotalMessages = request.MessageCount,
            SuccessCount = successCount,
            FailureCount = failureCount,
            Duration = stopwatch.Elapsed,
            MessagesPerSecond = request.MessageCount / stopwatch.Elapsed.TotalSeconds,
            BatchSize = request.BatchSize,
            ParallelDegree = request.ParallelDegree
        });
    }

    [HttpPost("chat")]
    public async Task<ActionResult<LoadTestResult>> GenerateChatMessages([FromBody] ChatLoadTestRequest request)
    {
        var stopwatch = Stopwatch.StartNew();
        var successCount = 0;
        var failureCount = 0;

        var users = Enumerable.Range(1, request.UserCount).Select(_ => Guid.NewGuid()).ToArray();
        var channels = Enumerable.Range(1, request.ChannelCount).Select(_ => Guid.NewGuid()).ToArray();

        var messages = Enumerable.Range(0, request.MessageCount)
            .Select(i =>
            {
                var sender = users[i % users.Length];
                var isChannelMessage = i % 3 == 0;

                return new ChatMessageEvent
                {
                    SenderId = sender,
                    ReceiverId = isChannelMessage ? null : users[(i + 1) % users.Length],
                    ChannelId = isChannelMessage ? channels[i % channels.Length] : null,
                    Content = $"Test message {i}",
                    MessageType = (ChatMessageType)(i % 3)
                };
            })
            .Chunk(request.BatchSize)
            .ToList();

        await Parallel.ForEachAsync(
            messages,
            new ParallelOptions { MaxDegreeOfParallelism = request.ParallelDegree },
            async (batch, ct) =>
            {
                if (broker.RabbitMQ != null)
                {
                    var results = await broker.RabbitMQ.PublishBatchAsync("chat", "chat.message", batch, ct);
                    Interlocked.Add(ref successCount, results.Count(r => r.IsSuccess));
                    Interlocked.Add(ref failureCount, results.Count(r => !r.IsSuccess));
                }
            });

        stopwatch.Stop();

        return Ok(new LoadTestResult
        {
            TestType = "Chat",
            TotalMessages = request.MessageCount,
            SuccessCount = successCount,
            FailureCount = failureCount,
            Duration = stopwatch.Elapsed,
            MessagesPerSecond = request.MessageCount / stopwatch.Elapsed.TotalSeconds,
            BatchSize = request.BatchSize,
            ParallelDegree = request.ParallelDegree
        });
    }

    [HttpGet("analytics/stats")]
    public ActionResult GetAnalyticsStats()
    {
        var stats = AnalyticsEventHandler.GetStats();
        return Ok(new
        {
            TotalProcessed = stats.TotalProcessed,
            Throughput = stats.Throughput,
            EventCounts = stats.EventCounts
        });
    }

    [HttpGet("metrics/stats")]
    public ActionResult GetMetricsStats()
    {
        return Ok(MetricsEventHandler.GetAggregates());
    }

    [HttpGet("stock-prices/latest")]
    public ActionResult GetLatestStockPrices()
    {
        return Ok(StockPriceHandler.GetLatestPrices());
    }
}

public class AnalyticsLoadTestRequest
{
    public int MessageCount { get; set; } = 10000;
    public int ParallelDegree { get; set; } = 10;
    public int BatchSize { get; set; } = 100;
}

public class MetricsLoadTestRequest
{
    public int MessageCount { get; set; } = 10000;
    public int ParallelDegree { get; set; } = 10;
    public int BatchSize { get; set; } = 100;
    public int SourceCount { get; set; } = 50;
}

public class StockLoadTestRequest
{
    public int MessageCount { get; set; } = 10000;
    public int ParallelDegree { get; set; } = 10;
    public int BatchSize { get; set; } = 100;
}

public class ChatLoadTestRequest
{
    public int MessageCount { get; set; } = 10000;
    public int ParallelDegree { get; set; } = 10;
    public int BatchSize { get; set; } = 100;
    public int UserCount { get; set; } = 100;
    public int ChannelCount { get; set; } = 20;
}

public class LoadTestResult
{
    public string TestType { get; set; } = string.Empty;
    public int TotalMessages { get; set; }
    public int SuccessCount { get; set; }
    public int FailureCount { get; set; }
    public TimeSpan Duration { get; set; }
    public double MessagesPerSecond { get; set; }
    public int BatchSize { get; set; }
    public int ParallelDegree { get; set; }
}
