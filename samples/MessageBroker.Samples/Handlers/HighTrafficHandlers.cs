using System.Collections.Concurrent;
using System.Diagnostics;
using MessageBroker.Core.Abstractions;
using MessageBroker.Core.Models;
using MessageBroker.Samples.Events;

namespace MessageBroker.Samples.Handlers;

public class AnalyticsEventHandler(ILogger<AnalyticsEventHandler> logger) : MessageHandlerBase<AnalyticsEvent>
{
    private static readonly ConcurrentDictionary<string, long> _eventCounts = new();
    private static long _totalProcessed;
    private static readonly Stopwatch _throughputWatch = Stopwatch.StartNew();

    public override async Task HandleAsync(ConsumeContext<AnalyticsEvent> context)
    {
        var evt = context.Message;

        _eventCounts.AddOrUpdate(evt.EventType, 1, (_, count) => count + 1);
        var processed = Interlocked.Increment(ref _totalProcessed);

        if (processed % 1000 == 0)
        {
            var elapsed = _throughputWatch.Elapsed.TotalSeconds;
            var throughput = processed / elapsed;

            logger.LogInformation(
                "Analytics throughput: {Processed} messages, {Throughput:F2} msg/sec, EventTypes: {Types}",
                processed, throughput, _eventCounts.Count);
        }

        await Task.CompletedTask;
    }

    public override Task HandleErrorAsync(ConsumeContext<AnalyticsEvent> context, Exception exception)
    {
        logger.LogError(exception, "Analytics event processing failed: {EventId}", context.Message.EventId);
        return Task.CompletedTask;
    }

    public static (long TotalProcessed, double Throughput, Dictionary<string, long> EventCounts) GetStats()
    {
        var elapsed = _throughputWatch.Elapsed.TotalSeconds;
        return (
            _totalProcessed,
            elapsed > 0 ? _totalProcessed / elapsed : 0,
            _eventCounts.ToDictionary(kv => kv.Key, kv => kv.Value)
        );
    }

    public static void ResetStats()
    {
        _totalProcessed = 0;
        _eventCounts.Clear();
        _throughputWatch.Restart();
    }
}

public class MetricsEventHandler(ILogger<MetricsEventHandler> logger) : MessageHandlerBase<MetricsEvent>
{
    private static readonly ConcurrentDictionary<string, (double Sum, int Count, double Min, double Max)> _aggregates = new();
    private static long _metricsProcessed;

    public override async Task HandleAsync(ConsumeContext<MetricsEvent> context)
    {
        var metric = context.Message;

        _aggregates.AddOrUpdate(
            metric.MetricName,
            (metric.Value, 1, metric.Value, metric.Value),
            (_, agg) => (
                agg.Sum + metric.Value,
                agg.Count + 1,
                Math.Min(agg.Min, metric.Value),
                Math.Max(agg.Max, metric.Value)
            ));

        var processed = Interlocked.Increment(ref _metricsProcessed);

        if (processed % 500 == 0)
        {
            logger.LogInformation(
                "Metrics processed: {Count}, Unique metrics: {UniqueCount}",
                processed, _aggregates.Count);
        }

        await Task.CompletedTask;
    }

    public static Dictionary<string, object> GetAggregates()
    {
        return _aggregates.ToDictionary(
            kv => kv.Key,
            kv => (object)new
            {
                Average = kv.Value.Count > 0 ? kv.Value.Sum / kv.Value.Count : 0,
                Min = kv.Value.Min,
                Max = kv.Value.Max,
                Count = kv.Value.Count
            });
    }
}

public class BatchProcessingHandler(ILogger<BatchProcessingHandler> logger) : MessageHandlerBase<BatchProcessingEvent>
{
    public override async Task HandleAsync(ConsumeContext<BatchProcessingEvent> context)
    {
        var batch = context.Message;
        var stopwatch = Stopwatch.StartNew();

        logger.LogInformation(
            "Processing batch: BatchId={BatchId}, Items={Items}, JobType={JobType}",
            batch.BatchId, batch.TotalItems, batch.JobType);

        var processedCount = 0;
        await Parallel.ForEachAsync(
            batch.Items,
            new ParallelOptions { MaxDegreeOfParallelism = Environment.ProcessorCount },
            async (item, ct) =>
            {
                await Task.Delay(1, ct);
                Interlocked.Increment(ref processedCount);
            });

        stopwatch.Stop();

        logger.LogInformation(
            "Batch completed: BatchId={BatchId}, ProcessedItems={Processed}/{Total}, Duration={Duration}ms",
            batch.BatchId, processedCount, batch.TotalItems, stopwatch.ElapsedMilliseconds);
    }
}

public class StockPriceHandler(ILogger<StockPriceHandler> logger) : MessageHandlerBase<StockPriceEvent>
{
    private static readonly ConcurrentDictionary<string, StockPriceEvent> _latestPrices = new();
    private static long _ticksProcessed;

    public override async Task HandleAsync(ConsumeContext<StockPriceEvent> context)
    {
        var price = context.Message;

        _latestPrices[price.Symbol] = price;
        var ticks = Interlocked.Increment(ref _ticksProcessed);

        if (ticks % 5000 == 0)
        {
            logger.LogDebug(
                "Stock ticks processed: {Ticks}, Symbols tracked: {Symbols}",
                ticks, _latestPrices.Count);
        }

        await Task.CompletedTask;
    }

    public static Dictionary<string, StockPriceEvent> GetLatestPrices() =>
        _latestPrices.ToDictionary(kv => kv.Key, kv => kv.Value);
}

public class ChatMessageHandler(ILogger<ChatMessageHandler> logger) : MessageHandlerBase<ChatMessageEvent>
{
    private static long _messagesProcessed;

    public override async Task HandleAsync(ConsumeContext<ChatMessageEvent> context)
    {
        var message = context.Message;
        var processed = Interlocked.Increment(ref _messagesProcessed);

        if (message.ReceiverId.HasValue)
        {
            logger.LogDebug(
                "DM delivered: From={From} To={To}, Type={Type}",
                message.SenderId, message.ReceiverId, message.MessageType);
        }
        else if (message.ChannelId.HasValue)
        {
            logger.LogDebug(
                "Channel message: Channel={Channel}, From={From}, Type={Type}",
                message.ChannelId, message.SenderId, message.MessageType);
        }

        if (processed % 1000 == 0)
        {
            logger.LogInformation("Chat messages processed: {Count}", processed);
        }

        await Task.CompletedTask;
    }
}
