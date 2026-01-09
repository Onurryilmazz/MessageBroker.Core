using MessageBroker.Core.Abstractions;
using MessageBroker.Core.Outbox.Abstractions;
using MessageBroker.Core.Outbox.Configuration;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Options;

namespace MessageBroker.Core.Outbox.Services;

public class OutboxProcessor(
    IServiceProvider serviceProvider,
    IOptions<OutboxSettings> settings,
    ILogger<OutboxProcessor> logger) 
    : BackgroundService
{
    private readonly OutboxSettings _settings = settings.Value;

    protected override async Task ExecuteAsync(CancellationToken stoppingToken)
    {
        logger.LogInformation("Outbox processor started.");

        while (!stoppingToken.IsCancellationRequested)
        {
            try
            {
                await ProcessOutboxMessagesAsync(stoppingToken);
            }
            catch (Exception ex)
            {
                logger.LogError(ex, "Error occurred while processing outbox messages.");
            }

            await Task.Delay(_settings.PollingIntervalMs, stoppingToken);
        }

        logger.LogInformation("Outbox processor stopped.");
    }

    private async Task ProcessOutboxMessagesAsync(CancellationToken cancellationToken)
    {
        using var scope = serviceProvider.CreateScope();
        var store = scope.ServiceProvider.GetRequiredService<IOutboxStore>();
        var broker = scope.ServiceProvider.GetRequiredService<IMessageBroker>();

        var messages = await store.GetUnprocessedMessagesAsync(_settings.BatchSize, cancellationToken);

        foreach (var message in messages)
        {
            try
            {
                if (message.Broker == "rabbitmq")
                {
                    var producer = scope.ServiceProvider.GetRequiredService<IRabbitMQProducer>();
                    await producer.PublishAsync(message.Destination, message.RoutingKey ?? string.Empty, message.Payload, cancellationToken);
                }
                else if (message.Broker == "kafka")
                {
                    var producer = scope.ServiceProvider.GetRequiredService<IKafkaProducer>();
                    await producer.PublishAsync(message.Destination, message.RoutingKey, message.Payload, cancellationToken);
                }
                else
                {
                    await broker.Default.PublishAsync(message.Destination, message.RoutingKey ?? string.Empty, message.Payload, cancellationToken);
                }
                
                await store.MarkAsProcessedAsync(message.Id, cancellationToken);
                logger.LogDebug("Outbox message {Id} (MessageId: {MessageId}) processed successfully.", message.Id, message.MessageId);
            }
            catch (Exception ex)
            {
                logger.LogError(ex, "Failed to process outbox message {Id} (MessageId: {MessageId}).", message.Id, message.MessageId);
                await store.MarkAsFailedAsync(message.Id, ex.Message, cancellationToken);
            }
        }
    }
}
