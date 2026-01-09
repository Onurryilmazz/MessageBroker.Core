
using MessageBroker.Core.RabbitMQ.Configuration.RabbitMqSettings;
using MessageBroker.Core.RabbitMQ.Interfaces;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Options;
using RabbitMQ.Client;
using ExchangeType = MessageBroker.Core.RabbitMQ.Configuration.Enums.ExchangeType;

namespace MessageBroker.Core.RabbitMQ.Services;

/// <summary>
/// RabbitMQ Admin Service Implementation
/// </summary>
public class RabbitMQAdminService(
    IOptions<RabbitMQSettings> settings,
    ILogger<RabbitMQAdminService> logger)
    : IRabbitMQAdminService
{
    private readonly RabbitMQSettings _settings = settings.Value;
    private readonly SemaphoreSlim _connectionLock = new(1, 1);

    private IConnection? _connection;
    private IChannel? _channel;
    private bool _disposed;

    private async Task EnsureConnectionAsync(CancellationToken cancellationToken = default)
    {
        if (_connection?.IsOpen == true && _channel?.IsOpen == true)
            return;

        await _connectionLock.WaitAsync(cancellationToken);
        try
        {
            if (_connection?.IsOpen == true && _channel?.IsOpen == true)
                return;

            var factory = new ConnectionFactory
            {
                HostName = _settings.HostName,
                Port = _settings.Port,
                UserName = _settings.UserName,
                Password = _settings.Password,
                VirtualHost = _settings.VirtualHost,
                ClientProvidedName = $"{_settings.ClientId}-admin"
            };

            _connection = await factory.CreateConnectionAsync(cancellationToken);
            _channel = await _connection.CreateChannelAsync(cancellationToken: cancellationToken);
        }
        finally
        {
            _connectionLock.Release();
        }
    }

    public async Task<bool> CreateExchangeAsync(ExchangeConfiguration config, CancellationToken cancellationToken = default)
    {
        try
        {
            await EnsureConnectionAsync(cancellationToken);
            if (_channel == null) return false;

            var exchangeType = config.Type switch
            {
                ExchangeType.Direct => "direct",
                ExchangeType.Topic => "topic",
                ExchangeType.Fanout => "fanout",
                ExchangeType.Headers => "headers",
                _ => "direct"
            };

            await _channel.ExchangeDeclareAsync(
                exchange: config.Name,
                type: exchangeType,
                durable: config.Durable,
                autoDelete: config.AutoDelete,
                arguments: config.Arguments?.ToDictionary(k => k.Key, v => (object?)v.Value),
                cancellationToken: cancellationToken);

            logger.LogInformation("Exchange created: {Exchange}, Type={Type}", config.Name, exchangeType);
            return true;
        }
        catch (Exception ex)
        {
            logger.LogError(ex, "Failed to create exchange: {Exchange}", config.Name);
            return false;
        }
    }

    public async Task<bool> ExchangeExistsAsync(string exchangeName, CancellationToken cancellationToken = default)
    {
        try
        {
            await EnsureConnectionAsync(cancellationToken);
            if (_channel == null) return false;

            await _channel.ExchangeDeclarePassiveAsync(exchangeName, cancellationToken);
            return true;
        }
        catch
        {
            return false;
        }
    }

    public async Task<bool> CreateQueueAsync(QueueConfiguration config, CancellationToken cancellationToken = default)
    {
        try
        {
            await EnsureConnectionAsync(cancellationToken);
            if (_channel == null) return false;

            await _channel.QueueDeclareAsync(
                queue: config.Name,
                durable: config.Durable,
                exclusive: config.Exclusive,
                autoDelete: config.AutoDelete,
                arguments: config.Arguments?.ToDictionary(k => k.Key, v => (object?)v.Value),
                cancellationToken: cancellationToken);

            // Bind to exchange if specified
            if (!string.IsNullOrEmpty(config.Exchange))
            {
                await _channel.QueueBindAsync(
                    queue: config.Name,
                    exchange: config.Exchange,
                    routingKey: config.RoutingKey ?? string.Empty,
                    cancellationToken: cancellationToken);
            }

            logger.LogInformation("Queue created: {Queue}, Exchange={Exchange}, RoutingKey={Key}",
                config.Name, config.Exchange, config.RoutingKey);
            return true;
        }
        catch (Exception ex)
        {
            logger.LogError(ex, "Failed to create queue: {Queue}", config.Name);
            return false;
        }
    }

    public async Task<bool> QueueExistsAsync(string queueName, CancellationToken cancellationToken = default)
    {
        try
        {
            await EnsureConnectionAsync(cancellationToken);
            if (_channel == null) return false;

            await _channel.QueueDeclarePassiveAsync(queueName, cancellationToken);
            return true;
        }
        catch
        {
            return false;
        }
    }

    public async Task<bool> BindQueueAsync(string queueName, string exchangeName, string routingKey, CancellationToken cancellationToken = default)
    {
        try
        {
            await EnsureConnectionAsync(cancellationToken);
            if (_channel == null) return false;

            await _channel.QueueBindAsync(
                queue: queueName,
                exchange: exchangeName,
                routingKey: routingKey,
                cancellationToken: cancellationToken);

            logger.LogInformation("Queue bound: {Queue} -> {Exchange} [{Key}]", queueName, exchangeName, routingKey);
            return true;
        }
        catch (Exception ex)
        {
            logger.LogError(ex, "Failed to bind queue: {Queue} -> {Exchange}", queueName, exchangeName);
            return false;
        }
    }

    public async Task<bool> DeleteExchangeAsync(string exchangeName, CancellationToken cancellationToken = default)
    {
        try
        {
            await EnsureConnectionAsync(cancellationToken);
            if (_channel == null) return false;

            await _channel.ExchangeDeleteAsync(exchangeName, ifUnused: false, cancellationToken: cancellationToken);
            logger.LogInformation("Exchange deleted: {Exchange}", exchangeName);
            return true;
        }
        catch (Exception ex)
        {
            logger.LogError(ex, "Failed to delete exchange: {Exchange}", exchangeName);
            return false;
        }
    }

    public async Task<bool> DeleteQueueAsync(string queueName, CancellationToken cancellationToken = default)
    {
        try
        {
            await EnsureConnectionAsync(cancellationToken);
            if (_channel == null) return false;

            await _channel.QueueDeleteAsync(queueName, ifUnused: false, ifEmpty: false, cancellationToken: cancellationToken);
            logger.LogInformation("Queue deleted: {Queue}", queueName);
            return true;
        }
        catch (Exception ex)
        {
            logger.LogError(ex, "Failed to delete queue: {Queue}", queueName);
            return false;
        }
    }

    public async Task<uint> PurgeQueueAsync(string queueName, CancellationToken cancellationToken = default)
    {
        try
        {
            await EnsureConnectionAsync(cancellationToken);
            if (_channel == null) return 0;

            var result = await _channel.QueuePurgeAsync(queueName, cancellationToken);
            logger.LogInformation("Queue purged: {Queue}, MessageCount={Count}", queueName, result);
            return result;
        }
        catch (Exception ex)
        {
            logger.LogError(ex, "Failed to purge queue: {Queue}", queueName);
            return 0;
        }
    }

    public async Task<uint> GetMessageCountAsync(string queueName, CancellationToken cancellationToken = default)
    {
        try
        {
            await EnsureConnectionAsync(cancellationToken);
            if (_channel == null) return 0;

            var result = await _channel.QueueDeclarePassiveAsync(queueName, cancellationToken);
            return result.MessageCount;
        }
        catch (Exception ex)
        {
            logger.LogError(ex, "Failed to get message count for queue: {Queue}", queueName);
            return 0;
        }
    }

    public void Dispose()
    {
        if (_disposed) return;

        try
        {
            _channel?.Dispose();
            _connection?.Dispose();
            _connectionLock.Dispose();
        }
        catch (Exception ex)
        {
            logger.LogError(ex, "Error disposing RabbitMQ Admin Service");
        }
        finally
        {
            _disposed = true;
        }
    }
}
