using MessageBroker.Core.Models;
using MessageBroker.Core.Outbox.Abstractions;
using MessageBroker.Core.Outbox.Models;
using MessageBroker.Core.Serialization;

namespace MessageBroker.Core.Outbox.Services;

public interface IOutboxService
{
    Task StoreMessageAsync<T>(string destination, T message, string? routingKey = null, string? broker = null) where T : class;
}

public class OutboxService(
    IOutboxStore store,
    IMessageSerializer serializer) : IOutboxService
{
    public async Task StoreMessageAsync<T>(string destination, T message, string? routingKey = null, string? broker = null) where T : class
    {
        var outboxMessage = new OutboxMessage
        {
            MessageId = Guid.NewGuid().ToString(),
            Destination = destination,
            RoutingKey = routingKey,
            Broker = broker,
            ContentType = serializer.ContentType,
            Payload = serializer.SerializeToString(message)
        };

        await store.StoreAsync(outboxMessage);
    }
}
