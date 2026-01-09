using MessageBroker.Core.Outbox.Abstractions;
using MessageBroker.Core.Outbox.Models;
using Microsoft.EntityFrameworkCore;

namespace MessageBroker.Core.Outbox.EntityFrameworkCore.Persistence;

public class EfOutboxStore(OutboxDbContext dbContext) : IOutboxStore
{
    public async Task StoreAsync(OutboxMessage message, CancellationToken cancellationToken = default)
    {
        await dbContext.OutboxMessages.AddAsync(message, cancellationToken);
        await dbContext.SaveChangesAsync(cancellationToken);
    }

    public async Task<IEnumerable<OutboxMessage>> GetUnprocessedMessagesAsync(int batchSize, CancellationToken cancellationToken = default)
    {
        return await dbContext.OutboxMessages
            .Where(x => x.ProcessedAt == null)
            .OrderBy(x => x.CreatedAt)
            .Take(batchSize)
            .ToListAsync(cancellationToken);
    }

    public async Task MarkAsProcessedAsync(Guid id, CancellationToken cancellationToken = default)
    {
        var message = await dbContext.OutboxMessages.FindAsync(new object[] { id }, cancellationToken);
        if (message != null)
        {
            message.ProcessedAt = DateTime.UtcNow;
            await dbContext.SaveChangesAsync(cancellationToken);
        }
    }

    public async Task MarkAsFailedAsync(Guid id, string error, CancellationToken cancellationToken = default)
    {
        var message = await dbContext.OutboxMessages.FindAsync(new object[] { id }, cancellationToken);
        if (message != null)
        {
            message.RetryCount++;
            message.Error = error;
            await dbContext.SaveChangesAsync(cancellationToken);
        }
    }
}
