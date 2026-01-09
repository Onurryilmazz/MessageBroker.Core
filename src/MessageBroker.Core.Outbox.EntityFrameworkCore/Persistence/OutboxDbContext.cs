using MessageBroker.Core.Outbox.Models;
using Microsoft.EntityFrameworkCore;

namespace MessageBroker.Core.Outbox.EntityFrameworkCore.Persistence;

public class OutboxDbContext(DbContextOptions<OutboxDbContext> options) : DbContext(options)
{
    public DbSet<OutboxMessage> OutboxMessages { get; set; }

    protected override void OnModelCreating(ModelBuilder modelBuilder)
    {
        modelBuilder.Entity<OutboxMessage>(entity =>
        {
            entity.ToTable("OutboxMessages");
            entity.HasIndex(x => x.ProcessedAt);
            entity.HasIndex(x => x.CreatedAt);
        });
    }
}
