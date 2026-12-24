using Microsoft.EntityFrameworkCore;

namespace InventoryService.API.Data;

public sealed class InventoryDbContext(DbContextOptions<InventoryDbContext> options) : DbContext(options)
{
    public DbSet<ProcessedMessage> ProcessedMessages => Set<ProcessedMessage>();

    protected override void OnModelCreating(ModelBuilder modelBuilder)
    {
        modelBuilder.Entity<ProcessedMessage>(entity =>
        {
            entity.Property(x => x.ConsumerName).HasMaxLength(200);
            entity.Property(x => x.MessageId).HasMaxLength(200);
            entity.HasIndex(x => new { x.ConsumerName, x.MessageId }).IsUnique();
        });
    }
}

public sealed class ProcessedMessage
{
    public long Id { get; set; }
    public string ConsumerName { get; set; } = string.Empty;
    public string MessageId { get; set; } = string.Empty;
    public DateTime ProcessedAtUtc { get; set; } = DateTime.UtcNow;
}
