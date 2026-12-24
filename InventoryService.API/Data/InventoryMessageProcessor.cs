using Microsoft.EntityFrameworkCore;

namespace InventoryService.API.Data;

/// <summary>Durably records processed IDs. Put the real inventory DB update in the same transaction below.</summary>
public sealed class InventoryMessageProcessor(IDbContextFactory<InventoryDbContext> dbFactory)
{
    public async Task<bool> TryProcessAsync(
        string consumerName, string messageId, CancellationToken cancellationToken = default)
    {
        await using var db = await dbFactory.CreateDbContextAsync(cancellationToken);
        await using var transaction = await db.Database.BeginTransactionAsync(cancellationToken);

        var alreadyProcessed = await db.ProcessedMessages.AnyAsync(
            x => x.ConsumerName == consumerName && x.MessageId == messageId, cancellationToken);

        if (alreadyProcessed)
            return false;

        db.ProcessedMessages.Add(new ProcessedMessage
        {
            ConsumerName = consumerName,
            MessageId = messageId,
            ProcessedAtUtc = DateTime.UtcNow
        });

        // IMPORTANT: apply the actual stock update here, using this same DbContext/transaction.
        // Never commit the processed-message marker separately from the business change.
        try
        {
            await db.SaveChangesAsync(cancellationToken);
            await transaction.CommitAsync(cancellationToken);
            return true;
        }
        catch (DbUpdateException)
        {
            await transaction.RollbackAsync(cancellationToken);

            // Another instance may have inserted the same unique key at the same time.
            await using var verificationDb = await dbFactory.CreateDbContextAsync(cancellationToken);
            var nowProcessed = await verificationDb.ProcessedMessages.AnyAsync(
                x => x.ConsumerName == consumerName && x.MessageId == messageId, cancellationToken);

            if (nowProcessed)
                return false;

            throw;
        }
    }
}
