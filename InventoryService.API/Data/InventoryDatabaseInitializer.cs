using Microsoft.EntityFrameworkCore;

namespace InventoryService.API.Data;

public sealed class InventoryDatabaseInitializer(IDbContextFactory<InventoryDbContext> dbFactory) : IHostedService
{
    public async Task StartAsync(CancellationToken cancellationToken)
    {
        await using var db = await dbFactory.CreateDbContextAsync(cancellationToken);
        await db.Database.EnsureCreatedAsync(cancellationToken);
    }

    public Task StopAsync(CancellationToken cancellationToken) => Task.CompletedTask;
}
