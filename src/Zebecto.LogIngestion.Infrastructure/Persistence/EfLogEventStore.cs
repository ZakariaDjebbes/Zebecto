using Microsoft.EntityFrameworkCore;
using Zebecto.LogIngestion.Core.Domain;
using Zebecto.LogIngestion.Core.Ingestion;

namespace Zebecto.LogIngestion.Infrastructure.Persistence;

/// <summary>
/// EF Core implementation of <see cref="ILogEventStore"/>.
/// A short-lived DbContext is created per batch (the store itself is a singleton used by a long-running consumer).
/// </summary>
internal sealed class EfLogEventStore(IDbContextFactory<LogIngestionDbContext> contextFactory) : ILogEventStore
{
    public async Task<int> AddBatchAsync(IReadOnlyCollection<LogEvent> events, CancellationToken cancellationToken)
    {
        ArgumentNullException.ThrowIfNull(events);
        if (events.Count == 0)
        {
            return 0;
        }

        await using var db = await contextFactory.CreateDbContextAsync(cancellationToken).ConfigureAwait(false);

        // The execution strategy (EnableRetryOnFailure) retries the whole unit on transient SQL errors.
        // Each attempt re-checks for already-stored events, so a retry after an "unknown commit" stays correct.
        var strategy = db.Database.CreateExecutionStrategy();
        return await strategy.ExecuteAsync(async ct =>
        {
            db.ChangeTracker.Clear();

            var toInsert = await ExcludeAlreadyStoredAsync(db, events, ct).ConfigureAwait(false);
            if (toInsert.Count == 0)
            {
                return 0;
            }

            db.LogEvents.AddRange(toInsert);
            await db.SaveChangesAsync(ct).ConfigureAwait(false); // single implicit transaction: all or nothing
            return toInsert.Count;
        }, cancellationToken).ConfigureAwait(false);
    }

    /// <summary>
    /// Removes events whose source position is already in the database (redeliveries after a crash or
    /// rebalance) and duplicates within the batch itself. Uses one range query per topic-partition,
    /// served by the unique source index.
    /// </summary>
    private static async Task<List<LogEvent>> ExcludeAlreadyStoredAsync(
        LogIngestionDbContext db, IReadOnlyCollection<LogEvent> events, CancellationToken ct)
    {
        var result = new List<LogEvent>(events.Count);

        foreach (var partition in events.GroupBy(e => (e.SourceTopic, e.SourcePartition)))
        {
            var (topic, partitionId) = partition.Key;
            var minOffset = partition.Min(e => e.SourceOffset);
            var maxOffset = partition.Max(e => e.SourceOffset);

            var storedOffsets = await db.LogEvents
                .AsNoTracking()
                .Where(e => e.SourceTopic == topic
                            && e.SourcePartition == partitionId
                            && e.SourceOffset >= minOffset
                            && e.SourceOffset <= maxOffset)
                .Select(e => e.SourceOffset)
                .ToListAsync(ct)
                .ConfigureAwait(false);

            var seen = storedOffsets.ToHashSet();
            result.AddRange(partition.Where(e => seen.Add(e.SourceOffset)));
        }

        return result;
    }
}
