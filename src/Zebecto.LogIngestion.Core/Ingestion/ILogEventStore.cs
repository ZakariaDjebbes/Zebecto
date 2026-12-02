using Zebecto.LogIngestion.Core.Domain;

namespace Zebecto.LogIngestion.Core.Ingestion;

/// <summary>
/// Persists log events.
/// </summary>
public interface ILogEventStore
{
    /// <summary>
    /// Atomically stores a batch of events. Must be idempotent: events whose source position
    /// (topic / partition / offset) is already stored are skipped, so redelivered messages are safe.
    /// </summary>
    /// <returns>The number of events actually inserted (excluding duplicates).</returns>
    Task<int> AddBatchAsync(IReadOnlyCollection<LogEvent> events, CancellationToken cancellationToken);
}
