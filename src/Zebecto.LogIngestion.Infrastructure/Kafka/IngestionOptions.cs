using System.ComponentModel.DataAnnotations;

namespace Zebecto.LogIngestion.Infrastructure.Kafka;

/// <summary>Batching and retry behaviour of the ingestion loop.</summary>
public sealed class IngestionOptions
{
    public const string SectionName = "Ingestion";

    /// <summary>Flush to the database once this many messages are buffered.</summary>
    [Range(1, 50_000)]
    public int BatchSize { get; set; } = 500;

    /// <summary>Flush to the database at least this often while messages are buffered (bounds latency).</summary>
    [Range(typeof(TimeSpan), "00:00:00.010", "00:01:00")]
    public TimeSpan MaxBatchWait { get; set; } = TimeSpan.FromSeconds(2);

    /// <summary>First delay before retrying a batch whose database write failed.</summary>
    [Range(typeof(TimeSpan), "00:00:00.010", "00:01:00")]
    public TimeSpan RetryInitialDelay { get; set; } = TimeSpan.FromSeconds(1);

    /// <summary>
    /// Cap for the exponential retry delay. Must stay well below the consumer's <c>max.poll.interval.ms</c>
    /// (default 5 minutes), otherwise the broker evicts this consumer from the group.
    /// </summary>
    [Range(typeof(TimeSpan), "00:00:00.010", "00:02:00")]
    public TimeSpan RetryMaxDelay { get; set; } = TimeSpan.FromSeconds(30);

    /// <summary>How long to spend flushing buffered messages on shutdown.</summary>
    [Range(typeof(TimeSpan), "00:00:00", "00:01:00")]
    public TimeSpan ShutdownFlushTimeout { get; set; } = TimeSpan.FromSeconds(10);
}
