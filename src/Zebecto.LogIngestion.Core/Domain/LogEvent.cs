namespace Zebecto.LogIngestion.Core.Domain;

/// <summary>
/// A log event received from the message bus and persisted to the database.
/// </summary>
public sealed class LogEvent
{
    public const int EventTypeMaxLength = 256;
    public const int SourceTopicMaxLength = 255;

    /// <summary>Database identity.</summary>
    public long Id { get; private set; }

    /// <summary>Kind of event, e.g. <c>user.login</c> or <c>order.failed</c>.</summary>
    public required string EventType { get; init; }

    /// <summary>The log content itself.</summary>
    public required string Content { get; init; }

    /// <summary>Free-form metadata stored as a raw JSON object, or <c>null</c> when absent.</summary>
    public string? Metadata { get; init; }

    /// <summary>When the event happened (from the message, or the broker timestamp as a fallback).</summary>
    public required DateTimeOffset OccurredAt { get; init; }

    /// <summary>When this service ingested the event.</summary>
    public required DateTimeOffset IngestedAt { get; init; }

    // Where the event came from on the bus. Together, these three uniquely identify it.

    /// <summary>Topic the event was read from.</summary>
    public required string SourceTopic { get; init; }

    /// <summary>Partition the event was read from.</summary>
    public required int SourcePartition { get; init; }

    /// <summary>Offset of the event within its partition.</summary>
    public required long SourceOffset { get; init; }
}

/// <summary>
/// Position of a message on the bus (topic / partition / offset). Used for idempotent writes:
/// a redelivered message maps to the same position and is not stored twice.
/// </summary>
public sealed record SourcePosition(string Topic, int Partition, long Offset);
