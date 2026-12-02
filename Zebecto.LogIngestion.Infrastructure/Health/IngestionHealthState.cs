namespace Zebecto.LogIngestion.Infrastructure.Health;

/// <summary>
/// Thread-safe snapshot of the consumer loop's state. Written by the consumer loop, read by health checks
/// (which run on request threads).
/// </summary>
public sealed class IngestionHealthState(TimeProvider timeProvider)
{
    private int _status = (int)ConsumerStatus.NotStarted;
    private long _lastHeartbeatUtcTicks;
    private long _lastSuccessfulBatchUtcTicks;
    private int _consecutiveFailures;

    public ConsumerStatus Status => (ConsumerStatus)Volatile.Read(ref _status);

    /// <summary>Last time the consumer loop completed an iteration, or <c>null</c> if it never ran.</summary>
    public DateTimeOffset? LastHeartbeat => FromTicks(Interlocked.Read(ref _lastHeartbeatUtcTicks));

    /// <summary>Last time a batch was persisted and committed, or <c>null</c> if none yet.</summary>
    public DateTimeOffset? LastSuccessfulBatch => FromTicks(Interlocked.Read(ref _lastSuccessfulBatchUtcTicks));

    /// <summary>Number of batch writes that failed in a row (0 when healthy).</summary>
    public int ConsecutiveFailures => Volatile.Read(ref _consecutiveFailures);

    public void MarkRunning()
    {
        Heartbeat();
        Volatile.Write(ref _status, (int)ConsumerStatus.Running);
    }

    public void MarkStopped() => Volatile.Write(ref _status, (int)ConsumerStatus.Stopped);

    public void Heartbeat() => Interlocked.Exchange(ref _lastHeartbeatUtcTicks, timeProvider.GetUtcNow().UtcTicks);

    public void RecordBatchSucceeded()
    {
        Interlocked.Exchange(ref _lastSuccessfulBatchUtcTicks, timeProvider.GetUtcNow().UtcTicks);
        Volatile.Write(ref _consecutiveFailures, 0);
    }

    public void RecordBatchFailed() => Interlocked.Increment(ref _consecutiveFailures);

    private static DateTimeOffset? FromTicks(long ticks) =>
        ticks == 0 ? null : new DateTimeOffset(ticks, TimeSpan.Zero);
}
