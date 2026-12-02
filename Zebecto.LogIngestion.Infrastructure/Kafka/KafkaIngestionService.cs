using Confluent.Kafka;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Options;
using Zebecto.LogIngestion.Core.Domain;
using Zebecto.LogIngestion.Core.Ingestion;
using Zebecto.LogIngestion.Infrastructure.Health;

namespace Zebecto.LogIngestion.Infrastructure.Kafka;

/// <summary>
/// Long-running consumer loop: pull from Kafka → buffer → persist batch → commit offsets.
///
/// Delivery guarantee: at-least-once from Kafka, made effectively-once in the database by idempotent writes
/// (unique topic/partition/offset). Offsets are committed only after a batch is durably stored, so a crash at any
/// point leads to redelivery, never to loss.
///
/// Failure handling:
///  - Invalid message (bad JSON, missing fields): logged and skipped; it is committed with the rest of the batch.
///  - Database failure (after EF's transient retries): the consumer rewinds to the start of the batch and retries
///    with exponential backoff. Ingestion pauses rather than dropping data while the database is down.
///  - Fatal Kafka error: the exception escapes, the host stops, and the orchestrator restarts the process.
/// </summary>
internal sealed partial class KafkaIngestionService(
    IKafkaConsumerFactory consumerFactory,
    LogIngestionProcessor processor,
    IngestionHealthState healthState,
    IOptions<KafkaOptions> kafkaOptions,
    IOptions<IngestionOptions> ingestionOptions,
    TimeProvider timeProvider,
    ILogger<KafkaIngestionService> logger) : BackgroundService
{
    private static readonly TimeSpan MaxPollTimeout = TimeSpan.FromMilliseconds(500);

    // Field required by the [LoggerMessage] source generator (it does not see primary-constructor parameters).
    private readonly ILogger _logger = logger;

    // Consume() is a blocking call, so the loop runs on a thread-pool thread instead of the host's startup path.
    protected override Task ExecuteAsync(CancellationToken stoppingToken) =>
        Task.Run(() => RunAsync(stoppingToken), CancellationToken.None);

    private async Task RunAsync(CancellationToken stoppingToken)
    {
        var options = ingestionOptions.Value;
        var batch = new PendingBatch(timeProvider);

        using var consumer = consumerFactory.Create(batch.RemovePartitions);
        consumer.Subscribe(kafkaOptions.Value.Topics);
        LogStarted(string.Join(", ", kafkaOptions.Value.Topics), kafkaOptions.Value.GroupId);
        healthState.MarkRunning();

        try
        {
            while (!stoppingToken.IsCancellationRequested)
            {
                healthState.Heartbeat();

                var result = Consume(consumer, GetPollTimeout(batch, options));
                if (result?.Message is not null)
                {
                    batch.Add(ToIncomingMessage(result));
                }

                var isDue = batch.Count >= options.BatchSize || (batch.Count > 0 && batch.Age >= options.MaxBatchWait);
                if (!isDue)
                {
                    continue;
                }

                if (!await TryFlushAsync(consumer, batch, stoppingToken).ConfigureAwait(false))
                {
                    await DelayBeforeRetryAsync(healthState.ConsecutiveFailures, options, stoppingToken).ConfigureAwait(false);
                }
            }
        }
        catch (OperationCanceledException) when (stoppingToken.IsCancellationRequested)
        {
            // Normal shutdown.
        }
        finally
        {
            healthState.MarkStopped();
            await FlushOnShutdownAsync(consumer, batch, options.ShutdownFlushTimeout).ConfigureAwait(false);
            CloseConsumer(consumer);
        }
    }

    private ConsumeResult<Ignore, string>? Consume(IConsumer<Ignore, string> consumer, TimeSpan timeout)
    {
        try
        {
            return consumer.Consume(timeout);
        }
        catch (ConsumeException ex) when (!ex.Error.IsFatal)
        {
            LogConsumeError(ex, ex.Error.Code, ex.Error.Reason);
            return null;
        }
    }

    /// <summary>Persists the batch and commits its offsets. Returns <c>false</c> (after rewinding) on failure.</summary>
    private async Task<bool> TryFlushAsync(
        IConsumer<Ignore, string> consumer, PendingBatch batch, CancellationToken cancellationToken)
    {
        try
        {
            var result = await processor.ProcessAsync(batch.Messages, cancellationToken).ConfigureAwait(false);
            Commit(consumer, batch.GetCommitOffsets());
            LogBatchProcessed(result.Received, result.Inserted, result.Duplicates, result.Rejected);
            healthState.RecordBatchSucceeded();
            batch.Clear();
            return true;
        }
        catch (Exception ex) when (ex is not OperationCanceledException || !cancellationToken.IsCancellationRequested)
        {
            LogBatchFailed(ex, batch.Count);
            healthState.RecordBatchFailed();
            Rewind(consumer, batch.GetRewindOffsets());
            batch.Clear();
            return false;
        }
    }

    private void Commit(IConsumer<Ignore, string> consumer, IReadOnlyList<TopicPartitionOffset> offsets)
    {
        try
        {
            consumer.Commit(offsets);
        }
        catch (KafkaException ex)
        {
            // Data is already stored. If the commit is lost (e.g. a rebalance is in progress), the messages are
            // redelivered and skipped as duplicates, so this is safe to tolerate.
            LogCommitFailed(ex, ex.Error.Code, ex.Error.Reason);
        }
    }

    /// <summary>Moves the consumer back to the first message of the failed batch so it is read again.</summary>
    private void Rewind(IConsumer<Ignore, string> consumer, IReadOnlyList<TopicPartitionOffset> offsets)
    {
        foreach (var offset in offsets)
        {
            try
            {
                consumer.Seek(offset);
            }
            catch (KafkaException ex)
            {
                // The partition was revoked in the meantime; its new owner resumes from the last commit.
                LogSeekFailed(ex, offset.TopicPartition.ToString());
            }
        }
    }

    private Task DelayBeforeRetryAsync(int consecutiveFailures, IngestionOptions options, CancellationToken cancellationToken)
    {
        var exponent = Math.Min(consecutiveFailures - 1, 16);
        var delay = TimeSpan.FromTicks(Math.Min(
            options.RetryInitialDelay.Ticks * (1L << exponent),
            options.RetryMaxDelay.Ticks));

        LogRetryScheduled(delay, consecutiveFailures);
        return Task.Delay(delay, timeProvider, cancellationToken);
    }

    private async Task FlushOnShutdownAsync(IConsumer<Ignore, string> consumer, PendingBatch batch, TimeSpan timeout)
    {
        if (batch.Count == 0 || timeout <= TimeSpan.Zero)
        {
            return;
        }

        using var cts = new CancellationTokenSource(timeout, timeProvider);
        try
        {
            await TryFlushAsync(consumer, batch, cts.Token).ConfigureAwait(false);
        }
        catch (OperationCanceledException)
        {
            LogShutdownFlushTimedOut(batch.Count);
        }
    }

    private void CloseConsumer(IConsumer<Ignore, string> consumer)
    {
        try
        {
            consumer.Close(); // leaves the group cleanly so partitions are reassigned immediately
            LogStopped();
        }
        catch (KafkaException ex)
        {
            LogCloseFailed(ex);
        }
    }

    private static TimeSpan GetPollTimeout(PendingBatch batch, IngestionOptions options)
    {
        if (batch.Count == 0)
        {
            return MaxPollTimeout;
        }

        var untilDue = options.MaxBatchWait - batch.Age;
        return untilDue <= TimeSpan.Zero ? TimeSpan.Zero : untilDue < MaxPollTimeout ? untilDue : MaxPollTimeout;
    }

    private static IncomingMessage ToIncomingMessage(ConsumeResult<Ignore, string> result)
    {
        var timestamp = result.Message.Timestamp;
        DateTimeOffset? brokerTimestamp = timestamp.Type == TimestampType.NotAvailable
            ? null
            : new DateTimeOffset(timestamp.UtcDateTime, TimeSpan.Zero);

        return new IncomingMessage(
            new SourcePosition(result.Topic, result.Partition.Value, result.Offset.Value),
            result.Message.Value,
            brokerTimestamp);
    }

    [LoggerMessage(Level = LogLevel.Information, Message = "Consuming topics [{Topics}] as group '{GroupId}'.")]
    private partial void LogStarted(string topics, string groupId);

    [LoggerMessage(Level = LogLevel.Information, Message = "Consumer closed.")]
    private partial void LogStopped();

    [LoggerMessage(Level = LogLevel.Warning, Message = "Consume error {Code}: {Reason}")]
    private partial void LogConsumeError(Exception exception, ErrorCode code, string reason);

    [LoggerMessage(Level = LogLevel.Information,
        Message = "Batch processed: {Received} received, {Inserted} inserted, {Duplicates} duplicates, {Rejected} rejected.")]
    private partial void LogBatchProcessed(int received, int inserted, int duplicates, int rejected);

    [LoggerMessage(Level = LogLevel.Error, Message = "Failed to persist a batch of {Count} messages; it will be retried.")]
    private partial void LogBatchFailed(Exception exception, int count);

    [LoggerMessage(Level = LogLevel.Warning, Message = "Offset commit failed ({Code}: {Reason}); messages may be redelivered and deduplicated.")]
    private partial void LogCommitFailed(Exception exception, ErrorCode code, string reason);

    [LoggerMessage(Level = LogLevel.Debug, Message = "Could not rewind {Partition}; it is no longer assigned.")]
    private partial void LogSeekFailed(Exception exception, string partition);

    [LoggerMessage(Level = LogLevel.Warning, Message = "Retrying in {Delay} (consecutive failures: {Failures}).")]
    private partial void LogRetryScheduled(TimeSpan delay, int failures);

    [LoggerMessage(Level = LogLevel.Warning,
        Message = "Shutdown flush timed out; {Count} uncommitted messages will be redelivered on next start.")]
    private partial void LogShutdownFlushTimedOut(int count);

    [LoggerMessage(Level = LogLevel.Warning, Message = "Error while closing the Kafka consumer.")]
    private partial void LogCloseFailed(Exception exception);
}
