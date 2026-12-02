using Microsoft.Extensions.Logging;
using Zebecto.LogIngestion.Core.Domain;

namespace Zebecto.LogIngestion.Core.Ingestion;

/// <summary>
/// Transport-agnostic ingestion pipeline: parse a batch of raw messages, drop invalid ones, store the rest.
/// </summary>
public sealed partial class LogIngestionProcessor(
    ILogMessageParser parser,
    ILogEventStore store,
    ILogger<LogIngestionProcessor> logger)
{
    // Field required by the [LoggerMessage] source generator (it does not see primary-constructor parameters).
    private readonly ILogger _logger = logger;

    /// <summary>
    /// Processes a batch. Invalid messages are logged and skipped (they are not retried, since retrying
    /// cannot fix them). Store failures propagate to the caller, which is responsible for retrying.
    /// </summary>
    public async Task<BatchResult> ProcessAsync(IReadOnlyList<IncomingMessage> messages, CancellationToken cancellationToken)
    {
        ArgumentNullException.ThrowIfNull(messages);

        var events = new List<LogEvent>(messages.Count);
        var rejected = 0;

        foreach (var message in messages)
        {
            var result = parser.Parse(message);
            if (result.IsSuccess)
            {
                events.Add(result.Event);
            }
            else
            {
                rejected++;
                LogRejected(message.Source.Topic, message.Source.Partition, message.Source.Offset, result.Error);
            }
        }

        var inserted = events.Count == 0 ? 0 : await store.AddBatchAsync(events, cancellationToken).ConfigureAwait(false);

        return new BatchResult(
            Received: messages.Count,
            Inserted: inserted,
            Duplicates: events.Count - inserted,
            Rejected: rejected);
    }

    [LoggerMessage(Level = LogLevel.Warning,
        Message = "Skipping invalid message at {Topic}[{Partition}]@{Offset}: {Reason}")]
    private partial void LogRejected(string topic, int partition, long offset, string reason);
}

/// <summary>Summary of a processed batch.</summary>
public sealed record BatchResult(int Received, int Inserted, int Duplicates, int Rejected);
