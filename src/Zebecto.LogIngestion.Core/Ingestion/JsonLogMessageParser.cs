using System.Text.Json;
using Zebecto.LogIngestion.Core.Domain;

namespace Zebecto.LogIngestion.Core.Ingestion;

/// <summary>
/// Parses the JSON log envelope:
/// <code>
/// {
///   "eventType": "user.login",            // required, non-empty string
///   "content":   "User 42 logged in",     // required; a string, or any JSON value (stored as raw JSON)
///   "timestamp": "2026-12-02T10:15:00Z",  // optional ISO-8601; defaults to the broker timestamp
///   "metadata":  { "host": "web-01" }     // optional JSON object, stored as-is
/// }
/// </code>
/// Property names are case-insensitive. Unknown properties are ignored.
/// </summary>
public sealed class JsonLogMessageParser(TimeProvider timeProvider) : ILogMessageParser
{
    private static readonly JsonSerializerOptions SerializerOptions = new(JsonSerializerDefaults.Web);

    public ParseResult Parse(IncomingMessage message)
    {
        ArgumentNullException.ThrowIfNull(message);

        if (string.IsNullOrWhiteSpace(message.Value))
        {
            return ParseResult.Failure("Message has no payload.");
        }

        LogMessageEnvelope? envelope;
        try
        {
            envelope = JsonSerializer.Deserialize<LogMessageEnvelope>(message.Value, SerializerOptions);
        }
        catch (JsonException ex)
        {
            return ParseResult.Failure($"Payload is not valid JSON for a log message: {ex.Message}");
        }

        if (envelope is null)
        {
            return ParseResult.Failure("Payload is JSON null.");
        }

        var eventType = envelope.EventType?.Trim();
        if (string.IsNullOrEmpty(eventType))
        {
            return ParseResult.Failure("'eventType' is missing or empty.");
        }

        if (eventType.Length > LogEvent.EventTypeMaxLength)
        {
            return ParseResult.Failure($"'eventType' exceeds {LogEvent.EventTypeMaxLength} characters.");
        }

        var content = ReadContent(envelope.Content);
        if (content is null)
        {
            return ParseResult.Failure("'content' is missing or null.");
        }

        if (!TryReadMetadata(envelope.Metadata, out var metadata))
        {
            return ParseResult.Failure("'metadata' must be a JSON object when present.");
        }

        var ingestedAt = timeProvider.GetUtcNow();

        return ParseResult.Success(new LogEvent
        {
            EventType = eventType,
            Content = content,
            Metadata = metadata,
            OccurredAt = envelope.Timestamp ?? message.BrokerTimestamp ?? ingestedAt,
            IngestedAt = ingestedAt,
            SourceTopic = message.Source.Topic,
            SourcePartition = message.Source.Partition,
            SourceOffset = message.Source.Offset,
        });
    }

    /// <summary>A JSON string is stored as plain text; any other JSON value is stored as its raw JSON text.</summary>
    private static string? ReadContent(JsonElement content) => content.ValueKind switch
    {
        JsonValueKind.Undefined or JsonValueKind.Null => null,
        JsonValueKind.String => content.GetString(),
        _ => content.GetRawText(),
    };

    /// <summary>
    /// Metadata must be an object (or absent). Restricting it to objects keeps it queryable with
    /// SQL Server's JSON functions and satisfies the ISJSON check constraint on every SQL Server version.
    /// </summary>
    private static bool TryReadMetadata(JsonElement metadata, out string? json)
    {
        switch (metadata.ValueKind)
        {
            case JsonValueKind.Undefined or JsonValueKind.Null:
                json = null;
                return true;
            case JsonValueKind.Object:
                json = metadata.GetRawText();
                return true;
            default:
                json = null;
                return false;
        }
    }

    /// <summary>Wire format of a log message on the bus.</summary>
    private sealed record LogMessageEnvelope(
        string? EventType,
        JsonElement Content,
        DateTimeOffset? Timestamp,
        JsonElement Metadata);
}
