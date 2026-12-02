using System.Diagnostics.CodeAnalysis;
using Zebecto.LogIngestion.Core.Domain;

namespace Zebecto.LogIngestion.Core.Ingestion;

/// <summary>
/// Turns a raw bus message into a <see cref="LogEvent"/>.
/// </summary>
public interface ILogMessageParser
{
    ParseResult Parse(IncomingMessage message);
}

/// <summary>
/// Outcome of parsing a message: either a valid <see cref="LogEvent"/> or a rejection reason.
/// Invalid messages are expected data (not exceptional), so they are modelled as a result rather than thrown.
/// </summary>
public sealed class ParseResult
{
    private ParseResult(LogEvent? logEvent, string? error)
    {
        Event = logEvent;
        Error = error;
    }

    public LogEvent? Event { get; }

    public string? Error { get; }

    [MemberNotNullWhen(true, nameof(Event))]
    [MemberNotNullWhen(false, nameof(Error))]
    public bool IsSuccess => Event is not null;

    public static ParseResult Success(LogEvent logEvent) => new(logEvent, null);

    public static ParseResult Failure(string error) => new(null, error);
}
