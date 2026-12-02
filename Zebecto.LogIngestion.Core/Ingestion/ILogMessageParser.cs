namespace Zebecto.LogIngestion.Core.Ingestion;

/// <summary>
/// Turns a raw bus message into a <see cref="Domain.LogEvent"/>.
/// </summary>
public interface ILogMessageParser
{
    ParseResult Parse(IncomingMessage message);
}
