using System.Text.Json;

namespace Zebecto.LogIngestion.Core.Ingestion;

/// <summary>
/// Wire format of a log message on the bus. See <see cref="JsonLogMessageParser"/> for the field rules.
/// <see cref="JsonElement"/> is used for loosely-typed fields: an absent property yields
/// <see cref="JsonValueKind.Undefined"/>, which lets the parser tell "missing" from "null".
/// </summary>
internal sealed record LogMessageEnvelope(
    string? EventType,
    JsonElement Content,
    DateTimeOffset? Timestamp,
    JsonElement Metadata);
