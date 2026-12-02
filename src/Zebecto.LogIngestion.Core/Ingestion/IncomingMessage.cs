using Zebecto.LogIngestion.Core.Domain;

namespace Zebecto.LogIngestion.Core.Ingestion;

/// <summary>
/// A raw message pulled from the bus, independent of the transport (Kafka) client library.
/// </summary>
/// <param name="Source">Topic / partition / offset of the message.</param>
/// <param name="Value">The raw message payload (expected to be JSON), or <c>null</c> for tombstones.</param>
/// <param name="BrokerTimestamp">Timestamp attached by the producer or broker, if any.</param>
public sealed record IncomingMessage(SourcePosition Source, string? Value, DateTimeOffset? BrokerTimestamp);
