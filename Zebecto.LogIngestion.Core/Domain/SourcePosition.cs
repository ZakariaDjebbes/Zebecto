namespace Zebecto.LogIngestion.Core.Domain;

/// <summary>
/// Position of a message on the bus (topic / partition / offset). Used for idempotent writes:
/// a redelivered message maps to the same position and is not stored twice.
/// </summary>
public sealed record SourcePosition(string Topic, int Partition, long Offset);
