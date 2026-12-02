namespace Zebecto.LogIngestion.Core.Ingestion;

/// <summary>Summary of a processed batch.</summary>
public sealed record BatchResult(int Received, int Inserted, int Duplicates, int Rejected);
