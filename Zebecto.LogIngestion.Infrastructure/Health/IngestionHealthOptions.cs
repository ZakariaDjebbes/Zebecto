using System.ComponentModel.DataAnnotations;

namespace Zebecto.LogIngestion.Infrastructure.Health;

public sealed class IngestionHealthOptions
{
    public const string SectionName = "HealthChecks";

    /// <summary>
    /// Liveness fails if the consumer loop has not completed an iteration for this long. It must exceed the
    /// longest legitimate pause: a batch write including EF's transient retries, or the ingestion retry delay
    /// (at most 2 minutes, hence the 3-minute minimum). The default matches Kafka's <c>max.poll.interval.ms</c>
    /// (5 minutes), past which the broker considers the consumer dead anyway.
    /// </summary>
    [Range(typeof(TimeSpan), "00:03:00", "01:00:00")]
    public TimeSpan LivenessTimeout { get; set; } = TimeSpan.FromMinutes(5);
}
