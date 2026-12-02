using Microsoft.Extensions.Diagnostics.HealthChecks;

namespace Zebecto.LogIngestion.Infrastructure.Health;

/// <summary>
/// Readiness of the ingestion pipeline: unhealthy until the consumer is running, degraded while batch writes
/// are failing (data is being retried, not lost).
/// </summary>
internal sealed class ConsumerReadinessHealthCheck(IngestionHealthState state) : IHealthCheck
{
    public Task<HealthCheckResult> CheckHealthAsync(HealthCheckContext context, CancellationToken cancellationToken = default)
    {
        var failures = state.ConsecutiveFailures;
        var data = new Dictionary<string, object>
        {
            ["status"] = state.Status.ToString(),
            ["consecutiveFailures"] = failures,
            ["lastSuccessfulBatch"] = state.LastSuccessfulBatch?.ToString("O") ?? "never",
        };

        var result = state.Status switch
        {
            ConsumerStatus.NotStarted => HealthCheckResult.Unhealthy("Consumer has not started yet.", data: data),
            ConsumerStatus.Stopped => HealthCheckResult.Unhealthy("Consumer loop has stopped.", data: data),
            _ when failures > 0 => HealthCheckResult.Degraded(
                $"The last {failures} batch write(s) failed; retrying.", data: data),
            _ => HealthCheckResult.Healthy("Consuming.", data),
        };

        return Task.FromResult(result);
    }
}
