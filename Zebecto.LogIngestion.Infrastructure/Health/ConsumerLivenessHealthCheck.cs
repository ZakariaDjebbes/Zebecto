using Microsoft.Extensions.Diagnostics.HealthChecks;
using Microsoft.Extensions.Options;

namespace Zebecto.LogIngestion.Infrastructure.Health;

/// <summary>
/// Liveness: the consumer loop is running and has made progress recently. Deliberately ignores the database
/// and Kafka connectivity; the loop already waits and retries on those, and a restart would not fix them.
/// </summary>
internal sealed class ConsumerLivenessHealthCheck(
    IngestionHealthState state,
    IOptions<IngestionHealthOptions> options,
    TimeProvider timeProvider) : IHealthCheck
{
    public Task<HealthCheckResult> CheckHealthAsync(HealthCheckContext context, CancellationToken cancellationToken = default)
    {
        var data = new Dictionary<string, object>
        {
            ["status"] = state.Status.ToString(),
            ["lastHeartbeat"] = state.LastHeartbeat?.ToString("O") ?? "never",
        };

        var result = state.Status switch
        {
            ConsumerStatus.NotStarted => HealthCheckResult.Healthy("Consumer is starting.", data),
            ConsumerStatus.Stopped => HealthCheckResult.Unhealthy("Consumer loop has stopped.", data: data),
            _ when IsStale(state.LastHeartbeat) => HealthCheckResult.Unhealthy(
                $"Consumer loop made no progress for more than {options.Value.LivenessTimeout}.", data: data),
            _ => HealthCheckResult.Healthy("Consumer loop is running.", data),
        };

        return Task.FromResult(result);
    }

    private bool IsStale(DateTimeOffset? lastHeartbeat) =>
        lastHeartbeat is null || timeProvider.GetUtcNow() - lastHeartbeat.Value > options.Value.LivenessTimeout;
}
