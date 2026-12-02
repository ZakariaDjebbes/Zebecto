using Microsoft.AspNetCore.Diagnostics.HealthChecks;
using Zebecto.LogIngestion.Infrastructure.Health;

namespace Zebecto.LogIngestion.Worker.Health;

internal static class HealthEndpointRouteBuilderExtensions
{
    /// <summary>
    /// Maps the probe endpoints. Status codes: 200 for Healthy and Degraded, 503 for Unhealthy.
    /// <list type="bullet">
    ///   <item><c>/health/live</c>: liveness, i.e. restart the process if this fails.</item>
    ///   <item><c>/health/ready</c>: readiness, i.e. the database is reachable and the consumer is running.</item>
    /// </list>
    /// </summary>
    public static IEndpointRouteBuilder MapIngestionHealthChecks(this IEndpointRouteBuilder endpoints)
    {
        endpoints.MapHealthChecks("/health/live", CreateOptions(HealthCheckTags.Live));
        endpoints.MapHealthChecks("/health/ready", CreateOptions(HealthCheckTags.Ready));
        return endpoints;
    }

    private static HealthCheckOptions CreateOptions(string tag) => new()
    {
        Predicate = registration => registration.Tags.Contains(tag),
        ResponseWriter = HealthResponseWriter.WriteAsync,
    };
}
