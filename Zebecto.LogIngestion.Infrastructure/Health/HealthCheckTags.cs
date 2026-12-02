namespace Zebecto.LogIngestion.Infrastructure.Health;

/// <summary>Tags used to group health checks into probe endpoints.</summary>
public static class HealthCheckTags
{
    /// <summary>
    /// Liveness: "is the process stuck and in need of a restart?". Must not depend on external systems,
    /// otherwise a database outage would cause pointless restarts.
    /// </summary>
    public const string Live = "live";

    /// <summary>Readiness: "can the service do useful work right now?" (dependencies reachable, consumer running).</summary>
    public const string Ready = "ready";
}
