namespace Zebecto.LogIngestion.Infrastructure.Health;

/// <summary>Lifecycle of the Kafka consumer loop.</summary>
public enum ConsumerStatus
{
    /// <summary>The loop has not subscribed yet (e.g. migrations are still running).</summary>
    NotStarted,

    /// <summary>The loop is subscribed and consuming.</summary>
    Running,

    /// <summary>The loop has exited (shutdown or fatal error).</summary>
    Stopped,
}
