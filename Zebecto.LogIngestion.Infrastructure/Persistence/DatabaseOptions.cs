using System.ComponentModel.DataAnnotations;

namespace Zebecto.LogIngestion.Infrastructure.Persistence;

public sealed class DatabaseOptions
{
    public const string SectionName = "Database";

    /// <summary>SQL Server connection string.</summary>
    [Required]
    public string ConnectionString { get; set; } = string.Empty;

    /// <summary>
    /// Apply pending EF Core migrations when the service starts. Convenient for development and single-instance
    /// deployments; for production prefer running an idempotent migration script from the deployment pipeline.
    /// </summary>
    public bool ApplyMigrationsOnStartup { get; set; }

    /// <summary>Maximum number of retries on transient SQL errors (per batch write).</summary>
    [Range(0, 20)]
    public int MaxRetryCount { get; set; } = 5;

    /// <summary>SQL command timeout, in seconds.</summary>
    [Range(1, 600)]
    public int CommandTimeoutSeconds { get; set; } = 30;
}
