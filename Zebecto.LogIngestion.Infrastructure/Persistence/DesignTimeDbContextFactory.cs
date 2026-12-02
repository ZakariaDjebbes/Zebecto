using Microsoft.EntityFrameworkCore;
using Microsoft.EntityFrameworkCore.Design;

namespace Zebecto.LogIngestion.Infrastructure.Persistence;

/// <summary>
/// Used only by the <c>dotnet ef</c> tooling (migrations add / script / database update).
/// Set <c>LOGINGESTION_DESIGN_CONNECTION</c> to target a real database with <c>database update</c>.
/// </summary>
internal sealed class DesignTimeDbContextFactory : IDesignTimeDbContextFactory<LogIngestionDbContext>
{
    public LogIngestionDbContext CreateDbContext(string[] args)
    {
        var connectionString = Environment.GetEnvironmentVariable("LOGINGESTION_DESIGN_CONNECTION")
            ?? "Server=localhost,1433;Database=LogIngestion;Integrated Security=false;TrustServerCertificate=True";

        var options = new DbContextOptionsBuilder<LogIngestionDbContext>()
            .UseSqlServer(connectionString)
            .Options;

        return new LogIngestionDbContext(options);
    }
}
