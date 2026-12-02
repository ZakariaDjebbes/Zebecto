using Microsoft.EntityFrameworkCore;
using Zebecto.LogIngestion.Core.Domain;

namespace Zebecto.LogIngestion.Infrastructure.Persistence;

public sealed class LogIngestionDbContext(DbContextOptions<LogIngestionDbContext> options) : DbContext(options)
{
    public DbSet<LogEvent> LogEvents => Set<LogEvent>();

    protected override void OnModelCreating(ModelBuilder modelBuilder)
    {
        modelBuilder.ApplyConfigurationsFromAssembly(typeof(LogIngestionDbContext).Assembly);
    }
}
