using Microsoft.EntityFrameworkCore;
using Microsoft.Extensions.Configuration;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Options;
using Zebecto.LogIngestion.Core.Ingestion;
using Zebecto.LogIngestion.Infrastructure.Kafka;
using Zebecto.LogIngestion.Infrastructure.Persistence;

namespace Zebecto.LogIngestion.Infrastructure;

public static class DependencyInjection
{
    /// <summary>
    /// Registers SQL Server persistence, the Kafka consumer, and the hosted services
    /// (migrations first, then the consumer loop).
    /// </summary>
    public static IServiceCollection AddLogIngestionInfrastructure(this IServiceCollection services, IConfiguration configuration)
    {
        services.AddOptions<KafkaOptions>()
            .Bind(configuration.GetSection(KafkaOptions.SectionName))
            .ValidateDataAnnotations()
            .ValidateOnStart();

        services.AddOptions<IngestionOptions>()
            .Bind(configuration.GetSection(IngestionOptions.SectionName))
            .ValidateDataAnnotations()
            .ValidateOnStart();

        services.AddOptions<DatabaseOptions>()
            .Bind(configuration.GetSection(DatabaseOptions.SectionName))
            .ValidateDataAnnotations()
            .ValidateOnStart();

        services.AddDbContextFactory<LogIngestionDbContext>((sp, builder) =>
        {
            var db = sp.GetRequiredService<IOptions<DatabaseOptions>>().Value;
            builder.UseSqlServer(db.ConnectionString, sql =>
            {
                sql.EnableRetryOnFailure(db.MaxRetryCount);
                sql.CommandTimeout(db.CommandTimeoutSeconds);
            });
        });

        services.AddSingleton<ILogEventStore, EfLogEventStore>();
        services.AddSingleton<IKafkaConsumerFactory, KafkaConsumerFactory>();

        // Hosted services start in registration order: the schema must exist before consuming begins.
        services.AddHostedService<DatabaseMigrationService>();
        services.AddHostedService<KafkaIngestionService>();

        return services;
    }
}
