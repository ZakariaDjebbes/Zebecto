using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.DependencyInjection.Extensions;
using Zebecto.LogIngestion.Core.Ingestion;

namespace Zebecto.LogIngestion.Core;

public static class DependencyInjection
{
    /// <summary>Registers the transport- and storage-agnostic ingestion services.</summary>
    public static IServiceCollection AddLogIngestionCore(this IServiceCollection services)
    {
        services.TryAddSingleton(TimeProvider.System);
        services.AddSingleton<ILogMessageParser, JsonLogMessageParser>();
        services.AddSingleton<LogIngestionProcessor>();
        return services;
    }
}
