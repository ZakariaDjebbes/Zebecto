using Zebecto.LogIngestion.Core;
using Zebecto.LogIngestion.Infrastructure;
using Zebecto.LogIngestion.Worker.Health;

// A minimal ASP.NET Core host: the ingestion runs as hosted services; HTTP is only used for health probes.
var builder = WebApplication.CreateBuilder(args);

builder.Services
    .AddLogIngestionCore()
    .AddLogIngestionInfrastructure(builder.Configuration);

// Stop the process if the consumer loop crashes (e.g. fatal Kafka error), so the orchestrator restarts it,
// and give the consumer time to flush its last batch and leave the group on shutdown.
builder.Services.Configure<HostOptions>(options =>
{
    options.BackgroundServiceExceptionBehavior = BackgroundServiceExceptionBehavior.StopHost;
    options.ShutdownTimeout = TimeSpan.FromSeconds(30);
});

var app = builder.Build();

app.MapIngestionHealthChecks();

await app.RunAsync().ConfigureAwait(false);
