using Zebecto.LogIngestion.Core;
using Zebecto.LogIngestion.Infrastructure;

var builder = Host.CreateApplicationBuilder(args);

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

builder.Build().Run();
