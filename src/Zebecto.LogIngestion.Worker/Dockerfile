# Build context: repository root.  docker build -f src/Zebecto.LogIngestion.Worker/Dockerfile .

FROM mcr.microsoft.com/dotnet/sdk:8.0 AS build
WORKDIR /source

# Restore first, as its own layer, so package downloads are cached across code changes.
COPY Directory.Build.props Zebecto.sln ./
COPY src/Zebecto.LogIngestion.Core/*.csproj src/Zebecto.LogIngestion.Core/
COPY src/Zebecto.LogIngestion.Infrastructure/*.csproj src/Zebecto.LogIngestion.Infrastructure/
COPY src/Zebecto.LogIngestion.Worker/*.csproj src/Zebecto.LogIngestion.Worker/
RUN dotnet restore src/Zebecto.LogIngestion.Worker/Zebecto.LogIngestion.Worker.csproj

COPY src/ src/
RUN dotnet publish src/Zebecto.LogIngestion.Worker/Zebecto.LogIngestion.Worker.csproj \
    -c Release -o /app --no-restore /p:UseAppHost=false

# The worker has no HTTP endpoint, so the plain .NET runtime (not ASP.NET) is enough.
# Debian-based image: glibc is required by librdkafka's native binaries shipped with Confluent.Kafka.
FROM mcr.microsoft.com/dotnet/runtime:8.0 AS final
WORKDIR /app
COPY --from=build /app .
USER $APP_UID
ENTRYPOINT ["dotnet", "Zebecto.LogIngestion.Worker.dll"]
