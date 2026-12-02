# Build context: repository root.  docker build -f Zebecto.LogIngestion.Worker/Dockerfile .

FROM mcr.microsoft.com/dotnet/sdk:8.0 AS build
WORKDIR /source

# Restore first, as its own layer, so package downloads are cached across code changes.
COPY Directory.Build.props Zebecto.sln ./
COPY Zebecto.LogIngestion.Core/*.csproj Zebecto.LogIngestion.Core/
COPY Zebecto.LogIngestion.Infrastructure/*.csproj Zebecto.LogIngestion.Infrastructure/
COPY Zebecto.LogIngestion.Worker/*.csproj Zebecto.LogIngestion.Worker/
RUN dotnet restore Zebecto.LogIngestion.Worker/Zebecto.LogIngestion.Worker.csproj

COPY Zebecto.LogIngestion.Core/ Zebecto.LogIngestion.Core/
COPY Zebecto.LogIngestion.Infrastructure/ Zebecto.LogIngestion.Infrastructure/
COPY Zebecto.LogIngestion.Worker/ Zebecto.LogIngestion.Worker/
RUN dotnet publish Zebecto.LogIngestion.Worker/Zebecto.LogIngestion.Worker.csproj \
    -c Release -o /app --no-restore /p:UseAppHost=false

# ASP.NET runtime (for the health endpoints). Debian-based: librdkafka's native binaries need glibc.
FROM mcr.microsoft.com/dotnet/aspnet:8.0 AS final
WORKDIR /app
COPY --from=build /app .
# The image listens on ASPNETCORE_HTTP_PORTS=8080 by default.
EXPOSE 8080
USER $APP_UID
ENTRYPOINT ["dotnet", "Zebecto.LogIngestion.Worker.dll"]
