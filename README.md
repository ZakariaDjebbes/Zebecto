# Zebecto — Log Ingestion Service

A .NET 8 service that **pulls JSON log messages from Kafka and stores them in SQL Server**. It runs on a minimal ASP.NET Core host, which only serves health-check endpoints.

```
Kafka topic(s) ──► KafkaIngestionService ──► LogIngestionProcessor ──► EfLogEventStore ──► SQL Server
                   (consume, batch,           (parse + validate         (idempotent batch
                    commit offsets)            JSON → LogEvent)          insert, EF Core)
```

## Message format

Each Kafka message value is a JSON document:

```json
{
  "eventType": "user.login",
  "content":   "User 42 logged in",
  "timestamp": "2026-12-02T10:15:00Z",
  "metadata":  { "userId": 42, "host": "web-01" }
}
```

| Field       | Required | Notes |
|-------------|----------|-------|
| `eventType` | yes      | Non-empty string, max 256 characters. |
| `content`   | yes      | A string is stored as-is. Any other JSON value (object, array…) is stored as raw JSON text. |
| `timestamp` | no       | ISO-8601. Falls back to the Kafka message timestamp. |
| `metadata`  | no       | Must be a JSON **object**. Stored as-is in a JSON column (`nvarchar(max)` with an `ISJSON` check). |

Property names are case-insensitive. Unknown properties are ignored. Messages that don't match the format are **logged and skipped**.

## Database

Table `dbo.LogEvents`:

| Column | Type | |
|---|---|---|
| `Id` | `bigint identity` | PK |
| `EventType` | `nvarchar(256)` | indexed together with `OccurredAt` |
| `Content` | `nvarchar(max)` | |
| `Metadata` | `nvarchar(max)` | `ISJSON` check; query with `JSON_VALUE(Metadata, '$.host')` |
| `OccurredAt` | `datetimeoffset` | |
| `IngestedAt` | `datetimeoffset` | |
| `SourceTopic`, `SourcePartition`, `SourceOffset` | | **unique**: the idempotency key |

The schema is managed by **EF Core migrations** (`Zebecto.LogIngestion.Infrastructure/Persistence/Migrations`).

## Delivery guarantees and failure handling

- **No data loss.** Kafka offsets are committed manually, and only after a batch is committed in SQL Server. A crash at any point leads to redelivery, never to loss.
- **No duplicates.** Each row records its Kafka topic, partition and offset under a unique index. Redelivered messages (after a crash, rebalance or offset reset) are detected and skipped.
- **Invalid messages** (bad JSON, missing fields) are logged with their position and skipped. Retrying can't fix them.
- **Database down.** EF Core first retries transient errors. If the batch still fails, the consumer rewinds to the start of the batch and retries with exponential backoff (1s → 30s by default). Ingestion pauses; nothing is dropped.
- **Rebalances.** The consumer uses cooperative-sticky assignment. Buffered messages from revoked partitions are dropped, and their new owner re-reads them.
- **Shutdown.** The buffered batch is flushed and committed, and the consumer leaves the group cleanly.
- **Fatal Kafka error.** The host stops so the orchestrator (Docker, Kubernetes, a Windows service) restarts it.

## Health checks

| Endpoint | Purpose | Checks | Fails (503) when |
|---|---|---|---|
| `GET /health/live` | **Liveness**: restart the process if this fails | `consumer-liveness` | The consumer loop has stopped, or made no progress for `HealthChecks:LivenessTimeout` (5 min). |
| `GET /health/ready` | **Readiness**: can it work right now? | `consumer`, `database` | The consumer isn't running yet or has stopped, or SQL Server is unreachable. |

Responses are JSON with each check's status, description and data (last heartbeat, consecutive failures, last successful batch). **Degraded** (batch writes failing and being retried) returns 200.

Liveness deliberately ignores SQL Server and Kafka. The service already waits and retries through their outages, and restarting it wouldn't help.

The port is `8080` in the container (`ASPNETCORE_HTTP_PORTS`) and `http://localhost:5080` with `dotnet run`. Example Kubernetes probes:

```yaml
livenessProbe:  { httpGet: { path: /health/live,  port: 8080 }, periodSeconds: 15, timeoutSeconds: 5, failureThreshold: 3 }
readinessProbe: { httpGet: { path: /health/ready, port: 8080 }, periodSeconds: 10, timeoutSeconds: 5 }
startupProbe:   { httpGet: { path: /health/live,  port: 8080 }, periodSeconds: 5,  failureThreshold: 60 }
```

The endpoints are unauthenticated. Don't expose port 8080 publicly.

**Scaling:** run more instances with the same `GroupId`. Kafka spreads partitions across them, so parallelism is capped by the topic's partition count.

## Project layout

One file per type. Projects sit next to the solution file.

```
Zebecto.sln
Zebecto.LogIngestion.Core/            Domain + business logic. No Kafka, EF or ASP.NET dependencies.
  Domain/                             LogEvent (persisted entity), SourcePosition.
  Ingestion/                          JsonLogMessageParser (JSON → LogEvent + validation), LogIngestionProcessor,
                                      ILogEventStore (storage abstraction), ParseResult, BatchResult, …
Zebecto.LogIngestion.Infrastructure/  Adapters.
  Kafka/                              KafkaIngestionService (consume → batch → persist → commit loop),
                                      KafkaConsumerFactory, PendingBatch, options.
  Persistence/                        EF Core DbContext, mapping, store, migrations, startup migrator.
  Health/                             Liveness/readiness checks and the shared consumer health state.
Zebecto.LogIngestion.Worker/          ASP.NET Core host: Program.cs, health endpoints, appsettings, Dockerfile.
```

## Running locally

### Everything in Docker

```bash
docker compose up --build
```

This starts Kafka (KRaft, single node), creates the `app-logs` topic with 3 partitions, starts SQL Server 2022 and the worker. The worker applies migrations at startup and exposes its health endpoints on http://localhost:8080; the compose healthcheck calls `/health/live`. Then send some test messages:

```bash
./scripts/produce-sample-logs.sh
```

And check the stored rows:

```bash
docker compose exec sqlserver /opt/mssql-tools18/bin/sqlcmd -S localhost -U sa -P Zebecto_Dev_Passw0rd -C -d LogIngestion -Q "SELECT * FROM LogEvents"
```

### Worker from your IDE, infrastructure in Docker

```bash
docker compose up -d kafka kafka-init sqlserver
```

```bash
dotnet run --project Zebecto.LogIngestion.Worker
```

The `Development` environment (set by `launchSettings.json`) uses `appsettings.Development.json`, which points at `localhost` and applies migrations at startup. Health endpoints are on http://localhost:5080.

## Configuration

Settings come from `appsettings.json`, and can be overridden with environment variables (`Section__Key`, e.g. `Kafka__BootstrapServers`). They are validated at startup.

| Setting | Default | Description |
|---|---|---|
| `Kafka:BootstrapServers` | `localhost:9092` | Broker list. |
| `Kafka:GroupId` | `zebecto-log-ingestion` | Consumer group, shared by all instances. |
| `Kafka:Topics` | `["app-logs"]` | Topics to consume. |
| `Kafka:AutoOffsetReset` | `Earliest` | Where a new group starts. |
| `Kafka:Settings` | `{}` | Raw [librdkafka settings](https://github.com/confluentinc/librdkafka/blob/master/CONFIGURATION.md), e.g. for SASL/SSL. |
| `Ingestion:BatchSize` | `500` | Flush once this many messages are buffered… |
| `Ingestion:MaxBatchWait` | `00:00:02` | …or after this long, whichever comes first. |
| `Ingestion:RetryInitialDelay` / `RetryMaxDelay` | `1s` / `30s` | Backoff for failed batch writes. |
| `Ingestion:ShutdownFlushTimeout` | `00:00:10` | Time allowed to flush on shutdown. |
| `Database:ConnectionString` | | SQL Server connection string (**required**). |
| `Database:ApplyMigrationsOnStartup` | `false` | Run EF migrations at startup. |
| `Database:MaxRetryCount` | `5` | EF Core retries on transient SQL errors. |
| `Database:CommandTimeoutSeconds` | `30` | SQL command timeout. |
| `HealthChecks:LivenessTimeout` | `00:05:00` | Liveness fails after this long without consumer-loop progress (minimum 3 minutes). |

Example for a secured cluster (Confluent Cloud style):

```json
"Kafka": {
  "BootstrapServers": "pkc-xxxx.confluent.cloud:9092",
  "Settings": {
    "security.protocol": "SASL_SSL",
    "sasl.mechanism": "PLAIN",
    "sasl.username": "<api-key>",
    "sasl.password": "<api-secret>"
  }
}
```

Keep secrets in environment variables or a secret store, not in `appsettings.json`.

## Database migrations

The EF Core CLI is pinned as a local tool:

```bash
dotnet tool restore
```

Add a migration after changing the model:

```bash
dotnet ef migrations add <Name> -p Zebecto.LogIngestion.Infrastructure -o Persistence/Migrations
```

Generate an idempotent SQL script, which is the recommended way to migrate production databases:

```bash
dotnet ef migrations script --idempotent -p Zebecto.LogIngestion.Infrastructure -o migrations.sql
```

`ApplyMigrationsOnStartup` is convenient for development and single-instance deployments. With several instances, run the script from your deployment pipeline instead.

## Possible next steps

- Dead-letter topic for invalid messages, instead of log-and-skip.
- Isolate a batch that SQL Server rejects for a non-transient reason (see Known limitations).
- Unit tests (parser, processor, batch tracker) and integration tests with Testcontainers.
- Metrics (consumer lag, batch latency, rejected count) and traces via OpenTelemetry.
- Table partitioning or a retention job for `LogEvents` as it grows.

## Known limitations

- **A batch the database permanently rejects blocks ingestion.** Every batch-write failure is treated as retryable. The parser enforces every column constraint (lengths, required fields, metadata is a JSON object), so this shouldn't happen. If it does, the consumer retries that batch forever, and readiness reports `Degraded` with a growing failure count. A fix would split the failing batch to isolate the bad message, then dead-letter it.
- **An invalid `timestamp` rejects the whole message**, instead of falling back to the broker timestamp.
- **With `ApplyMigrationsOnStartup`, several instances starting at once** can race to migrate. Use the idempotent script for multi-instance deployments.
