# Zebecto — Log Ingestion Service

A .NET 8 worker service that **pulls JSON log messages from Kafka and stores them in SQL Server**.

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

The schema is managed by **EF Core migrations** (`src/Zebecto.LogIngestion.Infrastructure/Persistence/Migrations`).

## Delivery guarantees and failure handling

- **No data loss.** Kafka offsets are committed manually, and only after a batch is committed in SQL Server. A crash at any point leads to redelivery, never to loss.
- **No duplicates.** Each row records its Kafka topic, partition and offset under a unique index. Redelivered messages (after a crash, rebalance or offset reset) are detected and skipped.
- **Invalid messages** (bad JSON, missing fields) are logged with their position and skipped. Retrying can't fix them.
- **Database down.** EF Core first retries transient errors. If the batch still fails, the consumer rewinds to the start of the batch and retries with exponential backoff (1s → 30s by default). Ingestion pauses; nothing is dropped.
- **Rebalances.** The consumer uses cooperative-sticky assignment. Buffered messages from revoked partitions are dropped, and their new owner re-reads them.
- **Shutdown.** The buffered batch is flushed and committed, and the consumer leaves the group cleanly.
- **Fatal Kafka error.** The host stops so the orchestrator (Docker, Kubernetes, a Windows service) restarts it.

**Scaling:** run more instances with the same `GroupId`. Kafka spreads partitions across them, so parallelism is capped by the topic's partition count.

## Project layout

```
src/
  Zebecto.LogIngestion.Core/            Domain + business logic. No Kafka/EF dependencies.
    Domain/LogEvent.cs                  The persisted entity.
    Ingestion/JsonLogMessageParser.cs   JSON envelope → LogEvent (validation).
    Ingestion/LogIngestionProcessor.cs  Parse a batch, skip invalid, store valid.
    Ingestion/ILogEventStore.cs         Storage abstraction.
  Zebecto.LogIngestion.Infrastructure/  Adapters.
    Kafka/KafkaIngestionService.cs      The consume → batch → persist → commit loop (BackgroundService).
    Kafka/KafkaConsumerFactory.cs       Confluent.Kafka consumer configuration.
    Persistence/                        EF Core DbContext, mapping, store, migrations.
  Zebecto.LogIngestion.Worker/          Host: Program.cs, appsettings, Dockerfile.
```

## Running locally

### Everything in Docker

```bash
docker compose up --build
```

This starts Kafka (KRaft, single node), creates the `app-logs` topic with 3 partitions, starts SQL Server 2022 and the worker. The worker applies migrations at startup. Then send some test messages:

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
dotnet run --project src/Zebecto.LogIngestion.Worker
```

The `Development` environment (set by `launchSettings.json`) uses `appsettings.Development.json`, which points at `localhost` and applies migrations at startup.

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
dotnet ef migrations add <Name> -p src/Zebecto.LogIngestion.Infrastructure -o Persistence/Migrations
```

Generate an idempotent SQL script, which is the recommended way to migrate production databases:

```bash
dotnet ef migrations script --idempotent -p src/Zebecto.LogIngestion.Infrastructure -o migrations.sql
```

`ApplyMigrationsOnStartup` is convenient for development and single-instance deployments. With several instances, run the script from your deployment pipeline instead.

## Possible next steps

- Dead-letter topic for invalid messages, instead of log-and-skip.
- Unit tests (parser, processor, batch tracker) and integration tests with Testcontainers.
- Metrics (consumer lag, batch latency, rejected count) via OpenTelemetry, plus a health-check endpoint.
- Table partitioning or a retention job for `LogEvents` as it grows.
