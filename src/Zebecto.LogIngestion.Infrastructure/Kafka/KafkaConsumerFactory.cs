using Confluent.Kafka;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Options;

namespace Zebecto.LogIngestion.Infrastructure.Kafka;

/// <summary>Creates Kafka consumers. Exists so the consumer loop can be tested with a fake consumer.</summary>
public interface IKafkaConsumerFactory
{
    /// <param name="onPartitionsRevoked">
    /// Invoked (on the consuming thread) when partitions are revoked or lost during a rebalance.
    /// </param>
    IConsumer<Ignore, string> Create(Action<IReadOnlyCollection<TopicPartition>> onPartitionsRevoked);
}

internal sealed partial class KafkaConsumerFactory(
    IOptions<KafkaOptions> options,
    ILogger<KafkaConsumerFactory> logger) : IKafkaConsumerFactory
{
    // Field required by the [LoggerMessage] source generator (it does not see primary-constructor parameters).
    private readonly ILogger _logger = logger;

    public IConsumer<Ignore, string> Create(Action<IReadOnlyCollection<TopicPartition>> onPartitionsRevoked)
    {
        var o = options.Value;

        // Start from user-supplied raw settings, then enforce the ones the ingestion loop relies on.
        var config = new ConsumerConfig(new Dictionary<string, string>(o.Settings))
        {
            BootstrapServers = o.BootstrapServers,
            GroupId = o.GroupId,
            ClientId = o.ClientId ?? $"{o.GroupId}-{Environment.MachineName}",
            AutoOffsetReset = o.AutoOffsetReset,

            // Offsets are committed explicitly, and only after the batch is safely in the database.
            EnableAutoCommit = false,
            EnableAutoOffsetStore = false,

            // Incremental rebalancing: only moved partitions are revoked, the rest keep flowing.
            PartitionAssignmentStrategy = PartitionAssignmentStrategy.CooperativeSticky,
        };

        return new ConsumerBuilder<Ignore, string>(config)
            .SetValueDeserializer(Deserializers.Utf8)
            .SetErrorHandler((_, error) => LogKafkaError(error.IsFatal, error.Code, error.Reason))
            .SetLogHandler((_, message) => LogKafkaClient(MapLevel(message.Level), message.Facility, message.Message))
            .SetPartitionsAssignedHandler((_, partitions) => LogAssigned(string.Join(", ", partitions)))
            .SetPartitionsRevokedHandler((_, offsets) =>
            {
                LogRevoked(string.Join(", ", offsets.Select(x => x.TopicPartition)));
                onPartitionsRevoked(offsets.Select(x => x.TopicPartition).ToList());
            })
            .SetPartitionsLostHandler((_, offsets) =>
            {
                LogLost(string.Join(", ", offsets.Select(x => x.TopicPartition)));
                onPartitionsRevoked(offsets.Select(x => x.TopicPartition).ToList());
            })
            .Build();
    }

    private static LogLevel MapLevel(SyslogLevel level) => level switch
    {
        SyslogLevel.Emergency or SyslogLevel.Alert or SyslogLevel.Critical => LogLevel.Critical,
        SyslogLevel.Error => LogLevel.Error,
        SyslogLevel.Warning => LogLevel.Warning,
        SyslogLevel.Notice or SyslogLevel.Info => LogLevel.Information,
        _ => LogLevel.Debug,
    };

    [LoggerMessage(Level = LogLevel.Warning, Message = "Kafka error (fatal: {IsFatal}) {Code}: {Reason}")]
    private partial void LogKafkaError(bool isFatal, ErrorCode code, string reason);

    [LoggerMessage(Message = "librdkafka [{Facility}] {Message}")]
    private partial void LogKafkaClient(LogLevel level, string facility, string message);

    [LoggerMessage(Level = LogLevel.Information, Message = "Partitions assigned: {Partitions}")]
    private partial void LogAssigned(string partitions);

    [LoggerMessage(Level = LogLevel.Information, Message = "Partitions revoked: {Partitions}")]
    private partial void LogRevoked(string partitions);

    [LoggerMessage(Level = LogLevel.Warning, Message = "Partitions lost: {Partitions}")]
    private partial void LogLost(string partitions);
}
