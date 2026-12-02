using Confluent.Kafka;

namespace Zebecto.LogIngestion.Infrastructure.Kafka;

/// <summary>Creates Kafka consumers. Exists so the consumer loop can be tested with a fake consumer.</summary>
public interface IKafkaConsumerFactory
{
    /// <param name="onPartitionsRevoked">
    /// Invoked (on the consuming thread) when partitions are revoked or lost during a rebalance.
    /// </param>
    IConsumer<Ignore, string> Create(Action<IReadOnlyCollection<TopicPartition>> onPartitionsRevoked);
}
