using Confluent.Kafka;
using Zebecto.LogIngestion.Core.Ingestion;

namespace Zebecto.LogIngestion.Infrastructure.Kafka;

/// <summary>
/// Messages consumed but not yet persisted and committed. Not thread-safe: it is only touched from the
/// consuming thread (librdkafka also invokes rebalance callbacks on that thread, from inside Consume()).
/// </summary>
internal sealed class PendingBatch(TimeProvider timeProvider)
{
    private readonly List<IncomingMessage> _messages = [];
    private long _startedAt;

    public IReadOnlyList<IncomingMessage> Messages => _messages;

    public int Count => _messages.Count;

    public TimeSpan Age => _messages.Count == 0 ? TimeSpan.Zero : timeProvider.GetElapsedTime(_startedAt);

    public void Add(IncomingMessage message)
    {
        if (_messages.Count == 0)
        {
            _startedAt = timeProvider.GetTimestamp();
        }

        _messages.Add(message);
    }

    /// <summary>
    /// Drops buffered messages from partitions this consumer no longer owns. They were never committed, so the
    /// new owner re-reads them; storage is idempotent, so nothing is lost or duplicated.
    /// </summary>
    public void RemovePartitions(IReadOnlyCollection<TopicPartition> partitions)
    {
        if (partitions.Count == 0 || _messages.Count == 0)
        {
            return;
        }

        var revoked = partitions.Select(p => (p.Topic, p.Partition.Value)).ToHashSet();
        _messages.RemoveAll(m => revoked.Contains((m.Source.Topic, m.Source.Partition)));
    }

    /// <summary>Offsets to commit after a successful write: the next offset to read, per partition.</summary>
    public IReadOnlyList<TopicPartitionOffset> GetCommitOffsets() =>
        _messages
            .GroupBy(m => (m.Source.Topic, m.Source.Partition))
            .Select(g => new TopicPartitionOffset(g.Key.Topic, g.Key.Partition, g.Max(m => m.Source.Offset) + 1))
            .ToList();

    /// <summary>Positions to rewind to after a failed write: the first buffered offset, per partition.</summary>
    public IReadOnlyList<TopicPartitionOffset> GetRewindOffsets() =>
        _messages
            .GroupBy(m => (m.Source.Topic, m.Source.Partition))
            .Select(g => new TopicPartitionOffset(g.Key.Topic, g.Key.Partition, g.Min(m => m.Source.Offset)))
            .ToList();

    public void Clear() => _messages.Clear();
}
