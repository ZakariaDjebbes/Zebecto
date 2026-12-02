using System.ComponentModel.DataAnnotations;
using Confluent.Kafka;

namespace Zebecto.LogIngestion.Infrastructure.Kafka;

/// <summary>Connection settings for the Kafka consumer.</summary>
public sealed class KafkaOptions
{
    public const string SectionName = "Kafka";

    /// <summary>Comma-separated list of brokers, e.g. <c>broker1:9092,broker2:9092</c>.</summary>
    [Required]
    public string BootstrapServers { get; set; } = string.Empty;

    /// <summary>
    /// Consumer group id. All instances of this service share it, so Kafka spreads partitions across them.
    /// </summary>
    [Required]
    public string GroupId { get; set; } = string.Empty;

    /// <summary>Topics to consume.</summary>
    [Required, MinLength(1)]
    public string[] Topics { get; set; } = [];

    /// <summary>Where to start when the group has no committed offset yet.</summary>
    public AutoOffsetReset AutoOffsetReset { get; set; } = AutoOffsetReset.Earliest;

    /// <summary>Optional client id, shown in broker logs and metrics.</summary>
    public string? ClientId { get; set; }

    /// <summary>
    /// Additional raw librdkafka settings, passed through as-is. Use this for security, e.g.
    /// <c>security.protocol</c>, <c>sasl.mechanism</c>, <c>sasl.username</c>, <c>sasl.password</c>,
    /// <c>ssl.ca.location</c>. See https://github.com/confluentinc/librdkafka/blob/master/CONFIGURATION.md
    /// </summary>
    public Dictionary<string, string> Settings { get; set; } = [];
}
