using Microsoft.EntityFrameworkCore;
using Microsoft.EntityFrameworkCore.Metadata.Builders;
using Zebecto.LogIngestion.Core.Domain;

namespace Zebecto.LogIngestion.Infrastructure.Persistence.Configurations;

internal sealed class LogEventConfiguration : IEntityTypeConfiguration<LogEvent>
{
    public void Configure(EntityTypeBuilder<LogEvent> builder)
    {
        builder.ToTable("LogEvents", table =>
            table.HasCheckConstraint("CK_LogEvents_Metadata_IsJson", "ISJSON([Metadata]) = 1"));

        builder.HasKey(e => e.Id);
        builder.Property(e => e.Id).UseIdentityColumn();

        builder.Property(e => e.EventType).HasMaxLength(LogEvent.EventTypeMaxLength).IsRequired();
        builder.Property(e => e.Content).IsRequired();
        builder.Property(e => e.Metadata);
        builder.Property(e => e.OccurredAt).IsRequired();
        builder.Property(e => e.IngestedAt).IsRequired();

        builder.Property(e => e.SourceTopic).HasMaxLength(LogEvent.SourceTopicMaxLength).IsRequired();
        builder.Property(e => e.SourcePartition).IsRequired();
        builder.Property(e => e.SourceOffset).IsRequired();

        // Idempotency guarantee: a given message on the bus can only be stored once.
        builder.HasIndex(e => new { e.SourceTopic, e.SourcePartition, e.SourceOffset })
            .IsUnique()
            .HasDatabaseName("UX_LogEvents_Source");

        // Typical query pattern: "events of type X in a time range".
        builder.HasIndex(e => new { e.EventType, e.OccurredAt })
            .HasDatabaseName("IX_LogEvents_EventType_OccurredAt");
    }
}
