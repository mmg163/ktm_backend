using Microsoft.EntityFrameworkCore;

namespace Ktm.Identity.Infrastructure;

public sealed class AuditEventEntity
{
    public Guid EventId { get; set; }
    public DateTime OccurredAt { get; set; }
    public string? ActorKind { get; set; }
    public string? ActorId { get; set; }
    public string Action { get; set; } = "";
    public string TargetType { get; set; } = "";
    public string? TargetId { get; set; }
    public string Outcome { get; set; } = "";
    public string TraceId { get; set; } = "";
    public string? ReasonCode { get; set; }
    public string? Before { get; set; }
    public string? After { get; set; }
}

public static class AuditModel
{
    public static void Configure(ModelBuilder modelBuilder)
    {
        modelBuilder.Entity<AuditEventEntity>(entity =>
        {
            entity.ToTable("audit_events");
            entity.HasKey(item => item.EventId);
            entity.Property(item => item.EventId).HasColumnName("event_id");
            entity.Property(item => item.OccurredAt).HasColumnName("occurred_at").HasColumnType("timestamp without time zone");
            entity.Property(item => item.ActorKind).HasColumnName("actor_kind");
            entity.Property(item => item.ActorId).HasColumnName("actor_id");
            entity.Property(item => item.Action).HasColumnName("action");
            entity.Property(item => item.TargetType).HasColumnName("target_type");
            entity.Property(item => item.TargetId).HasColumnName("target_id");
            entity.Property(item => item.Outcome).HasColumnName("outcome");
            entity.Property(item => item.TraceId).HasColumnName("trace_id");
            entity.Property(item => item.ReasonCode).HasColumnName("reason_code");
            entity.Property(item => item.Before).HasColumnName("before").HasColumnType("jsonb");
            entity.Property(item => item.After).HasColumnName("after").HasColumnType("jsonb");
            entity.HasIndex(item => new { item.OccurredAt, item.EventId }).IsDescending();
            entity.HasIndex(item => new { item.TraceId, item.OccurredAt, item.EventId }).IsDescending(false, true, true);
        });
    }
}
