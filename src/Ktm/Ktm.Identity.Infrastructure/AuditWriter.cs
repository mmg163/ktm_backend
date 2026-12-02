using Microsoft.EntityFrameworkCore;
using Npgsql;
using NpgsqlTypes;

namespace Ktm.Identity.Infrastructure;

public static class AuditWriter
{
    public static AuditEventEntity Create(TimeProvider time, Guid? actorId, string action, string targetType,
        string? targetId, string traceId, string outcome, string? reasonCode = null) => new()
    {
        EventId = Guid.NewGuid(),
        OccurredAt = DateTime.SpecifyKind(time.GetUtcNow().UtcDateTime, DateTimeKind.Unspecified),
        ActorKind = actorId.HasValue ? "user" : null,
        ActorId = actorId?.ToString(),
        Action = action,
        TargetType = targetType,
        TargetId = targetId,
        Outcome = outcome,
        TraceId = traceId,
        ReasonCode = reasonCode
    };

    public static Task<int> AppendAsync(IdentityDbContext db, AuditEventEntity entry, CancellationToken cancellationToken)
    {
        var occurredAt = new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Timestamp, Value = entry.OccurredAt };
        return db.Database.ExecuteSqlInterpolatedAsync($"""
            INSERT INTO ktm.audit_events
                (event_id, occurred_at, actor_kind, actor_id, action, target_type, target_id, outcome, trace_id, reason_code, before, after)
            VALUES
                ({entry.EventId}, {occurredAt}, {entry.ActorKind}, {entry.ActorId}, {entry.Action}, {entry.TargetType},
                 {entry.TargetId}, {entry.Outcome}, {entry.TraceId}, {entry.ReasonCode}, CAST({entry.Before} AS jsonb), CAST({entry.After} AS jsonb))
            ON CONFLICT (event_id) DO NOTHING
            """, cancellationToken);
    }

    public static async Task RecordFailureAsync(IdentityDbContext db, TimeProvider time, Guid? actorId,
        string action, string targetType, string? targetId, string traceId, string reasonCode,
        CancellationToken cancellationToken)
    {
        var entry = Create(time, actorId, action, targetType, targetId, traceId, "rejected", reasonCode);
        await AppendAsync(db, entry, cancellationToken);
    }
}
