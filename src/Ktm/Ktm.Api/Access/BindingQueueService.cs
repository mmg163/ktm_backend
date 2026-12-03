using Ktm.Binding.Infrastructure;
using Ktm.Directory.Infrastructure;
using Microsoft.EntityFrameworkCore;
using Npgsql;
using NpgsqlTypes;
using System.Data;
using Microsoft.EntityFrameworkCore.Storage;

namespace Ktm.Api.Access;

internal sealed class BindingQueueService(BindingAdminDbContext db, DirectoryDbContext directory, TimeProvider time)
{
    private const string GroupSql = """
        WITH event_rows AS (
          SELECT e.event_id, e.occurred_at, e.source, b.status, b.reason, b.candidate_employee_ids,
            CASE WHEN nullif(e.external_person_id, '') IS NULL OR
                      (e.source = 'cv' AND e.external_person_id = 'camera:' || e.device_id)
                 THEN NULL ELSE e.external_person_id END AS person_id,
            CASE WHEN nullif(e.external_person_id, '') IS NULL OR
                      (e.source = 'cv' AND e.external_person_id = 'camera:' || e.device_id)
                 THEN e.device_id ELSE NULL END AS device_id
          FROM ktm.event_bindings_current b
          JOIN ktm.events e ON e.event_id = b.event_id AND e.occurred_at = b.occurred_at
          WHERE b.status IN ('unmatched','ambiguous') AND e.occurred_at >= @from AND e.occurred_at < @to
            AND (@source IS NULL OR e.source = @source) AND (@status IS NULL OR b.status = @status)
        ), groups AS (
          SELECT r.source, r.person_id, r.device_id, r.status, r.reason,
                 count(DISTINCT (r.event_id, r.occurred_at)) AS events_count,
                 min(r.occurred_at) AS first_at, max(r.occurred_at) AS last_at,
                 array_remove(array_agg(DISTINCT c.employee_id), NULL) AS candidates
          FROM event_rows r LEFT JOIN LATERAL unnest(r.candidate_employee_ids) AS c(employee_id) ON true
          GROUP BY r.source, r.person_id, r.device_id, r.status, r.reason
        ), keyed_groups AS (
          SELECT *, source || '|' || CASE WHEN person_id IS NULL THEN 'device' ELSE 'person' END || '|' ||
              encode(convert_to(coalesce(person_id, device_id, ''), 'UTF8'), 'hex') || '|' || reason AS group_key
          FROM groups
        )
        """;

    public async Task<UnmatchedBindingPage> ListAsync(string? source, string? status, DateTimeOffset from,
        DateTimeOffset to, int page, int pageSize, CancellationToken ct)
    {
        await using var transaction = await db.Database.BeginTransactionAsync(IsolationLevel.RepeatableRead, ct);
        var connection = (NpgsqlConnection)db.Database.GetDbConnection();
        var dbTransaction = (NpgsqlTransaction)transaction.GetDbTransaction();
        var rows = new List<(string Key, string Source, string? Person, string? Device, string Status, string Reason,
            long Count, DateTime First, DateTime Last, Guid[] Candidates)>();
        await using var command = new NpgsqlCommand(GroupSql + """
            SELECT group_key, source, person_id, device_id, status, reason, events_count, first_at, last_at, candidates
            FROM keyed_groups ORDER BY last_at DESC, group_key COLLATE "C", status
            LIMIT @limit OFFSET @offset
            """, connection, dbTransaction);
        AddFilters(command, source, status, from, to);
        command.Parameters.AddWithValue("limit", pageSize);
        command.Parameters.AddWithValue("offset", (page - 1) * pageSize);
        await using (var reader = await command.ExecuteReaderAsync(ct))
        {
            while (await reader.ReadAsync(ct))
                rows.Add((reader.GetString(0), reader.GetString(1), reader.IsDBNull(2) ? null : reader.GetString(2),
                    reader.IsDBNull(3) ? null : reader.GetString(3), reader.GetString(4), reader.GetString(5),
                    reader.GetInt64(6), reader.GetDateTime(7), reader.GetDateTime(8), reader.GetFieldValue<Guid[]>(9)));
        }
        await using var count = new NpgsqlCommand(GroupSql + "SELECT count(*) FROM groups", connection, dbTransaction);
        AddFilters(count, source, status, from, to);
        var total = (long)(await count.ExecuteScalarAsync(ct))!;
        await using var summaryCommand = new NpgsqlCommand("""
            SELECT count(*) FILTER (WHERE status='bound'), count(*) FILTER (WHERE status='ambiguous'),
                   count(*) FILTER (WHERE status='unmatched')
            FROM ktm.event_bindings_current WHERE occurred_at >= @since AND occurred_at < @now
            """, connection, dbTransaction);
        var now = time.GetUtcNow();
        summaryCommand.Parameters.AddWithValue("since", NpgsqlDbType.Timestamp, BindingApiService.DatabaseTime(now.AddHours(-24)));
        summaryCommand.Parameters.AddWithValue("now", NpgsqlDbType.Timestamp, BindingApiService.DatabaseTime(now));
        BindingSummary summary;
        await using (var reader = await summaryCommand.ExecuteReaderAsync(ct))
        {
            await reader.ReadAsync(ct);
            summary = new BindingSummary(reader.GetInt64(0), reader.GetInt64(1), reader.GetInt64(2));
        }
        await transaction.CommitAsync(ct);
        var ids = rows.SelectMany(x => x.Candidates).Distinct().ToArray();
        var names = await directory.Employees.AsNoTracking().Where(x => ids.Contains(x.Id))
            .Select(x => new { x.Id, x.FullName }).ToDictionaryAsync(x => x.Id, x => x.FullName, ct);
        var items = rows.Select(x => new UnmatchedBindingGroup(
            x.Key,
            x.Source, x.Person, x.Device, x.Status, x.Reason, x.Count,
            BindingApiService.Utc(x.First), BindingApiService.Utc(x.Last),
            x.Candidates.Where(names.ContainsKey).Select(id => new BindingEmployeeResponse(id, names[id]))
                .OrderBy(x => x.FullName).ThenBy(x => x.EmployeeId).ToArray())).ToArray();
        return new UnmatchedBindingPage(items, total, page, pageSize, summary);
    }

    private static void AddFilters(NpgsqlCommand command, string? source, string? status, DateTimeOffset from, DateTimeOffset to)
    {
        command.Parameters.AddWithValue("source", NpgsqlDbType.Text, (object?)source ?? DBNull.Value);
        command.Parameters.AddWithValue("status", NpgsqlDbType.Text, (object?)status ?? DBNull.Value);
        command.Parameters.AddWithValue("from", NpgsqlDbType.Timestamp, BindingApiService.DatabaseTime(from));
        command.Parameters.AddWithValue("to", NpgsqlDbType.Timestamp, BindingApiService.DatabaseTime(to));
    }
}
