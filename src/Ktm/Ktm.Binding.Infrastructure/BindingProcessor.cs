using Ktm.Binding.Application;
using Npgsql;
using NpgsqlTypes;

namespace Ktm.Binding.Infrastructure;

/// <summary>Processes pages on a connection that owns the worker's session lock.</summary>
public sealed class BindingProcessor(
    IPersonResolver resolver,
    IBindingSnapshotProvider snapshots,
    TimeProvider time,
    BindingMetrics metrics
)
{
    private readonly Dictionary<(string Source, string Key, string Reason), long> _pendingSummary =
        new();
    private long? _loadedGeneration;

    public IReadOnlyList<(string Source, string Reason, long Count)> DrainSummaries()
    {
        var result = _pendingSummary
            .Select(item => (item.Key.Source, item.Key.Reason, item.Value))
            .ToArray();
        _pendingSummary.Clear();
        return result;
    }

    public static async Task<bool> TryAcquireAsync(
        NpgsqlConnection connection,
        CancellationToken cancellationToken
    )
    {
        await using var command = new NpgsqlCommand(
            "SELECT pg_try_advisory_lock(7305)",
            connection
        );
        return (bool)(await command.ExecuteScalarAsync(cancellationToken))!;
    }

    public async Task<int> ProcessPrimaryAsync(
        NpgsqlConnection connection,
        int batchSize,
        TimeSpan safetyLag,
        CancellationToken cancellationToken
    )
    {
        await using var transaction = await connection.BeginTransactionAsync(cancellationToken);
        var cursor = await ReadCursorAsync(connection, transaction, cancellationToken);
        await using var query = new NpgsqlCommand(
            """
            SELECT event_id, occurred_at, received_at, source, device_id, external_person_id
            FROM ktm.events
            WHERE (@received IS NULL OR (received_at, event_id) > (@received, @event_id))
              AND received_at <= @cutoff
            ORDER BY received_at, event_id
            LIMIT @limit
            """,
            connection,
            transaction
        );
        AddTimestamp(query, "received", cursor.ReceivedAt);
        query.Parameters.AddWithValue(
            "event_id",
            NpgsqlDbType.Uuid,
            (object?)cursor.EventId ?? DBNull.Value
        );
        AddTimestamp(query, "cutoff", time.GetUtcNow() - safetyLag);
        query.Parameters.AddWithValue("limit", batchSize);
        var events = await ReadEventsAsync(query, cancellationToken);
        if (events.Count == 0)
        {
            await transaction.CommitAsync(cancellationToken);
            await UpdateLagAsync(connection, cursor.ReceivedAt, cursor.EventId, cancellationToken);
            return 0;
        }

        var snapshot = await snapshots.GetSnapshotAsync(false, cancellationToken);
        var resolutions = Resolve(events, snapshot);
        var counts = await InsertAsync(
            connection,
            transaction,
            events,
            resolutions,
            null,
            cancellationToken
        );
        var last = events[^1];
        await using var update = new NpgsqlCommand(
            """
            UPDATE ktm.binding_state SET received_at=@received, event_id=@event_id, updated_at=@updated
            WHERE worker='binding'
            """,
            connection,
            transaction
        );
        AddTimestamp(update, "received", last.ReceivedAt);
        update.Parameters.AddWithValue("event_id", last.EventId);
        AddTimestamp(update, "updated", time.GetUtcNow());
        await update.ExecuteNonQueryAsync(cancellationToken);
        await transaction.CommitAsync(cancellationToken);
        Record(counts);
        Accumulate(events, resolutions);
        await UpdateLagAsync(connection, last.ReceivedAt, last.EventId, cancellationToken);
        return events.Count;
    }

    public async Task<int> ProcessGapAsync(
        NpgsqlConnection connection,
        int batchSize,
        TimeSpan gapWindow,
        TimeSpan safetyLag,
        CancellationToken cancellationToken
    )
    {
        await using var transaction = await connection.BeginTransactionAsync(cancellationToken);
        await using var query = new NpgsqlCommand(
            """
            SELECT e.event_id, e.occurred_at, e.received_at, e.source, e.device_id, e.external_person_id
            FROM ktm.events e
            WHERE e.received_at >= @start AND e.received_at <= @end
              AND NOT EXISTS (SELECT 1 FROM ktm.event_bindings b
                              WHERE b.event_id=e.event_id AND b.occurred_at=e.occurred_at)
            ORDER BY e.received_at, e.event_id
            LIMIT @limit
            """,
            connection,
            transaction
        );
        var now = time.GetUtcNow();
        AddTimestamp(query, "start", now - gapWindow);
        AddTimestamp(query, "end", now - safetyLag);
        query.Parameters.AddWithValue("limit", batchSize);
        var events = await ReadEventsAsync(query, cancellationToken);
        metrics.SetGapSize(events.Count);
        if (events.Count == 0)
        {
            await transaction.CommitAsync(cancellationToken);
            return 0;
        }

        var snapshot = await snapshots.GetSnapshotAsync(false, cancellationToken);
        var resolutions = Resolve(events, snapshot);
        var counts = await InsertAsync(
            connection,
            transaction,
            events,
            resolutions,
            null,
            cancellationToken
        );
        await transaction.CommitAsync(cancellationToken);
        Record(counts);
        Accumulate(events, resolutions);
        return events.Count;
    }

    public async Task<int> ProcessRebindAsync(
        NpgsqlConnection connection,
        int batchSize,
        CancellationToken cancellationToken
    )
    {
        await using var transaction = await connection.BeginTransactionAsync(cancellationToken);
        await using var stateCommand = new NpgsqlCommand(
            """
            SELECT rebind_from, rebind_generation, rebind_processing_generation,
                   rebind_cursor_occurred_at, rebind_cursor_event_id
            FROM ktm.binding_state WHERE worker='binding' FOR UPDATE
            """,
            connection,
            transaction
        );
        DateTimeOffset? from;
        long generation;
        long? processing;
        DateTimeOffset? cursorAt;
        Guid? cursorId;
        await using (var state = await stateCommand.ExecuteReaderAsync(cancellationToken))
        {
            if (!await state.ReadAsync(cancellationToken))
                throw new InvalidOperationException("Binding state is missing.");
            from = state.IsDBNull(0) ? null : AsUtc(state.GetDateTime(0));
            generation = state.GetInt64(1);
            processing = state.IsDBNull(2) ? null : state.GetInt64(2);
            cursorAt = state.IsDBNull(3) ? null : AsUtc(state.GetDateTime(3));
            cursorId = state.IsDBNull(4) ? null : state.GetGuid(4);
        }

        if (from is null)
        {
            _loadedGeneration = null;
            await transaction.CommitAsync(cancellationToken);
            return 0;
        }

        var changed = processing != generation || _loadedGeneration != generation;
        if (processing != generation)
        {
            cursorAt = null;
            cursorId = null;
        }

        var snapshot = await snapshots.GetSnapshotAsync(changed, cancellationToken);
        _loadedGeneration = generation;
        await using var query = new NpgsqlCommand(
            """
            SELECT e.event_id, e.occurred_at, e.received_at, e.source, e.device_id, e.external_person_id,
                   b.version, b.status, b.employee_id, b.candidate_employee_ids, b.rule_kind, b.rule_id, b.reason
            FROM ktm.event_bindings_current b
            JOIN ktm.events e ON e.event_id=b.event_id AND e.occurred_at=b.occurred_at
            WHERE b.status IN ('unmatched','ambiguous') AND b.occurred_at >= @from
              AND (@cursor_at IS NULL OR (b.occurred_at,b.event_id) > (@cursor_at,@cursor_id))
            ORDER BY b.occurred_at,b.event_id LIMIT @limit
            """,
            connection,
            transaction
        );
        AddTimestamp(query, "from", from);
        AddTimestamp(query, "cursor_at", cursorAt);
        query.Parameters.AddWithValue(
            "cursor_id",
            NpgsqlDbType.Uuid,
            (object?)cursorId ?? DBNull.Value
        );
        query.Parameters.AddWithValue("limit", batchSize);
        var events = new List<BindingEvent>();
        var previous = new List<(int Version, BindingResolution Resolution)>();
        await using (var reader = await query.ExecuteReaderAsync(cancellationToken))
        {
            while (await reader.ReadAsync(cancellationToken))
            {
                events.Add(ReadEvent(reader));
                previous.Add(
                    (
                        reader.GetInt32(6),
                        new BindingResolution(
                            reader.GetString(7),
                            reader.IsDBNull(8) ? null : reader.GetGuid(8),
                            reader.IsDBNull(9) ? [] : reader.GetFieldValue<Guid[]>(9),
                            reader.GetString(10),
                            reader.IsDBNull(11) ? null : reader.GetGuid(11),
                            reader.GetString(12)
                        )
                    )
                );
            }
        }

        if (events.Count == 0)
        {
            await using var clear = new NpgsqlCommand(
                """
                UPDATE ktm.binding_state SET rebind_from=NULL, rebind_processing_generation=NULL,
                    rebind_cursor_occurred_at=NULL, rebind_cursor_event_id=NULL, updated_at=@updated
                WHERE worker='binding' AND rebind_generation=@generation
                """,
                connection,
                transaction
            );
            AddTimestamp(clear, "updated", time.GetUtcNow());
            clear.Parameters.AddWithValue("generation", generation);
            await clear.ExecuteNonQueryAsync(cancellationToken);
            await transaction.CommitAsync(cancellationToken);
            _loadedGeneration = null;
            return 0;
        }

        var resolutions = Resolve(events, snapshot);
        var changedEvents = new List<BindingEvent>();
        var changedResolutions = new List<BindingResolution>();
        var versions = new List<int>();
        for (var i = 0; i < events.Count; i++)
        {
            if (Equivalent(previous[i].Resolution, resolutions[i]))
                continue;
            changedEvents.Add(events[i]);
            changedResolutions.Add(resolutions[i]);
            versions.Add(previous[i].Version + 1);
        }

        var counts = await InsertAsync(
            connection,
            transaction,
            changedEvents,
            changedResolutions,
            versions,
            cancellationToken
        );
        var last = events[^1];
        await using var advance = new NpgsqlCommand(
            """
            UPDATE ktm.binding_state SET rebind_processing_generation=@generation,
                rebind_cursor_occurred_at=@occurred, rebind_cursor_event_id=@event_id, updated_at=@updated
            WHERE worker='binding' AND rebind_generation=@generation
            """,
            connection,
            transaction
        );
        advance.Parameters.AddWithValue("generation", generation);
        AddTimestamp(advance, "occurred", last.OccurredAt);
        advance.Parameters.AddWithValue("event_id", last.EventId);
        AddTimestamp(advance, "updated", time.GetUtcNow());
        await advance.ExecuteNonQueryAsync(cancellationToken);
        await transaction.CommitAsync(cancellationToken);
        Record(counts);
        Accumulate(changedEvents, changedResolutions);
        return events.Count;
    }

    private List<BindingResolution> Resolve(
        IReadOnlyList<BindingEvent> events,
        BindingSnapshot snapshot
    )
    {
        var results = new List<BindingResolution>(events.Count);
        foreach (var item in events)
            try
            {
                results.Add(resolver.Resolve(item, snapshot));
            }
            catch (Exception ex) when (ex is not OperationCanceledException)
            {
                results.Add(new BindingResolution("unmatched", null, [], "none", null, "internal"));
            }

        return results;
    }

    private static bool Equivalent(BindingResolution a, BindingResolution b)
    {
        return a.Status == b.Status
            && a.EmployeeId == b.EmployeeId
            && a.RuleKind == b.RuleKind
            && a.RuleId == b.RuleId
            && a.Reason == b.Reason
            && a.CandidateEmployeeIds.Order().SequenceEqual(b.CandidateEmployeeIds.Order());
    }

    private async Task<Dictionary<string, int>> InsertAsync(
        NpgsqlConnection connection,
        NpgsqlTransaction transaction,
        IReadOnlyList<BindingEvent> events,
        IReadOnlyList<BindingResolution> results,
        IReadOnlyList<int>? versions,
        CancellationToken cancellationToken
    )
    {
        var counts = new Dictionary<string, int>();
        if (events.Count == 0)
            return counts;
        await using var batch = new NpgsqlBatch(connection, transaction);
        var timestamp = time.GetUtcNow();
        for (var i = 0; i < events.Count; i++)
        {
            var item = events[i];
            var result = results[i];
            var command = new NpgsqlBatchCommand(
                """
                INSERT INTO ktm.event_bindings(event_id, occurred_at, version, status, employee_id,
                    candidate_employee_ids, rule_kind, rule_id, reason, bound_at, binder_version)
                VALUES (@event_id,@occurred,@version,@status,@employee,@candidates,@kind,@rule,@reason,@bound,1)
                ON CONFLICT (event_id,occurred_at,version) DO NOTHING
                """
            );
            command.Parameters.AddWithValue("event_id", item.EventId);
            command.Parameters.AddWithValue(
                "occurred",
                NpgsqlDbType.Timestamp,
                ToTimestamp(item.OccurredAt)
            );
            command.Parameters.AddWithValue("version", versions?[i] ?? 1);
            command.Parameters.AddWithValue("status", result.Status);
            command.Parameters.AddWithValue(
                "employee",
                NpgsqlDbType.Uuid,
                (object?)result.EmployeeId ?? DBNull.Value
            );
            command.Parameters.AddWithValue(
                "candidates",
                NpgsqlDbType.Array | NpgsqlDbType.Uuid,
                result.CandidateEmployeeIds.Count == 0
                    ? DBNull.Value
                    : result.CandidateEmployeeIds.ToArray()
            );
            command.Parameters.AddWithValue("kind", result.RuleKind);
            command.Parameters.AddWithValue(
                "rule",
                NpgsqlDbType.Uuid,
                (object?)result.RuleId ?? DBNull.Value
            );
            command.Parameters.AddWithValue("reason", result.Reason);
            command.Parameters.AddWithValue(
                "bound",
                NpgsqlDbType.Timestamp,
                ToTimestamp(timestamp)
            );
            batch.BatchCommands.Add(command);
        }

        await batch.ExecuteNonQueryAsync(cancellationToken);
        for (var i = 0; i < events.Count; i++)
        {
            if (batch.BatchCommands[i].RecordsAffected == 0)
                continue;
            counts[results[i].Status] = counts.GetValueOrDefault(results[i].Status) + 1;
        }

        return counts;
    }

    private void Accumulate(
        IReadOnlyList<BindingEvent> events,
        IReadOnlyList<BindingResolution> resolutions
    )
    {
        for (var i = 0; i < events.Count; i++)
        {
            var result = resolutions[i];
            if (result.Status == "bound")
                continue;
            var item = events[i];
            var identifier = item.ExternalPersonId;
            if (item.Source == "cv" && identifier == $"camera:{item.DeviceId}")
                identifier = null;
            var key = (item.Source, identifier ?? item.DeviceId ?? "", result.Reason);
            _pendingSummary[key] = _pendingSummary.GetValueOrDefault(key) + 1;
        }
    }

    private void Record(Dictionary<string, int> counts)
    {
        foreach (var (status, count) in counts)
            metrics.Record(status, count);
    }

    private async Task UpdateLagAsync(
        NpgsqlConnection connection,
        DateTimeOffset? receivedAt,
        Guid? eventId,
        CancellationToken token
    )
    {
        await using var command = new NpgsqlCommand(
            """
            SELECT received_at FROM ktm.events
            WHERE (@received IS NULL OR (received_at, event_id) > (@received, @event_id))
            ORDER BY received_at, event_id LIMIT 1
            """,
            connection
        );
        AddTimestamp(command, "received", receivedAt);
        command.Parameters.AddWithValue(
            "event_id",
            NpgsqlDbType.Uuid,
            (object?)eventId ?? DBNull.Value
        );
        var result = await command.ExecuteScalarAsync(token);
        metrics.SetLag(result is DateTime value ? time.GetUtcNow() - AsUtc(value) : TimeSpan.Zero);
    }

    private static async Task<(DateTimeOffset? ReceivedAt, Guid? EventId)> ReadCursorAsync(
        NpgsqlConnection connection,
        NpgsqlTransaction transaction,
        CancellationToken token
    )
    {
        await using var command = new NpgsqlCommand(
            "SELECT received_at,event_id FROM ktm.binding_state WHERE worker='binding' FOR UPDATE",
            connection,
            transaction
        );
        await using var reader = await command.ExecuteReaderAsync(token);
        if (!await reader.ReadAsync(token))
            throw new InvalidOperationException("Binding state is missing.");
        return (
            reader.IsDBNull(0) ? null : AsUtc(reader.GetDateTime(0)),
            reader.IsDBNull(1) ? null : reader.GetGuid(1)
        );
    }

    private static async Task<List<BindingEvent>> ReadEventsAsync(
        NpgsqlCommand query,
        CancellationToken token
    )
    {
        var events = new List<BindingEvent>();
        await using var reader = await query.ExecuteReaderAsync(token);
        while (await reader.ReadAsync(token))
            events.Add(ReadEvent(reader));
        return events;
    }

    private static BindingEvent ReadEvent(NpgsqlDataReader reader)
    {
        return new BindingEvent(
            reader.GetGuid(0),
            AsUtc(reader.GetDateTime(1)),
            AsUtc(reader.GetDateTime(2)),
            reader.GetString(3),
            reader.IsDBNull(4) ? null : reader.GetString(4),
            reader.IsDBNull(5) ? null : reader.GetString(5)
        );
    }

    private static DateTimeOffset AsUtc(DateTime value)
    {
        return new DateTimeOffset(DateTime.SpecifyKind(value, DateTimeKind.Utc));
    }

    private static DateTime ToTimestamp(DateTimeOffset value)
    {
        return DateTime.SpecifyKind(value.UtcDateTime, DateTimeKind.Unspecified);
    }

    private static void AddTimestamp(NpgsqlCommand command, string name, DateTimeOffset? value)
    {
        command.Parameters.AddWithValue(
            name,
            NpgsqlDbType.Timestamp,
            value is { } timestamp ? ToTimestamp(timestamp) : DBNull.Value
        );
    }
}
