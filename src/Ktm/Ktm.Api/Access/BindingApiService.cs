using Ktm.Binding.Infrastructure;
using Ktm.Directory.Application;
using Ktm.Directory.Infrastructure;
using Ktm.Identity.Infrastructure;
using Microsoft.EntityFrameworkCore;
using Npgsql;
using NpgsqlTypes;

namespace Ktm.Api.Access;

internal sealed class BindingApiService(BindingAdminDbContext db, DirectoryDbContext directory,
    IEmployeeIdentifierService identifiers, TimeProvider time)
{
    private const long RulesLock = 0x4B544D42494E4401;

    public async Task<BindingRulePage> ListRulesAsync(string? source, string? deviceId, bool? active,
        int page, int pageSize, CancellationToken ct)
    {
        var query = db.Rules.AsNoTracking().Where(x => (source == null || x.Source == source) &&
            (deviceId == null || x.DeviceId == deviceId) && (active == null || x.IsActive == active));
        var count = await query.LongCountAsync(ct);
        var rows = await query.OrderBy(x => x.Name).ThenBy(x => x.RuleId)
            .Skip((page - 1) * pageSize).Take(pageSize).ToArrayAsync(ct);
        var ids = rows.Select(x => x.RuleId).ToArray();
        var members = await db.RuleEmployees.AsNoTracking().Where(x => ids.Contains(x.RuleId)).ToArrayAsync(ct);
        var employeeIds = members.Select(x => x.EmployeeId).Distinct().ToArray();
        var names = await directory.Employees.AsNoTracking().Where(x => employeeIds.Contains(x.Id))
            .Select(x => new { x.Id, x.FullName }).ToDictionaryAsync(x => x.Id, x => x.FullName, ct);
        var result = rows.Select(x => ToResponse(x, members.Where(m => m.RuleId == x.RuleId)
            .Select(m => new BindingEmployeeResponse(m.EmployeeId, names[m.EmployeeId]))
            .OrderBy(m => m.FullName).ThenBy(m => m.EmployeeId).ToArray())).ToArray();
        return new BindingRulePage(result, count, page, pageSize);
    }

    public async Task<BindingRuleResponse> SaveRuleAsync(Guid? id, string name, string source, string deviceId,
        string? workplaceLabel, DateTimeOffset validFrom, DateTimeOffset? validTo, bool active,
        Guid[] employeeIds, Guid actor, string traceId, CancellationToken ct)
    {
        var from = DatabaseTime(validFrom);
        var to = validTo is null ? (DateTime?)null : DatabaseTime(validTo.Value);
        deviceId = deviceId.Trim();
        var now = DatabaseTime(time.GetUtcNow());
        await using var tx = await db.Database.BeginTransactionAsync(ct);
        await db.Database.ExecuteSqlInterpolatedAsync($"SELECT pg_advisory_xact_lock({RulesLock})", ct);
        var row = id is null ? null : await db.Rules.SingleOrDefaultAsync(x => x.RuleId == id, ct);
        if (id is not null && row is null) throw new EmployeeOperationException(404, "binding-rule-not-found");
        var names = await directory.Employees.AsNoTracking().Where(x => employeeIds.Contains(x.Id) && x.Status == "active")
            .Select(x => new { x.Id, x.FullName }).ToDictionaryAsync(x => x.Id, x => x.FullName, ct);
        if (names.Count != employeeIds.Length) throw new EmployeeOperationException(400, "invalid-employee");
        if (active && await db.Rules.AnyAsync(x => x.RuleId != id && x.IsActive && x.Source == source && x.DeviceId == deviceId &&
                (x.ValidTo == null || from < x.ValidTo) && (to == null || x.ValidFrom < to), ct))
            throw new EmployeeOperationException(409, "binding-rule-overlap");
        if (row is null)
        {
            row = new BindingRuleEntity { RuleId = Guid.NewGuid(), CreatedAt = now, CreatedBy = actor };
            db.Rules.Add(row);
        }
        else
        {
            var previous = await db.RuleEmployees.Where(x => x.RuleId == row.RuleId).ToArrayAsync(ct);
            db.RuleEmployees.RemoveRange(previous);
            await db.SaveChangesAsync(ct);
        }
        row.Name = name.Trim();
        row.Source = source;
        row.DeviceId = deviceId;
        row.WorkplaceLabel = string.IsNullOrWhiteSpace(workplaceLabel) ? null : workplaceLabel.Trim();
        row.ValidFrom = from;
        row.ValidTo = to;
        row.IsActive = active;
        row.UpdatedAt = now;
        await db.SaveChangesAsync(ct);
        db.RuleEmployees.AddRange(employeeIds.Select(employeeId => new BindingRuleEmployeeEntity { RuleId = row.RuleId, EmployeeId = employeeId }));
        await db.SaveChangesAsync(ct);
        await AuditWriter.AppendAsync(db, AuditWriter.Create(time, actor, id is null ? "binding-rule.create" : "binding-rule.update",
            "binding-rule", row.RuleId.ToString(), traceId, "succeeded"), ct);
        await tx.CommitAsync(ct);
        return ToResponse(row, employeeIds.Select(employeeId => new BindingEmployeeResponse(employeeId, names[employeeId]))
            .OrderBy(x => x.FullName).ThenBy(x => x.EmployeeId).ToArray());
    }

    public async Task DeleteRuleAsync(Guid id, Guid actor, string traceId, CancellationToken ct)
    {
        await using var tx = await db.Database.BeginTransactionAsync(ct);
        await db.Database.ExecuteSqlInterpolatedAsync($"SELECT pg_advisory_xact_lock({RulesLock})", ct);
        var row = await db.Rules.SingleOrDefaultAsync(x => x.RuleId == id, ct)
            ?? throw new EmployeeOperationException(404, "binding-rule-not-found");
        if (row.IsActive)
        {
            row.IsActive = false;
            row.ValidTo = DatabaseTime(time.GetUtcNow());
            row.UpdatedAt = row.ValidTo.Value;
            await db.SaveChangesAsync(ct);
            await AuditWriter.AppendAsync(db, AuditWriter.Create(time, actor, "binding-rule.delete", "binding-rule",
                id.ToString(), traceId, "succeeded"), ct);
        }
        await tx.CommitAsync(ct);
    }

    public async Task<ResolveBindingResponse> ResolveAsync(ResolveBindingRequest request, Guid actor, string traceId, CancellationToken ct)
    {
        var employeeId = request.EmployeeId!.Value;
        var from = request.ValidFrom!.Value;
        await using var tx = await directory.Database.BeginTransactionAsync(ct);
        await DirectoryTransactions.AcquireIdentifierWriteLockAsync(directory, ct);
        if (!await directory.Employees.AnyAsync(x => x.Id == employeeId && x.Status == "active", ct))
            throw new EmployeeOperationException(400, "invalid-employee");
        var timestamp = DatabaseTime(from);
        var normalized = DirectoryNormalization.ExternalId(request.ExternalPersonId!);
        var existing = await directory.EmployeeIdentifiers.AnyAsync(x => x.EmployeeId == employeeId &&
            x.Source == request.Source && x.ExternalId == normalized && x.ValidTo == null && x.ValidFrom <= timestamp, ct);
        try { await identifiers.AssignAsync(employeeId, request.Source!, request.ExternalPersonId!, from, ct); }
        catch (IdentifierAlreadyAssignedException) { throw new EmployeeOperationException(409, "identifier-conflict"); }
        // A repeat may reuse an existing identifier after the previous pass completed.
        if (existing)
        {
            var value = new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Timestamp, Value = timestamp };
            await directory.Database.ExecuteSqlInterpolatedAsync($"SELECT ktm.signal_binding_rebind({value})", ct);
        }
        await AuditWriter.AppendAsync(directory, AuditWriter.Create(time, actor, "binding.resolve", "employee",
            employeeId.ToString(), traceId, "succeeded"), ct);
        var state = await directory.Database.SqlQuery<DateTime>($"SELECT rebind_from AS \"Value\" FROM ktm.binding_state WHERE worker = 'binding'")
            .SingleAsync(ct);
        await tx.CommitAsync(ct);
        return new ResolveBindingResponse(Utc(state));
    }

    internal static DateTime DatabaseTime(DateTimeOffset value) => DateTime.SpecifyKind(value.UtcDateTime, DateTimeKind.Unspecified);
    internal static DateTime Utc(DateTime value) => DateTime.SpecifyKind(value, DateTimeKind.Utc);
    private static BindingRuleResponse ToResponse(BindingRuleEntity row, IReadOnlyList<BindingEmployeeResponse> employees) =>
        new(row.RuleId, row.Name, row.Source, row.DeviceId, row.WorkplaceLabel, Utc(row.ValidFrom),
            row.ValidTo is null ? null : Utc(row.ValidTo.Value), row.IsActive, employees, Utc(row.UpdatedAt));
}
