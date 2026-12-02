using System.Data.Common;
using System.Text.Json;
using Ktm.Directory.Application;
using Ktm.Directory.Infrastructure;
using Ktm.Identity.Infrastructure;
using Ktm.Shared;
using Microsoft.EntityFrameworkCore;
using Microsoft.Extensions.Options;
using Npgsql;

namespace Ktm.Api.Access;

internal interface IEmployeeMutationService
{
    Task<EmployeeCardResponse> CreateAsync(CreateEmployeeRequest request, IAccessScope scope, string traceId, CancellationToken cancellationToken);
    Task<EmployeeCardResponse> PatchAsync(Guid id, EmployeePatch patch, IAccessScope scope, string traceId, CancellationToken cancellationToken);
    Task<EmployeeCardResponse> AssignIdentifierAsync(Guid id, EmployeeIdentifierInput input, IAccessScope scope, string traceId, CancellationToken cancellationToken);
    Task<EmployeeCardResponse> CloseIdentifierAsync(Guid id, Guid identifierId, IAccessScope scope, string traceId, CancellationToken cancellationToken);
    Task<EmployeeCardResponse> ArchiveAsync(Guid id, ArchiveEmployeeRequest input, IAccessScope scope, string traceId, CancellationToken cancellationToken);
    Task<EmployeeCardResponse> RestoreAsync(Guid id, IAccessScope scope, string traceId, CancellationToken cancellationToken);
    Task<EmployeeCardResponse> MarkDuplicateAsync(Guid id, Guid primaryId, IAccessScope scope, string traceId, CancellationToken cancellationToken);
}

internal sealed class EmployeeMutationService(
    DirectoryDbContext directory, IEmployeeIdentifierService identifiers, IEmployeeCardService cards,
    IOptions<TimeOptions> timeOptions, TimeProvider time, ILogger<EmployeeMutationService> logger) : IEmployeeMutationService
{
    public async Task<EmployeeCardResponse> CreateAsync(
        CreateEmployeeRequest request, IAccessScope scope, string traceId, CancellationToken cancellationToken)
    {
        var at = time.GetUtcNow();
        var timestamp = DatabaseTime(at);
        var employee = new EmployeeEntity
        {
            Id = Guid.NewGuid(), LastName = request.LastName!.Trim(), FirstName = request.FirstName!.Trim(),
            MiddleName = Clean(request.MiddleName), TabNumber = Clean(request.TabNumber),
            DepartmentId = request.DepartmentId, JobRoleId = request.JobRoleId, PositionTitle = Clean(request.PositionTitle),
            HrStatus = request.HrStatus!, HasThinClient = request.HasThinClient, Source = "manual",
            CreatedBy = scope.UserId, CreatedAt = timestamp, UpdatedAt = timestamp
        };
        SetFullName(employee);

        await using var transaction = await directory.Database.BeginTransactionAsync(cancellationToken);
        if (request.Identifiers is { Count: > 0 })
            await DirectoryTransactions.AcquireIdentifierWriteLockAsync(directory, cancellationToken);
        await LockNameAsync(employee.FullNameNorm, cancellationToken);
        await ValidateReferencesAsync(employee.DepartmentId, employee.JobRoleId, request.ScheduleId,
            request.Profile?.SupervisorEmployeeId, cancellationToken);
        await EnsureTabAvailableAsync(employee.Id, employee.TabNumber, cancellationToken);

        if (!request.ConfirmDuplicate)
        {
            var candidates = await FindCandidatesAsync(employee.FullNameNorm, cancellationToken);
            if (candidates.Count != 0)
                throw new EmployeeOperationException(409, "possible-duplicate",
                    new Dictionary<string, object?> { ["candidates"] = candidates });
        }

        directory.Employees.Add(employee);
        if (request.Profile is { } profile)
        {
            var profileEntity = new EmployeeProfileEntity { EmployeeId = employee.Id, UpdatedAt = timestamp, UpdatedBy = scope.UserId };
            ApplyProfile(profileEntity, profile, _ => true);
            directory.EmployeeProfiles.Add(profileEntity);
        }
        await SetScheduleAsync(employee.Id, request.ScheduleId, LocalDate(at), cancellationToken);
        await SaveAsync(cancellationToken);
        foreach (var identifier in request.Identifiers ?? [])
            await AssignAsync(employee.Id, identifier!, at, cancellationToken);

        await AuditAsync(scope, employee.Id, traceId, "employee.create", null,
            new { employee.DepartmentId, employee.JobRoleId, employee.HasThinClient }, cancellationToken);
        await transaction.CommitAsync(cancellationToken);
        return await GetCardAsync(employee.Id, scope, traceId, cancellationToken);
    }

    public async Task<EmployeeCardResponse> PatchAsync(Guid id, EmployeePatch patch, IAccessScope scope, string traceId,
        CancellationToken cancellationToken)
    {
        if (patch.Fields.Contains("isPilot") && scope.Role != "admin")
            throw new EmployeeOperationException(403, "forbidden");

        var request = patch.Request;
        var at = time.GetUtcNow();
        var date = LocalDate(at);
        await using var transaction = await directory.Database.BeginTransactionAsync(cancellationToken);
        var employee = await LockEmployeeAsync(id, cancellationToken);
        if (request.ExpectedUpdatedAt is { } expected && expected.UtcDateTime != EmployeeCardService.Utc(employee.UpdatedAt))
            throw new EmployeeOperationException(409, "concurrent-update");

        var profile = await directory.EmployeeProfiles.FindAsync([id], cancellationToken);
        var schedule = await CurrentScheduleAsync(id, date, cancellationToken);
        var before = Snapshot(employee, profile, schedule?.ScheduleId);
        var previousNote = profile?.Note;
        var previousName = employee.FullNameNorm;
        if (patch.Fields.Contains("lastName")) employee.LastName = request.LastName!.Trim();
        if (patch.Fields.Contains("firstName")) employee.FirstName = request.FirstName!.Trim();
        if (patch.Fields.Contains("middleName")) employee.MiddleName = Clean(request.MiddleName);
        if (patch.Fields.Contains("lastName") || patch.Fields.Contains("firstName") || patch.Fields.Contains("middleName"))
        {
            SetFullName(employee);
            if (previousName != employee.FullNameNorm)
                await LockNameAsync(employee.FullNameNorm, cancellationToken);
        }
        if (patch.Fields.Contains("tabNumber")) employee.TabNumber = Clean(request.TabNumber);
        if (patch.Fields.Contains("departmentId")) employee.DepartmentId = request.DepartmentId;
        if (patch.Fields.Contains("jobRoleId")) employee.JobRoleId = request.JobRoleId;
        if (patch.Fields.Contains("positionTitle")) employee.PositionTitle = Clean(request.PositionTitle);
        if (request.HasThinClient is bool client) employee.HasThinClient = client;
        if (request.HrStatus is { } status) employee.HrStatus = status;
        if (request.IsPilot is bool pilot) employee.IsPilot = pilot;

        var scheduleId = patch.Fields.Contains("scheduleId") ? request.ScheduleId : schedule?.ScheduleId;
        await ValidateReferencesAsync(employee.DepartmentId, employee.JobRoleId, scheduleId,
            request.Profile?.SupervisorEmployeeId, cancellationToken);
        await EnsureTabAvailableAsync(id, employee.TabNumber, cancellationToken);

        if (patch.Fields.Contains("profile"))
        {
            if (request.Profile is null)
            {
                if (profile is not null)
                    ApplyProfile(profile, new EmployeeProfileInput(), _ => true);
            }
            else
            {
                if (profile is null)
                {
                    profile = new EmployeeProfileEntity { EmployeeId = id };
                    directory.EmployeeProfiles.Add(profile);
                }
                ApplyProfile(profile, request.Profile, patch.ProfileFields.Contains);
            }
            if (profile is not null)
            {
                profile.UpdatedAt = DatabaseTime(at);
                profile.UpdatedBy = scope.UserId;
            }
        }
        if (patch.Fields.Contains("scheduleId"))
            await SetScheduleAsync(id, scheduleId, date, cancellationToken, schedule);

        var after = Snapshot(employee, profile, scheduleId);
        var changes = before.Keys.Where(key => JsonSerializer.Serialize(before[key]) != JsonSerializer.Serialize(after[key])).ToArray();
        if (changes.Length != 0 || !Equals(previousNote, profile?.Note))
        {
            employee.UpdatedAt = DatabaseTime(at);
            await SaveAsync(cancellationToken);
            var prior = changes.ToDictionary(key => key, key => before[key]);
            var current = changes.ToDictionary(key => key, key => after[key]);
            if (!Equals(previousNote, profile?.Note))
                current["noteChanged"] = true;
            await AuditAsync(scope, id, traceId, "employee.update", prior, current, cancellationToken);
        }
        await transaction.CommitAsync(cancellationToken);
        return await GetCardAsync(id, scope, traceId, cancellationToken);
    }

    public async Task<EmployeeCardResponse> AssignIdentifierAsync(Guid id, EmployeeIdentifierInput input, IAccessScope scope,
        string traceId, CancellationToken cancellationToken)
    {
        var at = time.GetUtcNow();
        await using var transaction = await directory.Database.BeginTransactionAsync(cancellationToken);
        await DirectoryTransactions.AcquireIdentifierWriteLockAsync(directory, cancellationToken);
        var employee = await LockEmployeeAsync(id, cancellationToken);
        var externalId = DirectoryNormalization.ExternalId(input.ExternalId!);
        var active = await directory.EmployeeIdentifiers.Where(item => item.EmployeeId == id &&
            item.Source == input.Source && item.ValidTo == null).Select(item => new { item.Id, item.ExternalId })
            .ToArrayAsync(cancellationToken);
        if (active.Length != 1 || active[0].ExternalId != externalId)
        {
            foreach (var current in active.Where(item => item.ExternalId != externalId))
                await identifiers.CloseAsync(id, current.Id, at, cancellationToken);
            var identifierId = await AssignAsync(id, input, at, cancellationToken);
            employee.UpdatedAt = DatabaseTime(at);
            await SaveAsync(cancellationToken);
            await AuditAsync(scope, id, traceId, "identifier.add", null,
                new { identifierId, input.Source }, cancellationToken);
        }
        await transaction.CommitAsync(cancellationToken);
        return await GetCardAsync(id, scope, traceId, cancellationToken);
    }

    public async Task<EmployeeCardResponse> CloseIdentifierAsync(Guid id, Guid identifierId, IAccessScope scope, string traceId,
        CancellationToken cancellationToken)
    {
        var at = time.GetUtcNow();
        await using var transaction = await directory.Database.BeginTransactionAsync(cancellationToken);
        await DirectoryTransactions.AcquireIdentifierWriteLockAsync(directory, cancellationToken);
        var employee = await LockEmployeeAsync(id, cancellationToken);
        if (!await directory.EmployeeIdentifiers.AnyAsync(
            item => item.Id == identifierId && item.EmployeeId == id, cancellationToken))
            throw new EmployeeOperationException(404, "identifier-not-found");

        if (await identifiers.CloseAsync(id, identifierId, at, cancellationToken))
        {
            employee.UpdatedAt = DatabaseTime(at);
            await SaveAsync(cancellationToken);
            await AuditAsync(scope, id, traceId, "identifier.close", null, new { identifierId }, cancellationToken);
        }
        await transaction.CommitAsync(cancellationToken);
        return await GetCardAsync(id, scope, traceId, cancellationToken);
    }

    public async Task<EmployeeCardResponse> ArchiveAsync(
        Guid id, ArchiveEmployeeRequest input, IAccessScope scope, string traceId, CancellationToken cancellationToken)
    {
        await using var transaction = await directory.Database.BeginTransactionAsync(cancellationToken);
        var employee = await LockEmployeeAsync(id, cancellationToken);
        if (employee.Status != "archived")
        {
            var before = new { employee.Status, employee.HrStatus };
            employee.Status = "archived";
            employee.HrStatus = "dismissed";
            employee.ArchivedAt = DatabaseTime(new DateTimeOffset(input.DismissedAt!.Value.ToDateTime(TimeOnly.MinValue),
                TimeSpan.FromMinutes(timeOptions.Value.UtcOffsetMinutes)));
            employee.ArchiveReason = input.Reason!.Trim();
            employee.UpdatedAt = DatabaseTime(time.GetUtcNow());
            await SaveAsync(cancellationToken);
            await AuditAsync(scope, id, traceId, "employee.archive", before,
                new { employee.Status, employee.HrStatus, input.DismissedAt }, cancellationToken);
        }
        await transaction.CommitAsync(cancellationToken);
        var response = await GetCardAsync(id, scope, traceId, cancellationToken);
        return response.LinkedUser?.Active == true ? response with { Warnings = ["linked_user_active"] } : response;
    }

    public async Task<EmployeeCardResponse> RestoreAsync(Guid id, IAccessScope scope, string traceId,
        CancellationToken cancellationToken)
    {
        await using var transaction = await directory.Database.BeginTransactionAsync(cancellationToken);
        var employee = await LockEmployeeAsync(id, cancellationToken);
        if (employee.Status == "archived")
        {
            var before = new { employee.Status, employee.HrStatus };
            employee.Status = "active";
            employee.HrStatus = "working";
            employee.ArchivedAt = null;
            employee.ArchiveReason = null;
            employee.UpdatedAt = DatabaseTime(time.GetUtcNow());
            await SaveAsync(cancellationToken);
            await AuditAsync(scope, id, traceId, "employee.restore", before,
                new { employee.Status, employee.HrStatus }, cancellationToken);
        }
        await transaction.CommitAsync(cancellationToken);
        return await GetCardAsync(id, scope, traceId, cancellationToken);
    }

    public async Task<EmployeeCardResponse> MarkDuplicateAsync(Guid id, Guid primaryId, IAccessScope scope, string traceId,
        CancellationToken cancellationToken)
    {
        if (id == primaryId)
            throw new EmployeeOperationException(409, "invalid-duplicate");
        var at = time.GetUtcNow();
        await using var transaction = await directory.Database.BeginTransactionAsync(cancellationToken);
        await DirectoryTransactions.AcquireIdentifierWriteLockAsync(directory, cancellationToken);
        var ids = new[] { id, primaryId };
        await directory.Database.ExecuteSqlInterpolatedAsync(
            $"SELECT id FROM ktm.employees WHERE id = ANY({ids}) ORDER BY id FOR UPDATE", cancellationToken);
        var employees = await directory.Employees.Where(item => ids.Contains(item.Id)).ToListAsync(cancellationToken);
        var duplicate = employees.SingleOrDefault(item => item.Id == id) ?? throw NotFound();
        var primary = employees.SingleOrDefault(item => item.Id == primaryId) ?? throw NotFound();
        if (duplicate.DuplicateOf == primaryId)
        {
            await transaction.CommitAsync(cancellationToken);
            return await GetCardAsync(id, scope, traceId, cancellationToken);
        }
        if (duplicate.DuplicateOf.HasValue || primary.DuplicateOf.HasValue ||
            await directory.Employees.AnyAsync(item => item.DuplicateOf == id, cancellationToken))
            throw new EmployeeOperationException(409, "invalid-duplicate");

        var active = await directory.EmployeeIdentifiers.Where(item => ids.Contains(item.EmployeeId) && item.ValidTo == null)
            .Select(item => new { item.Id, item.EmployeeId, item.Source, item.ExternalId }).ToArrayAsync(cancellationToken);
        var existingSources = active.Where(item => item.EmployeeId == primaryId).Select(item => item.Source).ToHashSet(StringComparer.Ordinal);
        var moving = active.Where(item => item.EmployeeId == id).ToArray();
        if (moving.Any(item => existingSources.Contains(item.Source)))
            throw IdentifierConflict(primaryId);

        foreach (var item in moving)
        {
            await identifiers.CloseAsync(id, item.Id, at, cancellationToken);
            await AssignAsync(primaryId, new EmployeeIdentifierInput(item.Source, item.ExternalId), at, cancellationToken);
        }
        duplicate.DuplicateOf = primaryId;
        duplicate.UpdatedAt = DatabaseTime(at);
        if (moving.Length != 0)
            primary.UpdatedAt = DatabaseTime(at);
        await SaveAsync(cancellationToken);
        await AuditAsync(scope, id, traceId, "employee.mark_duplicate", null, new { duplicateOf = primaryId }, cancellationToken);
        await transaction.CommitAsync(cancellationToken);
        return await GetCardAsync(id, scope, traceId, cancellationToken);
    }

    private async Task<Guid> AssignAsync(Guid id, EmployeeIdentifierInput input, DateTimeOffset at, CancellationToken cancellationToken)
    {
        try
        {
            return await identifiers.AssignAsync(id, input.Source!, input.ExternalId!, at, cancellationToken);
        }
        catch (IdentifierAlreadyAssignedException exception)
        {
            throw IdentifierConflict(exception.EmployeeId);
        }
    }

    private async Task<EmployeeEntity> LockEmployeeAsync(Guid id, CancellationToken cancellationToken)
    {
        await directory.Database.ExecuteSqlInterpolatedAsync(
            $"SELECT id FROM ktm.employees WHERE id = {id} FOR UPDATE", cancellationToken);
        return await directory.Employees.SingleOrDefaultAsync(item => item.Id == id, cancellationToken) ?? throw NotFound();
    }

    private Task LockNameAsync(string name, CancellationToken cancellationToken) =>
        directory.Database.ExecuteSqlInterpolatedAsync(
            $"SELECT pg_advisory_xact_lock(hashtextextended({name}, 415270))", cancellationToken);

    private async Task EnsureTabAvailableAsync(Guid currentId, string? tabNumber, CancellationToken cancellationToken)
    {
        if (tabNumber is not null && await directory.Employees.AnyAsync(
                item => item.Id != currentId && item.TabNumber == tabNumber, cancellationToken))
            throw new EmployeeOperationException(409, "duplicate-tab-number");
    }

    private async Task SaveAsync(CancellationToken cancellationToken)
    {
        try
        {
            await directory.SaveChangesAsync(cancellationToken);
        }
        catch (DbUpdateException exception) when (exception.InnerException is PostgresException
            { SqlState: PostgresErrorCodes.UniqueViolation, ConstraintName: "ux_employees_tab" })
        {
            throw new EmployeeOperationException(409, "duplicate-tab-number");
        }
    }

    private async Task ValidateReferencesAsync(Guid? departmentId, Guid? jobRoleId, Guid? scheduleId, Guid? supervisorId,
        CancellationToken cancellationToken)
    {
        var errors = new Dictionary<string, string[]>();
        if (departmentId.HasValue && !await directory.Departments.AnyAsync(item => item.Id == departmentId, cancellationToken))
            errors["departmentId"] = ["Подразделение не найдено."];
        if (jobRoleId.HasValue && !await directory.JobRoles.AnyAsync(item => item.Id == jobRoleId, cancellationToken))
            errors["jobRoleId"] = ["Должностная роль не найдена."];
        if (scheduleId.HasValue && !await directory.WorkSchedules.AnyAsync(item => item.Id == scheduleId, cancellationToken))
            errors["scheduleId"] = ["График не найден."];
        if (supervisorId.HasValue && !await directory.Employees.AnyAsync(item => item.Id == supervisorId, cancellationToken))
            errors["profile.supervisorEmployeeId"] = ["Руководитель не найден."];
        if (errors.Count != 0)
            throw new EmployeeOperationException(400, "validation-failed", new Dictionary<string, object?> { ["errors"] = errors });
    }

    private async Task<IReadOnlyList<EmployeeDuplicateCandidate>> FindCandidatesAsync(string fullNameNorm, CancellationToken cancellationToken)
    {
        var matches = await directory.Employees.Where(item =>
                item.FullNameNorm == fullNameNorm && item.Status != "archived" && item.DuplicateOf == null)
            .OrderBy(item => item.Id).Select(item => new { item.Id, item.FullName, item.TabNumber, item.DepartmentId, item.IsPilot })
            .ToListAsync(cancellationToken);
        if (matches.Count == 0)
            return [];

        var departments = await LoadDepartmentResponsesAsync(directory, matches.Select(item => item.DepartmentId), cancellationToken);
        return matches.Select(item => new EmployeeDuplicateCandidate(item.Id, item.FullName, item.TabNumber,
            item.DepartmentId is Guid departmentId ? departments.GetValueOrDefault(departmentId) : null, item.IsPilot)).ToArray();
    }

    internal static async Task<IReadOnlyDictionary<Guid, EmployeeDepartmentResponse>> LoadDepartmentResponsesAsync(
        DirectoryDbContext directory, IEnumerable<Guid?> departmentIds, CancellationToken cancellationToken)
    {
        var ids = departmentIds.OfType<Guid>().Distinct().ToArray();
        if (ids.Length == 0)
            return new Dictionary<Guid, EmployeeDepartmentResponse>();

        var nodes = await directory.Departments.OrderBy(item => item.Depth)
            .Select(item => new { item.Id, item.Name, item.Path }).ToListAsync(cancellationToken);
        return nodes.Where(item => ids.Contains(item.Id)).ToDictionary(item => item.Id,
            item => EmployeeDepartmentResponse.From(item.Id, item.Name, nodes
                .Where(parent => item.Path.StartsWith(parent.Path, StringComparison.Ordinal))
                .Select(parent => new EmployeeNamedEntity(parent.Id, parent.Name)).ToArray()));
    }

    private Task<EmployeeScheduleEntity?> CurrentScheduleAsync(Guid id, DateOnly date, CancellationToken cancellationToken) =>
        directory.EmployeeSchedules.Where(item => item.EmployeeId == id && item.ValidFrom <= date &&
            (item.ValidTo == null || date < item.ValidTo)).OrderByDescending(item => item.ValidFrom).FirstOrDefaultAsync(cancellationToken);

    private async Task SetScheduleAsync(Guid id, Guid? scheduleId, DateOnly date, CancellationToken cancellationToken,
        EmployeeScheduleEntity? current = null)
    {
        if (current?.ScheduleId == scheduleId)
            return;

        if (current is not null && current.ValidFrom == date)
        {
            if (scheduleId is Guid sameDaySchedule)
                current.ScheduleId = sameDaySchedule;
            else
                directory.EmployeeSchedules.Remove(current);
            return;
        }

        if (current is not null)
            current.ValidTo = date;
        if (scheduleId is Guid newSchedule)
        {
            var nextDate = await directory.EmployeeSchedules.Where(item => item.EmployeeId == id && item.ValidFrom > date)
                .Select(item => (DateOnly?)item.ValidFrom).MinAsync(cancellationToken);
            directory.EmployeeSchedules.Add(new EmployeeScheduleEntity
            {
                EmployeeId = id, ScheduleId = newSchedule, ValidFrom = date, ValidTo = nextDate
            });
        }
    }

    private async Task AuditAsync(IAccessScope scope, Guid employeeId, string traceId, string action, object? before,
        object? after, CancellationToken cancellationToken)
    {
        var entry = AuditWriter.Create(time, scope.UserId, action, "employee", employeeId.ToString(), traceId, "succeeded");
        entry.Before = before is not null ? JsonSerializer.Serialize(before, JsonSerializerOptions.Web) : null;
        entry.After = after is not null ? JsonSerializer.Serialize(after, JsonSerializerOptions.Web) : null;
        try
        {
            await AuditWriter.AppendAsync(directory, entry, cancellationToken);
        }
        catch (DbException exception)
        {
            logger.LogError(exception, "Employee operation audit failed for trace {TraceId}", traceId);
            throw new EmployeeOperationException(503, "audit_unavailable");
        }
    }

    private async Task<EmployeeCardResponse> GetCardAsync(Guid id, IAccessScope scope, string traceId, CancellationToken cancellationToken) =>
        await cards.GetAsync(id, scope, traceId, auditView: false, cancellationToken) ?? throw NotFound();

    private static void SetFullName(EmployeeEntity employee)
    {
        employee.FullName = string.Join(' ', new[] { employee.LastName, employee.FirstName, employee.MiddleName }
            .Where(item => !string.IsNullOrWhiteSpace(item)));
        employee.FullNameNorm = DirectoryNormalization.FullName(employee.FullName);
    }

    private static void ApplyProfile(EmployeeProfileEntity model, EmployeeProfileInput value, Func<string, bool> includes)
    {
        if (includes("hireDate")) model.HireDate = value.HireDate;
        if (includes("workEmail")) model.WorkEmail = Clean(value.WorkEmail);
        if (includes("workPhone")) model.WorkPhone = Clean(value.WorkPhone);
        if (includes("workplace")) model.Workplace = Clean(value.Workplace);
        if (includes("supervisorEmployeeId")) model.SupervisorEmployeeId = value.SupervisorEmployeeId;
        if (includes("note")) model.Note = Clean(value.Note);
        if (includes("extra"))
        {
            var extra = value.Extra is null ? [] : JsonSerializer.Deserialize<Dictionary<string, string>>(model.Extra) ?? [];
            if (value.Extra is not null)
            {
                foreach (var pair in value.Extra)
                    extra[pair.Key] = pair.Value!;
            }
            model.Extra = JsonSerializer.Serialize(extra);
        }
    }

    private static Dictionary<string, object?> Snapshot(EmployeeEntity employee, EmployeeProfileEntity? profile, Guid? scheduleId) => new()
    {
        ["lastName"] = employee.LastName, ["firstName"] = employee.FirstName, ["middleName"] = employee.MiddleName,
        ["tabNumber"] = employee.TabNumber, ["positionTitle"] = employee.PositionTitle, ["departmentId"] = employee.DepartmentId,
        ["jobRoleId"] = employee.JobRoleId, ["scheduleId"] = scheduleId, ["isPilot"] = employee.IsPilot,
        ["hasThinClient"] = employee.HasThinClient, ["hrStatus"] = employee.HrStatus,
        ["profile.hireDate"] = profile?.HireDate, ["profile.workEmail"] = profile?.WorkEmail,
        ["profile.workPhone"] = profile?.WorkPhone, ["profile.workplace"] = profile?.Workplace,
        ["profile.supervisorEmployeeId"] = profile?.SupervisorEmployeeId, ["profile.extra"] = profile?.Extra ?? "{}"
    };

    private DateOnly LocalDate(DateTimeOffset now) =>
        DateOnly.FromDateTime(now.ToOffset(TimeSpan.FromMinutes(timeOptions.Value.UtcOffsetMinutes)).DateTime);

    private static DateTime DatabaseTime(DateTimeOffset now) => DateTime.SpecifyKind(now.UtcDateTime, DateTimeKind.Unspecified);
    private static string? Clean(string? value) => string.IsNullOrWhiteSpace(value) ? null : value.Trim();
    private static EmployeeOperationException NotFound() => new(404, "employee-not-found");
    private static EmployeeOperationException IdentifierConflict(Guid employeeId) =>
        new(409, "identifier-taken", new Dictionary<string, object?> { ["employeeId"] = employeeId });
}
