using System.Data.Common;
using System.Text.Json;
using Ktm.Directory.Application;
using Ktm.Directory.Infrastructure;
using Ktm.Identity.Infrastructure;
using Ktm.Shared;
using Microsoft.EntityFrameworkCore;
using Microsoft.Extensions.Options;

namespace Ktm.Api.Access;

internal interface IEmployeeCardService
{
    Task<EmployeeCardResponse?> GetAsync(Guid employeeId, IAccessScope scope, string traceId, bool auditView,
        CancellationToken cancellationToken);
}

internal sealed class EmployeeCardService(
    DirectoryDbContext directory,
    IdentityDbContext identity,
    IEmployeePresenceStatusProvider presence,
    ICameraDirectory cameras,
    IOptions<TimeOptions> timeOptions,
    TimeProvider time,
    ILogger<EmployeeCardService> logger) : IEmployeeCardService
{
    public async Task<EmployeeCardResponse?> GetAsync(
        Guid employeeId, IAccessScope scope, string traceId, bool auditView, CancellationToken cancellationToken)
    {
        var mayReadPrivate = scope.Role is "hr" or "admin";
        var row = await (from record in EmployeesInScope(employeeId, scope)
            join profile in directory.EmployeeProfiles on record.Id equals profile.EmployeeId into profiles
            from profile in profiles.DefaultIfEmpty()
            join department in directory.Departments on record.DepartmentId equals department.Id into departments
            from department in departments.DefaultIfEmpty()
            join role in directory.JobRoles on record.JobRoleId equals role.Id into roles
            from role in roles.DefaultIfEmpty()
            select new
            {
                Employee = record,
                Department = department == null ? null : new { department.Id, department.Name, department.Path },
                JobRole = role == null ? null : new EmployeeNamedEntity(role.Id, role.Name),
                HireDate = profile == null ? null : profile.HireDate,
                WorkEmail = profile == null ? null : profile.WorkEmail,
                WorkPhone = profile == null ? null : profile.WorkPhone,
                Workplace = profile == null ? null : profile.Workplace,
                SupervisorId = profile == null ? null : profile.SupervisorEmployeeId,
                Extra = profile == null ? null : profile.Extra,
                Note = profile != null && mayReadPrivate ? profile.Note : null
            }).AsNoTracking().SingleOrDefaultAsync(cancellationToken);
        if (row is null)
            return null;

        var departmentResponse = row.Department is null ? null
            : await GetDepartmentAsync(row.Department.Id, row.Department.Name, row.Department.Path, cancellationToken);
        var date = DateOnly.FromDateTime(time.GetUtcNow()
            .ToOffset(TimeSpan.FromMinutes(timeOptions.Value.UtcOffsetMinutes)).DateTime);
        var schedule = await (from assignment in directory.EmployeeSchedules
            join item in directory.WorkSchedules on assignment.ScheduleId equals item.Id
            where assignment.EmployeeId == employeeId && assignment.ValidFrom <= date &&
                  (assignment.ValidTo == null || date < assignment.ValidTo)
            orderby assignment.ValidFrom descending
            select new EmployeeScheduleResponse(item.Id, item.Name, item.Kind)).FirstOrDefaultAsync(cancellationToken);

        var activeIdentifiers = directory.EmployeeIdentifiers.Where(item => item.EmployeeId == employeeId && item.ValidTo == null);
        IReadOnlyList<EmployeeIdentifierResponse>? identifiers = null;
        EmployeeLinkedUserResponse? linkedUser = null;
        bool hasSkud;
        if (mayReadPrivate)
        {
            var history = await directory.EmployeeIdentifiers.Where(item => item.EmployeeId == employeeId)
                .OrderBy(item => item.Source).ThenByDescending(item => item.ValidFrom).ThenBy(item => item.Id)
                .AsNoTracking().ToListAsync(cancellationToken);
            identifiers = history.Select(item => new EmployeeIdentifierResponse(item.Id, item.Source, item.ExternalId,
                Utc(item.ValidFrom), item.ValidTo is DateTime validTo ? Utc(validTo) : null)).ToArray();
            hasSkud = history.Any(item => item.Source == "skud" && item.ValidTo is null);
            linkedUser = await identity.Users.Where(item => item.EmployeeId == employeeId)
                .Select(item => new EmployeeLinkedUserResponse(item.Id, item.Login, item.Active))
                .SingleOrDefaultAsync(cancellationToken);
        }
        else
        {
            hasSkud = await activeIdentifiers.AnyAsync(item => item.Source == "skud", cancellationToken);
        }

        var employee = row.Employee;
        var archived = employee.Status == "archived";
        var presenceStatus = archived || employee.HrStatus is "business_trip" or "sick" or "vacation" or "maternity"
            ? new EmployeePresenceStatus(null, null)
            : await presence.GetAsync(employeeId, cancellationToken);
        var status = EmployeeProfileFacts.GetStatus(archived, employee.HrStatus, Utc(employee.UpdatedAt), presenceStatus);
        var camera = await cameras.GetAsync(employeeId, cancellationToken);
        var extra = row.Extra is null ? new Dictionary<string, string>()
            : JsonSerializer.Deserialize<Dictionary<string, string>>(row.Extra) ?? new Dictionary<string, string>();

        if (auditView)
            await AuditViewAsync(employeeId, scope, traceId, cancellationToken);

        return new EmployeeCardResponse(employee.Id, employee.FullName, employee.LastName, employee.FirstName ?? "",
            employee.MiddleName, employee.TabNumber, employee.PositionTitle, departmentResponse, row.JobRole, employee.Status,
            employee.IsPilot, employee.HasThinClient ? "thin" : "regular", EmployeeStatusResponse.From(status), schedule,
            new EmployeeCameraResponse(camera.Available, camera.StreamUrl, camera.SourceUnavailable),
            new EmployeeProfileResponse(row.HireDate, row.WorkEmail, row.WorkPhone, row.Workplace, row.SupervisorId, extra, row.Note),
            EmployeeProfileFacts.GetCompleteness(employee.DepartmentId, employee.JobRoleId, schedule?.Id, hasSkud,
                row.HireDate, row.Workplace, employee.TabNumber, employee.PositionTitle),
            Utc(employee.CreatedAt), Utc(employee.UpdatedAt), identifiers, linkedUser);
    }

    private IQueryable<EmployeeEntity> EmployeesInScope(Guid employeeId, IAccessScope scope)
    {
        var employees = directory.Employees.Where(employee => employee.Id == employeeId);
        if (scope.Kind == ScopeKind.All)
            return employees;
        if (scope.Kind == ScopeKind.Self)
            return employees.Where(employee => employee.Id == scope.OnlyEmployeeId);

        var paths = scope.DepartmentPaths?.ToArray() ?? [];
        var departments = directory.Database.SqlQuery<Guid>($"""
            SELECT department.id AS "Value" FROM ktm.departments department
            WHERE EXISTS (
                SELECT 1 FROM unnest({paths}) AS path(value)
                WHERE department.path LIKE path.value || '%')
            """);
        return employees.Where(employee => employee.DepartmentId.HasValue && departments.Contains(employee.DepartmentId.Value));
    }

    internal async Task<EmployeeDepartmentResponse> GetDepartmentAsync(
        Guid id, string name, string path, CancellationToken cancellationToken)
    {
        var ancestors = await directory.Departments.Where(item => path.StartsWith(item.Path))
            .OrderBy(item => item.Depth)
            .Select(item => new EmployeeNamedEntity(item.Id, item.Name)).ToListAsync(cancellationToken);
        return EmployeeDepartmentResponse.From(id, name, ancestors);
    }

    private async Task AuditViewAsync(Guid employeeId, IAccessScope scope, string traceId, CancellationToken cancellationToken)
    {
        var entry = AuditWriter.Create(time, scope.UserId, "profile.view", "employee", employeeId.ToString(), traceId, "succeeded");
        entry.After = JsonSerializer.Serialize(new { role = scope.Role });
        try
        {
            await AuditWriter.AppendAsync(identity, entry, cancellationToken);
        }
        catch (DbException exception)
        {
            logger.LogError(exception, "Employee profile view audit failed for trace {TraceId}", traceId);
            throw new EmployeeOperationException(503, "audit_unavailable");
        }
    }

    internal static DateTime Utc(DateTime timestamp) => DateTime.SpecifyKind(timestamp, DateTimeKind.Utc);
}
