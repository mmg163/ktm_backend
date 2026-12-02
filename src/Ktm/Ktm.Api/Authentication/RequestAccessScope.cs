using Ktm.Directory.Infrastructure;
using Ktm.Identity.Application;
using Ktm.Identity.Infrastructure;
using Ktm.Shared;
using Microsoft.EntityFrameworkCore;
using Npgsql;

namespace Ktm.Api.Authentication;

internal sealed class RequestAccessScope(
    IHttpContextAccessor contextAccessor,
    DirectoryDbContext directory,
    IConfiguration configuration,
    IWebHostEnvironment environment) : IAccessScopeAccessor
{
    private readonly object _scopeLock = new();
    private Task<IAccessScope?>? _scope;

    public Task<IAccessScope?> GetAsync(CancellationToken cancellationToken)
    {
        lock (_scopeLock)
        {
            return _scope ??= ResolveAsync(cancellationToken);
        }
    }

    private async Task<IAccessScope?> ResolveAsync(CancellationToken cancellationToken)
    {
        var http = contextAccessor.HttpContext;
        var session = http is null ? null : BearerAuthentication.GetSession(http);
        if (session?.Role is not { } role ||
            !IdentityBearerValidation.TryReadSession(http?.User, out var userId, out _))
        {
            return null;
        }

        var kind = role switch
        {
            IdentityRoles.Employee => ScopeKind.Self,
            IdentityRoles.Manager => ScopeKind.Departments,
            _ => ScopeKind.All
        };
        if (environment.IsDevelopment() && configuration.GetValue<bool>("Identity:Scope:Stub"))
        {
            kind = ScopeKind.All;
        }

        var departments = kind == ScopeKind.Departments && session.EmployeeId is { } employeeId
            ? await LoadDepartmentsAsync(employeeId, cancellationToken)
            : [];
        return new AccessScope(userId, role, session.EmployeeId, kind, departments);
    }

    private async Task<DepartmentAccessRow[]> LoadDepartmentsAsync(Guid employeeId, CancellationToken cancellationToken)
    {
        try
        {
            return await directory.Database.SqlQuery<DepartmentAccessRow>($"""
                SELECT root.id AS "RootId", root.path AS "RootPath", department.id AS "DepartmentId"
                FROM ktm.departments root
                JOIN ktm.departments department ON department.path LIKE root.path || '%'
                WHERE root.manager_employee_id = {employeeId}
                """).ToArrayAsync(cancellationToken);
        }
        catch (PostgresException exception) when (exception.SqlState == PostgresErrorCodes.UndefinedColumn)
        {
            // Before the BE-02 Directory migration, managed roots cannot be resolved.
            return [];
        }
    }

    internal sealed record DepartmentAccessRow(Guid RootId, string RootPath, Guid DepartmentId);

    internal sealed class AccessScope(Guid userId, string role, Guid? employeeId, ScopeKind kind,
        IReadOnlyCollection<DepartmentAccessRow> departments) : IAccessScope
    {
        private readonly HashSet<Guid> _departmentIds = departments.Select(row => row.DepartmentId).ToHashSet();

        public Guid UserId { get; } = userId;
        public string Role { get; } = role;
        public Guid? EmployeeId { get; } = employeeId;
        public ScopeKind Kind { get; } = kind;
        public Guid? OnlyEmployeeId => Kind == ScopeKind.Self ? EmployeeId : null;
        public IReadOnlyList<Guid> DepartmentIds { get; } = departments.Select(row => row.RootId).Distinct().Order().ToArray();
        public IReadOnlyList<string>? DepartmentPaths { get; } = kind == ScopeKind.All
            ? null
            : departments.Select(row => row.RootPath).Distinct(StringComparer.Ordinal).Order(StringComparer.Ordinal).ToArray();

        public bool CanSeeEmployee(Guid employeeId, Guid? departmentId) => Kind switch
        {
            ScopeKind.Self => OnlyEmployeeId == employeeId,
            ScopeKind.Departments => departmentId is { } id && CanSeeDepartment(id),
            ScopeKind.All => true,
            _ => false
        };

        public bool CanSeeDepartment(Guid departmentId) =>
            Kind == ScopeKind.All || Kind == ScopeKind.Departments && _departmentIds.Contains(departmentId);
    }
}
