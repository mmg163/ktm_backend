using Ktm.Directory.Infrastructure;
using Ktm.Shared;
using Microsoft.EntityFrameworkCore;

namespace Ktm.Api.Access;

internal static class OrgDirectoryQueries
{
    internal static Task<DepartmentReadRow[]> ReadDepartmentsAsync(DirectoryDbContext directory, IAccessScope scope,
        bool includeInactive, Guid? parentId, bool includeParentDescendants, Guid? detailId,
        CancellationToken cancellationToken)
    {
        var unrestricted = scope.Kind == ScopeKind.All;
        var prefixes = scope.DepartmentPaths?.Select(path => path + "%").ToArray() ?? [];

        return directory.Database.SqlQuery<DepartmentReadRow>($"""
            WITH visible AS (
                SELECT d.id, d.num, d.parent_id, d.name, d.type, d.depth, d.path,
                       d.manager_employee_id, d.manager_name_raw, d.is_active
                FROM ktm.departments d
                WHERE {unrestricted} OR d.path LIKE ANY({prefixes})
            ),
            active_employees AS (
                SELECT e.department_id, count(*)::integer AS total
                FROM ktm.employees e
                JOIN visible d ON d.id = e.department_id
                WHERE e.status = 'active'
                GROUP BY e.department_id
            )
            SELECT d.id AS "Id", d.num AS "Num", d.parent_id AS "ParentId",
                   d.name AS "Name", d.type AS "Type", d.depth AS "Depth", d.path AS "Path",
                   ARRAY(SELECT a.id FROM ktm.departments a WHERE d.path LIKE a.path || '%' ORDER BY a.depth) AS "PathIds",
                   ARRAY(SELECT a.name FROM ktm.departments a WHERE d.path LIKE a.path || '%' ORDER BY a.depth) AS "PathNames",
                   d.manager_employee_id AS "ManagerEmployeeId", d.manager_name_raw AS "ManagerNameRaw",
                   COALESCE(direct.total, 0) AS "EmployeesCount",
                   COALESCE((
                       SELECT sum(c.total)::integer
                       FROM visible descendant
                       JOIN active_employees c ON c.department_id = descendant.id
                       WHERE descendant.path LIKE d.path || '%'
                   ), 0) AS "EmployeesCountTotal",
                   d.is_active AS "IsActive"
            FROM visible d
            LEFT JOIN active_employees direct ON direct.department_id = d.id
            WHERE ({includeInactive} OR d.is_active)
              AND ({parentId}::uuid IS NULL OR EXISTS (
                  SELECT 1 FROM visible p
                  WHERE p.id = {parentId} AND (d.parent_id = p.id OR
                      ({includeParentDescendants} AND d.id <> p.id AND d.path LIKE p.path || '%'))
              ))
              AND ({detailId}::uuid IS NULL OR d.id = {detailId} OR d.parent_id = {detailId})
            ORDER BY d.path
            """).ToArrayAsync(cancellationToken);
    }

    internal static async Task<JobRolePage> ListJobRolesAsync(DirectoryDbContext directory, string? category,
        string? text, int page, int pageSize, CancellationToken cancellationToken)
    {
        var roles = directory.JobRoles.AsNoTracking();
        if (category is not null)
        {
            roles = roles.Where(role => role.Category == category);
        }
        if (!string.IsNullOrWhiteSpace(text))
        {
            var escaped = text.Trim().Replace("\\", "\\\\", StringComparison.Ordinal)
                .Replace("%", "\\%", StringComparison.Ordinal).Replace("_", "\\_", StringComparison.Ordinal);
            var pattern = "%" + escaped + "%";
            roles = roles.Where(role => EF.Functions.ILike(role.Code, pattern, "\\") ||
                EF.Functions.ILike(role.Name, pattern, "\\"));
        }

        var total = await roles.CountAsync(cancellationToken);
        var items = await roles.OrderBy(role => role.Name).ThenBy(role => role.Id)
            .Skip((page - 1) * pageSize).Take(pageSize)
            .Select(role => new JobRoleResponse(role.Id, role.Code, role.Name, role.Category, role.IsActive))
            .ToArrayAsync(cancellationToken);
        return new JobRolePage(items, total, page, pageSize);
    }

    internal static async Task<WorkScheduleCollection> ListWorkSchedulesAsync(DirectoryDbContext directory,
        CancellationToken cancellationToken)
    {
        var items = await directory.WorkSchedules.AsNoTracking().Where(schedule => schedule.IsActive)
            .OrderBy(schedule => schedule.Name).ThenBy(schedule => schedule.Id)
            .Select(schedule => new WorkScheduleResponse(schedule.Id, schedule.Code, schedule.Name, schedule.Kind,
                schedule.StartTime, schedule.EndTime, schedule.Workdays, schedule.Pattern, schedule.NeedsReview))
            .ToArrayAsync(cancellationToken);
        return new WorkScheduleCollection(items);
    }

    internal static Task<SkudDepartment[]> ReadSkudLinksAsync(DirectoryDbContext directory, Guid id,
        CancellationToken cancellationToken) =>
        directory.DepartmentSkudLinks.AsNoTracking().Where(link => link.DepartmentId == id)
            .OrderBy(link => link.SkudDepartmentId)
            .Select(link => new SkudDepartment(link.SkudDepartmentId, link.SkudName, link.Status))
            .ToArrayAsync(cancellationToken);

    internal sealed record DepartmentReadRow(Guid Id, int Num, Guid? ParentId, string Name, string Type,
        short Depth, string Path, Guid[] PathIds, string[] PathNames, Guid? ManagerEmployeeId, string? ManagerNameRaw,
        int EmployeesCount, int EmployeesCountTotal, bool IsActive)
    {
        internal DepartmentResponse ToResponse() => new(Id, Num, ParentId, Name, Type, Depth, Path, PathNames,
            new DepartmentManager(ManagerEmployeeId, ManagerNameRaw), EmployeesCount, EmployeesCountTotal, IsActive);
    }
}
