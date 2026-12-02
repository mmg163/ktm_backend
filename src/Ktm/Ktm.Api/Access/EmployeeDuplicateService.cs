using Ktm.Directory.Infrastructure;
using Microsoft.EntityFrameworkCore;

namespace Ktm.Api.Access;

internal interface IEmployeeDuplicateService
{
    Task<EmployeeDuplicateGroupsResponse> ListAsync(CancellationToken cancellationToken);
}

internal sealed class EmployeeDuplicateService(DirectoryDbContext directory) : IEmployeeDuplicateService
{
    public async Task<EmployeeDuplicateGroupsResponse> ListAsync(CancellationToken cancellationToken)
    {
        var rows = await directory.Database.SqlQuery<DuplicateRow>($"""
            SELECT employee.id AS "Id", employee.full_name AS "FullName", employee.full_name_norm AS "NameKey",
                   employee.tab_number AS "TabNumber", employee.department_id AS "DepartmentId",
                   employee.source AS "Source", employee.status AS "Status",
                   COALESCE(skud.has_identifier, false) AS "HasSkudIdentifier", skud.last_event AS "LastEvent"
              FROM ktm.employees employee
              JOIN (
                  SELECT full_name_norm FROM ktm.employees
                   WHERE duplicate_of IS NULL
                   GROUP BY full_name_norm HAVING count(*) > 1
              ) names ON names.full_name_norm = employee.full_name_norm
              LEFT JOIN LATERAL (
                  SELECT count(*) <> 0 AS has_identifier, max(latest.occurred_at) AS last_event
                    FROM ktm.employee_identifiers identifier
                    LEFT JOIN LATERAL (
                        SELECT event.occurred_at FROM ktm.events event
                         WHERE event.source = 'skud' AND
                               event.external_person_id = identifier.external_id AND
                               event.occurred_at >= identifier.valid_from
                         ORDER BY event.occurred_at DESC LIMIT 1
                    ) latest ON TRUE
                   WHERE identifier.employee_id = employee.id AND identifier.source = 'skud' AND identifier.valid_to IS NULL
              ) skud ON TRUE
             WHERE employee.duplicate_of IS NULL
            """).ToListAsync(cancellationToken);
        var departments = await EmployeeMutationService.LoadDepartmentResponsesAsync(directory,
            rows.Select(row => row.DepartmentId), cancellationToken);

        var groups = rows.GroupBy(row => row.NameKey).OrderBy(group => group.Key, StringComparer.Ordinal)
            .Select(group => new EmployeeDuplicateGroup(group.Key, group
                .OrderByDescending(row => row.LastEvent)
                .ThenByDescending(row => row.HasSkudIdentifier)
                .ThenBy(row => row.Id)
                .Select((row, index) => new EmployeeDuplicateItem(row.Id, row.FullName, row.TabNumber,
                    row.DepartmentId is Guid departmentId ? departments.GetValueOrDefault(departmentId) : null,
                    row.Source, row.HasSkudIdentifier, row.LastEvent is DateTime lastEvent ? EmployeeCardService.Utc(lastEvent) : null,
                    row.Status, index == 0)).ToArray())).ToArray();
        return new EmployeeDuplicateGroupsResponse(groups);
    }

    private sealed class DuplicateRow
    {
        public Guid Id { get; set; }
        public string FullName { get; set; } = "";
        public string NameKey { get; set; } = "";
        public string? TabNumber { get; set; }
        public Guid? DepartmentId { get; set; }
        public string Source { get; set; } = "";
        public string Status { get; set; } = "";
        public bool HasSkudIdentifier { get; set; }
        public DateTime? LastEvent { get; set; }
    }
}
