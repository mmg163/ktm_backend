using System.Text.RegularExpressions;
using Ktm.Directory.Application;
using Microsoft.EntityFrameworkCore;

namespace Ktm.Directory.Infrastructure.Import;

public sealed partial class DirectoryImportService
{
    private async Task ApplyPilotAsync(IReadOnlyList<DirectoryCsvRow> rows, List<EmployeeEntity> employees,
        Dictionary<Guid, (string Name, long Row)> schedulesToAssign, DateTimeOffset now, bool dryRun,
        List<DirectoryImportIssue> issues, Dictionary<string, int> stats,
        CancellationToken cancellationToken)
    {
        if (rows.Count == 0)
            return;

        var byName = employees.ToLookup(item => item.FullNameNorm, StringComparer.Ordinal);
        var byNameWithoutAlias = employees.ToLookup(item => PilotName(item.FullName), StringComparer.Ordinal);
        var dryRunOwners = new Dictionary<(string Source, string ExternalId), Guid>();
        if (dryRun)
        {
            var databaseTime = DirectoryTransactions.ToDatabaseTime(now);
            var active = await db.EmployeeIdentifiers.Where(item => item.ValidTo == null && item.ValidFrom <= databaseTime
                    && (item.Source == "cv" || item.Source == "skud")).AsNoTracking()
                .Select(item => new { item.Source, item.ExternalId, item.EmployeeId }).ToListAsync(cancellationToken);
            foreach (var item in active)
                dryRunOwners[(item.Source, item.ExternalId)] = item.EmployeeId;
        }

        foreach (var row in rows)
        {
            var rawName = row.Required("Сотрудник");
            var candidates = byName[DirectoryNormalization.FullName(rawName)].Take(2).ToArray();
            if (candidates.Length == 0)
                candidates = byNameWithoutAlias[PilotName(rawName)].Take(2).ToArray();
            if (candidates.Length != 1)
            {
                issues.Add(new("pilot_employee_unresolved", row.Line, "The pilot row did not have one matching employee."));
                continue;
            }

            var employee = candidates[0];
            var client = row.Optional("Клиент");
            var hasClient = string.Equals(client, "Да", StringComparison.OrdinalIgnoreCase);
            if (!employee.IsPilot || employee.HasThinClient != hasClient)
            {
                employee.IsPilot = true;
                employee.HasThinClient = hasClient;
                employee.UpdatedAt = DirectoryTransactions.ToDatabaseTime(now);
                Count(stats, "pilotUpdated");
            }

            var camera = row.Optional("Камера");
            if (camera is not null && camera.Contains('.'))
                issues.Add(new("pilot_camera", row.Line, camera));
            var scheduleName = row.Optional("schedule");
            if (scheduleName is not null)
                schedulesToAssign[employee.Id] = (scheduleName, row.Line);

            var personId = row.OptionalNumber("skud_person_id")?.ToString(System.Globalization.CultureInfo.InvariantCulture);
            if (personId is null)
                continue;
            foreach (var source in new[] { "skud", "cv" })
            {
                var key = (source, personId);
                if (dryRun)
                {
                    if (dryRunOwners.TryGetValue(key, out var owner) && owner != employee.Id)
                        issues.Add(new("pilot_identifier_conflict", row.Line, $"Another employee owns the {source} identifier."));
                    else
                        dryRunOwners[key] = employee.Id;
                    continue;
                }

                try
                {
                    await identifiers.AssignAsync(employee.Id, source, personId, now, cancellationToken);
                }
                catch (IdentifierAlreadyAssignedException)
                {
                    issues.Add(new("pilot_identifier_conflict", row.Line, $"Another employee owns the {source} identifier."));
                }
            }
        }
    }

    private static string PilotName(string value) =>
        DirectoryNormalization.FullName(ParentheticalName().Replace(value, " "));

    [GeneratedRegex(@"\([^()]*\)", RegexOptions.CultureInvariant)]
    private static partial Regex ParentheticalName();

    private async Task BindDemoEmployeesAsync(IReadOnlyDictionary<string, string> demoEmployees, List<EmployeeEntity> employees,
        bool dryRun, List<DirectoryImportIssue> issues, Dictionary<string, int> stats, CancellationToken cancellationToken)
    {
        foreach (var (login, tabNumber) in demoEmployees)
        {
            var employee = employees.FirstOrDefault(item => item.TabNumber == tabNumber);
            if (employee is null)
            {
                issues.Add(new("demo_employee_unresolved", null, "A configured demo account had no matching employee."));
                continue;
            }

            var normalizedLogin = login.ToLowerInvariant();
            if (dryRun)
            {
                var willBind = await db.Database.SqlQuery<bool>($"""
                    SELECT EXISTS (
                        SELECT 1 FROM ktm.users AS account
                        WHERE account.provider = 'local' AND lower(account.login) = {normalizedLogin}
                            AND account.employee_id IS NULL
                            AND NOT EXISTS (SELECT 1 FROM ktm.users owner WHERE owner.employee_id = {employee.Id})
                    ) AS "Value"
                    """).SingleAsync(cancellationToken);
                if (willBind)
                    Count(stats, "demoEmployeesLinked");
                continue;
            }
            var updated = await db.Database.ExecuteSqlInterpolatedAsync($"""
                UPDATE ktm.users AS account
                SET employee_id = {employee.Id}
                WHERE account.provider = 'local' AND lower(account.login) = {normalizedLogin}
                    AND account.employee_id IS NULL
                    AND NOT EXISTS (SELECT 1 FROM ktm.users owner WHERE owner.employee_id = {employee.Id})
                """, cancellationToken);
            if (updated > 0)
                Count(stats, "demoEmployeesLinked");
        }
    }
}
