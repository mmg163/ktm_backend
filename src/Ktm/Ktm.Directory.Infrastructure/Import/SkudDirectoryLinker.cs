using System.Globalization;
using System.Text.Json;
using Ktm.Directory.Application;
using Microsoft.EntityFrameworkCore;

namespace Ktm.Directory.Infrastructure.Import;

public sealed class SkudDirectoryLinker(
    DirectoryDbContext db, SkudDirectoryClient client, IEmployeeIdentifierService identifiers, TimeProvider time)
{
    private static readonly JsonSerializerOptions ReportJson = new(JsonSerializerDefaults.Web);

    public async Task<DirectoryImportReport> LinkAsync(bool autoCreate, CancellationToken cancellationToken)
    {
        var started = time.GetUtcNow();
        var now = DirectoryTransactions.ToDatabaseTime(started);
        var issues = new List<DirectoryImportIssue>();
        var stats = new Dictionary<string, int>
        {
            ["linked"] = 0, ["created"] = 0, ["archived"] = 0, ["alreadyLinked"] = 0, ["skipped"] = 0,
        };
        var report = new DirectoryImportReport(Guid.NewGuid(), false, stats, issues);

        IReadOnlyList<SkudDirectoryPerson> people;
        try
        {
            people = await client.ReadAllAsync(cancellationToken);
        }
        catch (Exception exception) when (exception is HttpRequestException or JsonException or InvalidDataException
            || exception is OperationCanceledException && !cancellationToken.IsCancellationRequested)
        {
            var reason = exception is HttpRequestException { StatusCode: { } status }
                ? $"HTTP {(int)status}" : exception.GetType().Name;
            issues.Add(new("skud_fetch_failed", null, reason));
            await SaveReportAsync(report, now, cancellationToken);
            return report;
        }

        await using var transaction = await db.Database.BeginTransactionAsync(cancellationToken);
        await DirectoryTransactions.AcquireAsync(db, DirectoryTransactions.OrganizationLock, cancellationToken);
        await DirectoryTransactions.AcquireAsync(db, DirectoryTransactions.IdentifiersLock, cancellationToken);
        var employees = await db.Employees.ToDictionaryAsync(item => item.Id, cancellationToken);
        var active = await db.EmployeeIdentifiers.Where(item => item.Source == "skud" && item.ValidTo == null)
            .Select(item => new { item.ExternalId, item.EmployeeId })
            .ToDictionaryAsync(item => item.ExternalId, item => item.EmployeeId, cancellationToken);
        var departments = await db.DepartmentSkudLinks.Where(item => item.DepartmentId != null)
            .Select(item => new { item.SkudDepartmentId, item.DepartmentId })
            .ToDictionaryAsync(item => item.SkudDepartmentId, item => item.DepartmentId, cancellationToken);

        var byTab = employees.Values.Where(item => item.TabNumber is not null)
            .GroupBy(item => DirectoryNormalization.TabNumberForComparison(item.TabNumber)!)
            .ToDictionary(group => group.Key, group => group.ToList(), StringComparer.Ordinal);
        var byName = employees.Values.GroupBy(item => item.FullNameNorm)
            .ToDictionary(group => group.Key, group => group.ToList(), StringComparer.Ordinal);
        var staged = new List<(Guid EmployeeId, string PersonId)>();
        foreach (var person in people)
        {
            cancellationToken.ThrowIfCancellationRequested();
            var personId = person.EmployeeId.ToString(CultureInfo.InvariantCulture);
            if (active.TryGetValue(personId, out var employeeId))
            {
                stats["alreadyLinked"]++;
                ApplySourceArchive(employees[employeeId], person);
                continue;
            }

            var tabNumber = DirectoryNormalization.TabNumberForComparison(person.TabNumber);
            var fullName = person.FullName?.Trim();
            var normalizedName = DirectoryNormalization.FullName(fullName ?? "");
            var candidates = tabNumber is not null && byTab.TryGetValue(tabNumber, out var tabMatches) ? tabMatches.Take(2).ToArray() : [];
            if (candidates.Length == 0 && normalizedName.Length > 0 && byName.TryGetValue(normalizedName, out var nameMatches))
                candidates = nameMatches.Take(2).ToArray();
            if (candidates.Length > 1)
            {
                issues.Add(new("ambiguous_skud_person", null, "More than one employee matched a SKUD person."));
                stats["skipped"]++;
                continue;
            }

            var employee = candidates.SingleOrDefault();
            if (employee is null)
            {
                if (!autoCreate || string.IsNullOrEmpty(fullName))
                {
                    stats["skipped"]++;
                    continue;
                }

                employee = new EmployeeEntity
                {
                    Id = Guid.NewGuid(), Source = "skud_sync", CreatedAt = now, UpdatedAt = now,
                    TabNumber = tabNumber is null ? null : person.TabNumber!.Trim(), LastName = person.LastName?.Trim() ?? fullName,
                    FirstName = person.FirstName?.Trim(), MiddleName = person.MiddleName?.Trim(),
                    FullName = fullName, FullNameNorm = normalizedName,
                    DepartmentId = person.Department is { } department ? departments.GetValueOrDefault(department.Id) : null,
                    PositionTitle = person.Position?.Name?.Trim(),
                };
                db.Employees.Add(employee);
                Index(byName, normalizedName, employee);
                if (tabNumber is not null)
                    Index(byTab, tabNumber, employee);
                stats["created"]++;
            }

            ApplySourceArchive(employee, person);
            staged.Add((employee.Id, personId));
        }

        await db.SaveChangesAsync(cancellationToken);
        foreach (var (employeeId, personId) in staged)
        {
            await identifiers.AssignAsync(employeeId, "skud", personId, started, cancellationToken);
            stats["linked"]++;
        }
        await SaveReportAsync(report, now, cancellationToken);
        await transaction.CommitAsync(cancellationToken);
        return report;

        void ApplySourceArchive(EmployeeEntity employee, SkudDirectoryPerson person)
        {
            if (employee.Source != "skud_sync" || employee.Status == "archived" || !(person.IsArchived || person.IsDismissed))
                return;
            employee.Status = "archived";
            employee.HrStatus = "dismissed";
            employee.ArchivedAt = now;
            employee.UpdatedAt = now;
            stats["archived"]++;
        }
    }

    private static void Index(Dictionary<string, List<EmployeeEntity>> index, string key, EmployeeEntity value)
    {
        if (!index.TryGetValue(key, out var values))
        {
            values = [];
            index[key] = values;
        }
        values.Add(value);
    }

    private async Task SaveReportAsync(DirectoryImportReport report, DateTime started, CancellationToken cancellationToken)
    {
        db.ImportRuns.Add(new DirectoryImportRunEntity
        {
            Id = report.Id, StartedAt = started, FinishedAt = DirectoryTransactions.ToDatabaseTime(time.GetUtcNow()),
            Kind = "skud_link", Stats = JsonSerializer.Serialize(report.Stats, ReportJson), Issues = JsonSerializer.Serialize(report.Issues, ReportJson)
        });
        await db.SaveChangesAsync(cancellationToken);
    }
}
