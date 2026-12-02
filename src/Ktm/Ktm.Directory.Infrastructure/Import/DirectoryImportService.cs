using System.Globalization;
using System.Security.Cryptography;
using System.Text;
using System.Text.Json;
using System.Text.RegularExpressions;
using Ktm.Directory.Application;
using Microsoft.EntityFrameworkCore;
using Microsoft.Extensions.Options;

namespace Ktm.Directory.Infrastructure.Import;

public sealed record DirectoryImportIssue(string Kind, long? Row, string Details);
public sealed record DirectoryImportReport(Guid Id, bool DryRun, IReadOnlyDictionary<string, int> Stats, IReadOnlyList<DirectoryImportIssue> Issues);

public sealed partial class DirectoryImportService(
    DirectoryDbContext db, IEmployeeIdentifierService identifiers, IOptions<DirectoryScheduleOptions> options, TimeProvider time)
{
    private static readonly JsonSerializerOptions ReportJson = new(JsonSerializerDefaults.Web);

    public async Task<DirectoryImportReport> ImportAsync(string folder, string? pilotFile, bool dryRun, TimeSpan localOffset,
        IReadOnlyDictionary<string, string> demoEmployees, CancellationToken cancellationToken)
    {
        var departmentRows = DirectoryCsvReader.Read(Path.Combine(folder, "departments.csv"), "ID", "ID родителя", "Наименование подразделения");
        var linkRows = DirectoryCsvReader.Read(Path.Combine(folder, "skud_links.csv"), "ID СКУД", "Наименование (как в СКУД)", "Признак", "Распределено в (КТМ)");
        var employeeRows = DirectoryCsvReader.Read(Path.Combine(folder, "employees.csv"), "Табельный номер", "Сотрудник", "Должность", "ID КТМ", "График работы", "Состояние");
        var pilotRows = pilotFile is null ? [] : DirectoryCsvReader.Read(pilotFile, "Сотрудник", "Клиент");
        var started = time.GetUtcNow();
        var now = DirectoryTransactions.ToDatabaseTime(started);
        var date = DateOnly.FromDateTime(started.ToOffset(localOffset).DateTime);
        var issues = new List<DirectoryImportIssue>();
        var stats = new Dictionary<string, int>
        {
            ["departmentsCreated"] = 0, ["departmentsUpdated"] = 0,
            ["employeesCreated"] = 0, ["employeesUpdated"] = 0, ["employeesSkipped"] = 0,
            ["skudLinksCreated"] = 0, ["skudLinksUpdated"] = 0, ["pilotUpdated"] = 0, ["demoEmployeesLinked"] = 0,
        };
        var report = new DirectoryImportReport(Guid.NewGuid(), dryRun, stats, issues);

        await using var transaction = await db.Database.BeginTransactionAsync(cancellationToken);
        await DirectoryTransactions.AcquireAsync(db, DirectoryTransactions.OrganizationLock, cancellationToken);
        await DirectoryTransactions.AcquireAsync(db, DirectoryTransactions.IdentifiersLock, cancellationToken);

        var departments = await ReadDepartmentsAsync(departmentRows, now, stats, cancellationToken);
        await ReadSkudLinksAsync(linkRows, departments, issues, stats, cancellationToken);
        var roles = await db.JobRoles.ToDictionaryAsync(item => item.Code, cancellationToken);
        var schedules = await db.WorkSchedules.ToDictionaryAsync(item => item.Code, cancellationToken);
        var employees = await db.Employees.ToListAsync(cancellationToken);
        var assignments = (await db.EmployeeSchedules.OrderByDescending(item => item.ValidFrom).ToListAsync(cancellationToken))
            .GroupBy(item => item.EmployeeId).ToDictionary(group => group.Key, group => group.ToList());
        if (!dryRun)
            await db.SaveChangesAsync(cancellationToken);

        var repeatedTabs = new HashSet<string>(StringComparer.Ordinal);
        var existingTabs = employees.Where(employee => employee.TabNumber is not null).ToDictionary(employee => employee.TabNumber!, StringComparer.Ordinal);
        var seenEmployees = new HashSet<Guid>();
        var schedulesToAssign = new Dictionary<Guid, (string Name, long Row)>();
        foreach (var row in employeeRows)
        {
            cancellationToken.ThrowIfCancellationRequested();
            var tabNumber = row.Optional("Табельный номер");
            if (tabNumber is not null && !repeatedTabs.Add(tabNumber))
            {
                issues.Add(new("duplicate_tab_number", row.Line, "The second row with the same personnel number was skipped."));
                Count(stats, "employeesSkipped");
                continue;
            }

            var fullName = row.Required("Сотрудник");
            var normalizedName = DirectoryNormalization.FullName(fullName);
            var position = row.Optional("Должность");
            var departmentNum = row.OptionalNumber("ID КТМ");
            Guid? departmentId = departmentNum is int num && departments.TryGetValue(num, out var department) ? department.Id : null;
            if (departmentId is null)
                issues.Add(new("unassigned_department", row.Line, "No matching KTM department."));

            EmployeeEntity? employee;
            if (tabNumber is not null)
                existingTabs.TryGetValue(tabNumber, out employee);
            else
            {
                var candidates = employees.Where(item => item.TabNumber is null && item.FullNameNorm == normalizedName
                    && item.DepartmentId == departmentId && item.PositionTitle == position).Take(2).ToArray();
                if (candidates.Length > 1 || (candidates.Length == 1 && seenEmployees.Contains(candidates[0].Id)))
                {
                    issues.Add(new("ambiguous_employee", row.Line, "A row without a personnel number did not have a unique match."));
                    Count(stats, "employeesSkipped");
                    continue;
                }
                employee = candidates.SingleOrDefault();
            }

            var isNew = employee is null;
            if (employee is null)
            {
                employee = new EmployeeEntity { Id = Guid.NewGuid(), CreatedAt = now, UpdatedAt = now, Source = "seed" };
                db.Employees.Add(employee);
                employees.Add(employee);
            }
            seenEmployees.Add(employee.Id);
            var pieces = fullName.Split((char[]?)null, StringSplitOptions.RemoveEmptyEntries);
            if (pieces.Length != 3)
                issues.Add(new("incomplete_full_name", row.Line, "Original full name retained because it did not contain three parts."));
            employee.TabNumber = tabNumber;
            employee.LastName = pieces.Length == 3 ? pieces[0] : fullName;
            employee.FirstName = pieces.Length == 3 ? pieces[1] : null;
            employee.MiddleName = pieces.Length == 3 ? pieces[2] : null;
            employee.FullName = fullName;
            employee.FullNameNorm = normalizedName;
            employee.DepartmentId = departmentId;
            employee.PositionTitle = position;
            employee.JobRoleId = position is null ? null : ResolveRole(position, roles).Id;
            employee.HrStatus = ReadHrStatus(row, issues);
            if (isNew || db.Entry(employee).Properties.Any(property => property.IsModified))
            {
                employee.UpdatedAt = now;
                Count(stats, isNew ? "employeesCreated" : "employeesUpdated");
            }

            var scheduleName = row.Optional("График работы");
            if (scheduleName is not null)
                schedulesToAssign[employee.Id] = (scheduleName, row.Line);
        }
        if (!dryRun)
            await db.SaveChangesAsync(cancellationToken);

        AssignManagers(departmentRows, departments, employees, issues);
        await ApplyPilotAsync(pilotRows, employees, schedulesToAssign, started, dryRun, issues, stats, cancellationToken);
        foreach (var (employeeId, schedule) in schedulesToAssign)
            AssignSchedule(employeeId, ResolveImportedSchedule(schedule.Name, schedule.Row, schedules, issues).Id, date, assignments);
        await BindDemoEmployeesAsync(demoEmployees, employees, dryRun, issues, stats, cancellationToken);
        if (!dryRun)
        {
            db.ImportRuns.Add(new DirectoryImportRunEntity
            {
                Id = report.Id, StartedAt = now, FinishedAt = DirectoryTransactions.ToDatabaseTime(time.GetUtcNow()),
                Kind = "directory_import", Stats = JsonSerializer.Serialize(report.Stats, ReportJson), Issues = JsonSerializer.Serialize(issues, ReportJson)
            });
            await db.SaveChangesAsync(cancellationToken);
            await transaction.CommitAsync(cancellationToken);
        }
        if (dryRun)
            db.ChangeTracker.Clear();
        return report;
    }

    private async Task<Dictionary<int, DepartmentEntity>> ReadDepartmentsAsync(IReadOnlyList<DirectoryCsvRow> rows, DateTime now,
        Dictionary<string, int> stats, CancellationToken cancellationToken)
    {
        var rowsByNumber = new Dictionary<int, DirectoryCsvRow>();
        var parents = new Dictionary<int, int?>();
        foreach (var row in rows)
        {
            var number = row.RequiredNumber("ID");
            if (!rowsByNumber.TryAdd(number, row))
                throw new InvalidDataException($"departments.csv:{row.Line}: duplicate department ID.");
            parents[number] = row.OptionalNumber("ID родителя");
        }
        if (parents.Values.Count(parent => parent is null) != 1
            || parents.Values.Any(parent => parent.HasValue && !parents.ContainsKey(parent.Value)))
            throw new InvalidDataException("departments.csv: expected one root and an existing parent for every other department.");

        var departments = await db.Departments.ToDictionaryAsync(item => item.Num, cancellationToken);
        var created = new HashSet<Guid>();
        foreach (var (number, row) in rowsByNumber)
        {
            if (!departments.TryGetValue(number, out var department))
            {
                department = new DepartmentEntity { Id = Guid.NewGuid(), Num = number, CreatedAt = now, UpdatedAt = now };
                departments[number] = department;
                db.Departments.Add(department);
                created.Add(department.Id);
            }
            department.Name = row.Required("Наименование подразделения");
            department.Type = row.Optional("Тип") == "production" ? "production" : "functional";
            department.InOrgStructure = !string.Equals(row.Optional("В орг-структуре 07.05.2026"), "Нет", StringComparison.OrdinalIgnoreCase);
            department.Note = row.Optional("Примечание");
            var manager = row.Optional("Руководитель");
            if (!string.Equals(department.ManagerNameRaw, manager, StringComparison.Ordinal))
                department.ManagerEmployeeId = null;
            department.ManagerNameRaw = manager;
        }

        foreach (var (number, parent) in parents)
            departments[number].ParentId = parent is int parentNumber ? departments[parentNumber].Id : null;

        var byId = departments.Values.ToDictionary(item => item.Id);
        var visited = new HashSet<Guid>();
        var active = new HashSet<Guid>();
        foreach (var department in departments.Values)
        {
            ApplyPath(department);
            if (created.Contains(department.Id) || db.Entry(department).Properties.Any(property => property.IsModified))
            {
                department.UpdatedAt = now;
                Count(stats, created.Contains(department.Id) ? "departmentsCreated" : "departmentsUpdated");
            }
        }

        return departments;

        void ApplyPath(DepartmentEntity department)
        {
            if (visited.Contains(department.Id))
                return;
            if (!active.Add(department.Id))
                throw new InvalidDataException("departments.csv: department hierarchy contains a cycle.");

            DepartmentEntity? parent = null;
            if (department.ParentId is Guid parentId)
            {
                parent = byId[parentId];
                ApplyPath(parent);
            }
            var number = department.Num.ToString(CultureInfo.InvariantCulture);
            department.Path = $"{parent?.Path ?? "/"}{number}/";
            department.Depth = checked((short)(parent is null ? 0 : parent.Depth + 1));
            visited.Add(department.Id);
            active.Remove(department.Id);
        }
    }

    private async Task ReadSkudLinksAsync(IReadOnlyList<DirectoryCsvRow> rows, Dictionary<int, DepartmentEntity> departments,
        List<DirectoryImportIssue> issues, Dictionary<string, int> stats, CancellationToken cancellationToken)
    {
        var byName = departments.Values.ToLookup(item => item.Name, StringComparer.OrdinalIgnoreCase);
        var links = await db.DepartmentSkudLinks.ToDictionaryAsync(item => item.SkudDepartmentId, cancellationToken);
        var seen = new HashSet<int>();
        foreach (var row in rows)
        {
            var number = row.RequiredNumber("ID СКУД");
            if (!seen.Add(number))
                throw new InvalidDataException($"skud_links.csv:{row.Line}: duplicate SKUD department ID.");
            var name = row.Optional("Распределено в (КТМ)");
            var status = row.Required("Признак").ToLowerInvariant() switch
            {
                "сопоставлено" or "mapped" => "mapped",
                "на проверку" or "needs_review" => "needs_review",
                "нераспределённое" or "нераспределенное" or "unassigned" => "unassigned",
                _ => throw new InvalidDataException($"skud_links.csv:{row.Line}: unknown mapping status.")
            };
            var candidates = name is null || status == "unassigned" ? [] : byName[name].Take(2).ToArray();
            if (status != "unassigned" && candidates.Length != 1)
            {
                issues.Add(new("skud_department_unresolved", row.Line, "SKUD mapping did not name a unique KTM department."));
                status = "needs_review";
            }

            var isNew = !links.TryGetValue(number, out var link);
            if (link is null)
            {
                link = new DepartmentSkudLinkEntity { SkudDepartmentId = number };
                db.DepartmentSkudLinks.Add(link);
            }
            link.SkudName = row.Required("Наименование (как в СКУД)");
            link.DepartmentId = candidates.Length == 1 ? candidates[0].Id : null;
            link.Status = status;
            link.Comment = row.Optional("Комментарий");
            if (isNew || db.Entry(link).Properties.Any(property => property.IsModified))
                Count(stats, isNew ? "skudLinksCreated" : "skudLinksUpdated");
        }
    }

    private JobRoleEntity ResolveRole(string name, Dictionary<string, JobRoleEntity> roles)
    {
        var code = Code(name);
        if (roles.TryGetValue(code, out var role))
            return role;

        role = new JobRoleEntity { Id = Guid.NewGuid(), Code = code, Name = name };
        roles[code] = role;
        db.JobRoles.Add(role);
        return role;
    }

    private WorkScheduleEntity ResolveImportedSchedule(string name, long row, Dictionary<string, WorkScheduleEntity> schedules,
        List<DirectoryImportIssue> issues)
    {
        var config = options.Value;
        var standard = string.Equals(name, "Обычный график работы", StringComparison.OrdinalIgnoreCase);
        var code = standard ? "std-5-2" : Code(name);
        var partTime = name.StartsWith("График 20 часов", StringComparison.OrdinalIgnoreCase);
        var fixedPattern = FixedSchedulePattern().Match(name);
        var plannedStart = default(TimeOnly);
        var plannedEnd = default(TimeOnly);
        var explicitHours = fixedPattern.Success
            && TimeOnly.TryParseExact(fixedPattern.Groups["start"].Value, ["H:mm", "HH:mm"], CultureInfo.InvariantCulture, DateTimeStyles.None, out plannedStart)
            && TimeOnly.TryParseExact(fixedPattern.Groups["end"].Value, ["H:mm", "HH:mm"], CultureInfo.InvariantCulture, DateTimeStyles.None, out plannedEnd)
            && plannedStart != plannedEnd;
        var custom = !standard && !partTime && !explicitHours;
        if (custom)
            issues.Add(new("schedule_review", row, "Work schedule requires manual review."));
        if (schedules.TryGetValue(code, out var schedule))
            return schedule;

        schedule = new WorkScheduleEntity
        {
            Id = Guid.NewGuid(), Code = code, Name = name, Kind = custom ? "custom" : "fixed",
            StartTime = standard ? config.StartTime : explicitHours ? plannedStart : null,
            EndTime = standard ? config.EndTime : explicitHours ? plannedEnd : null,
            Workdays = standard || explicitHours ? config.Workdays : null, WeeklyHours = partTime ? 20 : null,
            Pattern = custom && ShiftPattern().Match(name) is { Success: true } match ? match.Value : null, NeedsReview = custom,
        };
        schedules[code] = schedule;
        db.WorkSchedules.Add(schedule);
        return schedule;
    }

    private void AssignSchedule(Guid employeeId, Guid scheduleId, DateOnly date, Dictionary<Guid, List<EmployeeScheduleEntity>> assignments)
    {
        if (!assignments.TryGetValue(employeeId, out var history))
        {
            history = [];
            assignments[employeeId] = history;
        }
        var previous = history.FirstOrDefault(item => item.ValidFrom <= date && (item.ValidTo is null || item.ValidTo > date));
        if (previous?.ScheduleId == scheduleId)
            return;
        if (previous?.ValidFrom == date)
        {
            previous.ScheduleId = scheduleId;
            return;
        }
        var futureDate = history.Where(item => item.ValidFrom > date).Select(item => (DateOnly?)item.ValidFrom).Min();
        if (previous is not null)
            previous.ValidTo = date;
        var assignment = new EmployeeScheduleEntity { EmployeeId = employeeId, ScheduleId = scheduleId, ValidFrom = date, ValidTo = futureDate };
        db.EmployeeSchedules.Add(assignment);
        history.Insert(0, assignment);
    }

    private static string ReadHrStatus(DirectoryCsvRow row, List<DirectoryImportIssue> issues)
    {
        var value = DirectoryNormalization.FullName(row.Optional("Состояние") ?? "");
        switch (value)
        {
            case "работа": return "working";
            case "отпуск основной":
            case "дополнительный отпуск": return "vacation";
            case "отпуск по уходу за ребенком":
            case "отпуск по беременности и родам": return "maternity";
            case "работа в отпуске по уходу за ребенком":
                issues.Add(new("working_during_maternity", row.Line, "HR state retained as working."));
                return "working";
            case "командировка": return "business_trip";
            case "больничный": return "sick";
            case "увольнение": return "dismissed";
            default:
                issues.Add(new("unknown_state", row.Line, "Unrecognized HR state assigned working status."));
                return "working";
        }
    }

    private static void AssignManagers(IReadOnlyList<DirectoryCsvRow> rows, Dictionary<int, DepartmentEntity> departments,
        List<EmployeeEntity> employees, List<DirectoryImportIssue> issues)
    {
        var byId = departments.Values.ToDictionary(item => item.Id);
        foreach (var row in rows)
        {
            var department = departments[row.RequiredNumber("ID")];
            var manager = department.ManagerNameRaw;
            if (manager is null)
                continue;
            var parts = DirectoryNormalization.FullName(manager).Split(' ', StringSplitOptions.RemoveEmptyEntries);
            var eligible = new HashSet<Guid>();
            for (DepartmentEntity? ancestor = department; ancestor is not null;
                ancestor = ancestor.ParentId is Guid id ? byId[id] : null)
                eligible.Add(ancestor.Id);

            var candidates = parts.Length == 0 ? [] : employees.Where(item =>
                item.DepartmentId is Guid id && eligible.Contains(id) && item.Status == "active"
                && DirectoryNormalization.FullName(item.LastName) == parts[0]
                && (parts.Length < 2 || StartsWithInitial(item.FirstName, parts[1]))
                && (parts.Length < 3 || StartsWithInitial(item.MiddleName, parts[2]))).Take(2).ToArray();
            if (candidates.Length == 1)
                department.ManagerEmployeeId = candidates[0].Id;
            else
                issues.Add(new("manager_unresolved", row.Line, "The manager could not be matched unambiguously."));
        }
    }

    private static bool StartsWithInitial(string? name, string initial) =>
        name is not null && DirectoryNormalization.FullName(name).StartsWith(initial, StringComparison.Ordinal);

    private static string Code(string name)
    {
        var normalized = name.Normalize(NormalizationForm.FormC).ToLowerInvariant();
        var prefix = SlugSeparators().Replace(normalized, "-").Trim('-');
        if (prefix.Length == 0)
            prefix = "directory";
        var hash = Convert.ToHexString(SHA256.HashData(Encoding.UTF8.GetBytes(normalized)))[..12].ToLowerInvariant();
        return $"{prefix[..Math.Min(prefix.Length, 72)]}-{hash}";
    }

    private static void Count(Dictionary<string, int> stats, string key) => stats[key] = stats.GetValueOrDefault(key) + 1;

    [GeneratedRegex(@"[^\p{L}\p{N}]+", RegexOptions.CultureInvariant)]
    private static partial Regex SlugSeparators();

    [GeneratedRegex(@"\b[0-9]+/[0-9]+\b", RegexOptions.CultureInvariant)]
    private static partial Regex ShiftPattern();

    [GeneratedRegex(@"^(?<start>[0-9]{1,2}:[0-9]{2})\s*[-–]\s*(?<end>[0-9]{1,2}:[0-9]{2})(?:\s+5/2)?$", RegexOptions.CultureInvariant)]
    private static partial Regex FixedSchedulePattern();
}
