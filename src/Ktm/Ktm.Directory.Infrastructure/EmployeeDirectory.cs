using Ktm.Directory.Application;
using Microsoft.EntityFrameworkCore;
using Microsoft.Extensions.Options;

namespace Ktm.Directory.Infrastructure;

internal sealed class EmployeeDirectory(DirectoryDbContext db, IOptions<DirectoryScheduleOptions> options) : IEmployeeDirectory
{
    public Task<EmployeeReference?> ResolveAsync(Guid id, CancellationToken cancellationToken) =>
        db.Employees.Where(item => item.Id == id)
            .Select(item => new EmployeeReference(item.Id, item.DepartmentId, item.FullName, item.TabNumber, item.Status))
            .SingleOrDefaultAsync(cancellationToken);

    public Task<EmployeeReference?> FindByIdentifierAsync(string source, string externalId, DateTimeOffset at, CancellationToken cancellationToken)
    {
        var normalized = DirectoryNormalization.ExternalId(externalId);
        var time = DirectoryTransactions.ToDatabaseTime(at);
        var identifiers = db.EmployeeIdentifiers.Where(item => item.Source == source && item.ExternalId == normalized
            && item.ValidFrom <= time && (item.ValidTo == null || item.ValidTo > time));

        return (from identifier in identifiers
                join employee in db.Employees on identifier.EmployeeId equals employee.Id
                orderby identifier.ValidFrom descending, identifier.Id
                select new EmployeeReference(employee.Id, employee.DepartmentId, employee.FullName, employee.TabNumber, employee.Status))
            .FirstOrDefaultAsync(cancellationToken);
    }

    public async Task<ResolvedWorkSchedule?> FindScheduleAsync(Guid employeeId, DateOnly localDate, CancellationToken cancellationToken)
    {
        var result = await db.EmployeeSchedules
            .Where(item => item.EmployeeId == employeeId && item.ValidFrom <= localDate && (item.ValidTo == null || item.ValidTo > localDate))
            .OrderByDescending(item => item.ValidFrom)
            .Join(db.WorkSchedules, assignment => assignment.ScheduleId, schedule => schedule.Id,
                (_, schedule) => new ResolvedWorkSchedule(schedule.Code, schedule.Kind, schedule.StartTime, schedule.EndTime,
                    schedule.Workdays, schedule.WeeklyHours, schedule.Pattern, schedule.NeedsReview || !schedule.IsActive, false))
            .FirstOrDefaultAsync(cancellationToken);
        if (result is not null)
            return result;

        if (!await db.Employees.AnyAsync(item => item.Id == employeeId, cancellationToken))
            return null;

        var fallback = options.Value;
        return new ResolvedWorkSchedule("default", "fixed", fallback.StartTime, fallback.EndTime,
            fallback.Workdays.ToArray(), null, null, false, true);
    }
}
