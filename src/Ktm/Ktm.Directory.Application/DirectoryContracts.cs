namespace Ktm.Directory.Application;

public interface IDepartmentRepository
{
    Task<IReadOnlyList<DepartmentBranch>> GetTreeAsync(CancellationToken cancellationToken);
    Task<IReadOnlyList<Guid>> GetSubtreeIdsAsync(Guid departmentId, CancellationToken cancellationToken);
    Task MoveAsync(Guid departmentId, Guid? newParentId, CancellationToken cancellationToken);
}

public sealed record DepartmentNode(Guid Id, int Num, Guid? ParentId, string Path, short Depth, string Name);
public sealed record DepartmentBranch(DepartmentNode Department, IReadOnlyList<DepartmentBranch> Children);

public interface IEmployeeDirectory
{
    Task<EmployeeReference?> ResolveAsync(Guid id, CancellationToken cancellationToken);
    Task<EmployeeReference?> FindByIdentifierAsync(string source, string externalId, DateTimeOffset at, CancellationToken cancellationToken);
    Task<ResolvedWorkSchedule?> FindScheduleAsync(Guid employeeId, DateOnly localDate, CancellationToken cancellationToken);
}

public sealed record EmployeeReference(Guid Id, Guid? DepartmentId, string FullName, string? TabNumber, string Status);
public sealed record ResolvedWorkSchedule(string Code, string Kind, TimeOnly? StartTime, TimeOnly? EndTime, short[]? Workdays,
    decimal? WeeklyHours, string? Pattern, bool NeedsReview, bool IsFallback);

public interface IEmployeeIdentifierService
{
    Task<Guid> AssignAsync(Guid employeeId, string source, string externalId, DateTimeOffset at, CancellationToken cancellationToken);
    Task<bool> CloseAsync(Guid employeeId, Guid identifierId, DateTimeOffset at, CancellationToken cancellationToken);
}

public sealed class IdentifierAlreadyAssignedException(Guid employeeId)
    : InvalidOperationException("The external identifier already belongs to an employee for this period.")
{
    public Guid EmployeeId { get; } = employeeId;
}

public sealed class DirectoryScheduleOptions
{
    public TimeOnly StartTime { get; set; } = new(9, 0);
    public TimeOnly EndTime { get; set; } = new(18, 0);
    public short[] Workdays { get; set; } = [1, 2, 3, 4, 5];
}
