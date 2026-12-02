namespace Ktm.Shared;

public enum ScopeKind
{
    Self,
    Departments,
    All
}

public interface IAccessScope
{
    Guid UserId { get; }
    string Role { get; }
    Guid? EmployeeId { get; }
    ScopeKind Kind { get; }
    IReadOnlyList<Guid> DepartmentIds { get; }
    IReadOnlyList<string>? DepartmentPaths { get; }
    Guid? OnlyEmployeeId { get; }
    bool CanSeeEmployee(Guid employeeId, Guid? departmentId);
    bool CanSeeDepartment(Guid departmentId);
}

public interface IAccessScopeAccessor
{
    Task<IAccessScope?> GetAsync(CancellationToken cancellationToken);
}
