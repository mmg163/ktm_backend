namespace Ktm.Directory.Infrastructure;

public sealed class DepartmentEntity
{
    public Guid Id { get; set; }
    public int Num { get; set; }
    public Guid? ParentId { get; set; }
    public string Path { get; set; } = "";
    public short Depth { get; set; }
    public string Name { get; set; } = "";
    public string Type { get; set; } = "functional";
    public Guid? ManagerEmployeeId { get; set; }
    public string? ManagerNameRaw { get; set; }
    public bool InOrgStructure { get; set; } = true;
    public string? Note { get; set; }
    public bool IsActive { get; set; } = true;
    public DateTime CreatedAt { get; set; }
    public DateTime UpdatedAt { get; set; }
}

public sealed class EmployeeEntity
{
    public Guid Id { get; set; }
    public Guid? DepartmentId { get; set; }
    public string DisplayName { get; private set; } = "";
    public string? TabNumber { get; set; }
    public string LastName { get; set; } = "";
    public string? FirstName { get; set; }
    public string? MiddleName { get; set; }
    public string FullName { get; set; } = "";
    public string FullNameNorm { get; set; } = "";
    public Guid? JobRoleId { get; set; }
    public string? PositionTitle { get; set; }
    public string HrStatus { get; set; } = "working";
    public string Status { get; set; } = "active";
    public bool IsPilot { get; set; }
    public bool HasThinClient { get; set; }
    public string Source { get; set; } = "manual";
    public DateTime? ArchivedAt { get; set; }
    public string? ArchiveReason { get; set; }
    public Guid? DuplicateOf { get; set; }
    public Guid? CreatedBy { get; set; }
    public DateTime CreatedAt { get; set; }
    public DateTime UpdatedAt { get; set; }
}

public sealed class DepartmentSkudLinkEntity
{
    public int SkudDepartmentId { get; set; }
    public string SkudName { get; set; } = "";
    public Guid? DepartmentId { get; set; }
    public string Status { get; set; } = "";
    public string? Comment { get; set; }
}

public sealed class JobRoleEntity
{
    public Guid Id { get; set; }
    public string Code { get; set; } = "";
    public string Name { get; set; } = "";
    public string? Category { get; set; }
    public bool IsActive { get; set; } = true;
}

public sealed class EmployeeIdentifierEntity
{
    public Guid Id { get; set; }
    public Guid EmployeeId { get; set; }
    public string Source { get; set; } = "";
    public string ExternalId { get; set; } = "";
    public DateTime ValidFrom { get; set; }
    public DateTime? ValidTo { get; set; }
    public DateTime CreatedAt { get; set; }
}

public sealed class WorkScheduleEntity
{
    public Guid Id { get; set; }
    public string Code { get; set; } = "";
    public string Name { get; set; } = "";
    public string Kind { get; set; } = "";
    public TimeOnly? StartTime { get; set; }
    public TimeOnly? EndTime { get; set; }
    public short[]? Workdays { get; set; }
    public decimal? WeeklyHours { get; set; }
    public string? Pattern { get; set; }
    public bool NeedsReview { get; set; }
    public bool IsActive { get; set; } = true;
}

public sealed class EmployeeScheduleEntity
{
    public Guid EmployeeId { get; set; }
    public Guid ScheduleId { get; set; }
    public DateOnly ValidFrom { get; set; }
    public DateOnly? ValidTo { get; set; }
}

public sealed class DirectoryImportRunEntity
{
    public Guid Id { get; set; }
    public DateTime StartedAt { get; set; }
    public DateTime? FinishedAt { get; set; }
    public string Kind { get; set; } = "";
    public string Stats { get; set; } = "{}";
    public string Issues { get; set; } = "[]";
}
