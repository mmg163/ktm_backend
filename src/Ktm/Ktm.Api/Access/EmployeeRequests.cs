namespace Ktm.Api.Access;

/// <summary>Данные для ручного создания сотрудника.</summary>
public sealed record CreateEmployeeRequest
{
    public string? LastName { get; init; }
    public string? FirstName { get; init; }
    public string? MiddleName { get; init; }
    public string? TabNumber { get; init; }
    public Guid? DepartmentId { get; init; }
    public Guid? JobRoleId { get; init; }
    public string? PositionTitle { get; init; }
    public Guid? ScheduleId { get; init; }
    public bool HasThinClient { get; init; }
    public string? HrStatus { get; init; } = "working";
    public EmployeeProfileInput? Profile { get; init; }
    public IReadOnlyList<EmployeeIdentifierInput?>? Identifiers { get; init; }
    public bool ConfirmDuplicate { get; init; }
}

/// <summary>Поля кадровой анкеты.</summary>
public sealed record EmployeeProfileInput
{
    public DateOnly? HireDate { get; init; }
    public string? WorkEmail { get; init; }
    public string? WorkPhone { get; init; }
    public string? Workplace { get; init; }
    public Guid? SupervisorEmployeeId { get; init; }
    public string? Note { get; init; }
    public IReadOnlyDictionary<string, string?>? Extra { get; init; }
}

/// <summary>Идентификатор сотрудника в учётном источнике.</summary>
public sealed record EmployeeIdentifierInput(string? Source, string? ExternalId);

/// <summary>Поля частичного обновления сотрудника. Наличие полей учитывается при разборе JSON.</summary>
public sealed record UpdateEmployeeRequest
{
    public string? LastName { get; init; }
    public string? FirstName { get; init; }
    public string? MiddleName { get; init; }
    public string? TabNumber { get; init; }
    public Guid? DepartmentId { get; init; }
    public Guid? JobRoleId { get; init; }
    public string? PositionTitle { get; init; }
    public Guid? ScheduleId { get; init; }
    public bool? HasThinClient { get; init; }
    public string? HrStatus { get; init; }
    public EmployeeProfileInput? Profile { get; init; }
    public bool? IsPilot { get; init; }
    public DateTimeOffset? ExpectedUpdatedAt { get; init; }
}

/// <summary>Дата и основание архивирования.</summary>
public sealed record ArchiveEmployeeRequest(DateOnly? DismissedAt, string? Reason);

/// <summary>Идентификатор основной записи группы дублей.</summary>
public sealed record MarkEmployeeDuplicateRequest(Guid? DuplicateOfId);
