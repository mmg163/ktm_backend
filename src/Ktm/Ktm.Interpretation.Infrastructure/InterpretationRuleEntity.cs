namespace Ktm.Interpretation.Infrastructure;

public sealed class InterpretationRuleEntity
{
    public Guid Id { get; set; }
    public string Code { get; set; } = "";
    public string Kind { get; set; } = "";
    public int CurrentVersion { get; set; }
    public bool Enabled { get; set; }
    public DateTime CreatedAt { get; set; }
    public Guid? CreatedBy { get; set; }
}

public sealed class InterpretationRuleVersionEntity
{
    public Guid RuleId { get; set; }
    public int Version { get; set; }
    public string Name { get; set; } = "";
    public string? Category { get; set; }
    public string? Source { get; set; }
    public string? ConditionType { get; set; }
    public string? Condition { get; set; }
    public string Params { get; set; } = "{}";
    public string ActionKind { get; set; } = "";
    public decimal? WeightPoints { get; set; }
    public bool AutoConfirm { get; set; }
    public string Severity { get; set; } = "";
    public string ScopeDepartmentIds { get; set; } = "[]";
    public string ScopeRoleIds { get; set; } = "[]";
    public DateOnly? ValidFrom { get; set; }
    public DateOnly? ValidTo { get; set; }
    public bool Retroactive { get; set; }
    public string Refs { get; set; } = "{}";
    public bool Enabled { get; set; }
    public string ChangeAction { get; set; } = "";
    public string Changes { get; set; } = "[]";
    public Guid? ChangedBy { get; set; }
    public DateTime ChangedAt { get; set; }
}
