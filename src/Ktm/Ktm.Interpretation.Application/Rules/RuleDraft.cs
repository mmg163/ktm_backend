using System.Text.Json;

namespace Ktm.Interpretation.Application.Rules;

public sealed record RuleCondition(
    string? FieldId,
    string? Operator,
    decimal? Threshold,
    string? Unit
);

public sealed record RuleAction(string? Kind, decimal? WeightPoints);

public sealed record RuleScope(
    IReadOnlyList<string>? DepartmentIds,
    IReadOnlyList<string>? RoleIds
);

public sealed record RuleDraft(
    string? Name,
    string? TypeId,
    string? SourceId,
    string? ConditionType,
    RuleCondition? Condition,
    JsonElement Params,
    RuleAction? Action,
    bool AutoConfirm,
    string? Severity,
    RuleScope? Scope,
    DateOnly? ValidFrom,
    DateOnly? ValidTo,
    bool Retroactive
);

public sealed record RuleWarning(string Code, string Field, string Message);

public sealed record RuleValidationResult(
    IReadOnlyDictionary<string, string[]> Errors,
    IReadOnlyList<RuleWarning> Warnings,
    RuleDraft? Normalized
)
{
    public bool IsValid => Errors.Count == 0;
}

/// <summary>Проверяет существование идентификаторов справочников за один вызов на каждый вид.</summary>
public interface IRuleDirectoryLookup
{
    Task<IReadOnlySet<Guid>> ExistingDepartmentIdsAsync(
        IReadOnlyCollection<Guid> ids,
        CancellationToken cancellationToken
    );
    Task<IReadOnlySet<Guid>> ExistingRoleIdsAsync(
        IReadOnlyCollection<Guid> ids,
        CancellationToken cancellationToken
    );
}
