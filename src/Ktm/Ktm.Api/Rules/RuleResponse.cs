using System.Text.Json;
using Ktm.Interpretation.Application.Rules;
using Ktm.Interpretation.Infrastructure;

namespace Ktm.Api.Rules;

internal sealed record RuleActorResponse(Guid Id, string Name);
internal sealed record RuleResponse(
    Guid Id, string Code, string Kind, int Revision, string Name,
    string? TypeId, string? SourceId, string? ConditionType, string Status,
    JsonElement? Condition, JsonElement Params, RuleAction Action,
    bool AutoConfirm, string Severity, RuleScope Scope, DateOnly? ValidFrom,
    DateOnly? ValidTo, bool Retroactive, bool Implemented, bool ReadOnly,
    DateTime UpdatedAt, RuleActorResponse? UpdatedBy);

internal static class RuleResponseMapper
{
    internal static RuleResponse FromSnapshot(RuleSnapshot snapshot, RuleActorResponse? actor = null)
    {
        var draft = snapshot.Draft;
        var readOnly = snapshot.Kind == "system" || draft.ConditionType == "task_cancelled_by_author";
        var implemented = readOnly || RuleCatalog.ConditionTypes.Any(type =>
            type.Id == draft.ConditionType && type.Implemented);
        return new RuleResponse(snapshot.Id, snapshot.Code, snapshot.Kind, snapshot.Revision, draft.Name!,
            draft.TypeId, draft.SourceId, draft.ConditionType, snapshot.Enabled ? "active" : "disabled",
            draft.Condition is null ? null : JsonSerializer.SerializeToElement(draft.Condition, JsonSerializerOptions.Web),
            draft.Params, draft.Action!, draft.AutoConfirm, draft.Severity!, draft.Scope!, draft.ValidFrom,
            draft.ValidTo, draft.Retroactive, implemented, readOnly, snapshot.ChangedAt.UtcDateTime, actor);
    }

    internal static RuleResponse FromSnapshot(InterpretationRuleSnapshot snapshot,
        string[]? projectedDepartments = null, RuleActorResponse? actor = null)
    {
        var rule = snapshot.Rule;
        var version = snapshot.Version;
        var readOnly = rule.Kind == "system" || version.ConditionType == "task_cancelled_by_author";
        var implemented = readOnly || RuleCatalog.ConditionTypes.Any(type =>
            type.Id == version.ConditionType && type.Implemented);
        return new RuleResponse(rule.Id, rule.Code, rule.Kind, version.Version, version.Name,
            version.Category, version.Source, version.ConditionType, version.Enabled ? "active" : "disabled",
            version.Condition is null ? null : JsonSerializer.Deserialize<JsonElement>(version.Condition),
            JsonSerializer.Deserialize<JsonElement>(version.Params), new RuleAction(version.ActionKind, version.WeightPoints),
            version.AutoConfirm, version.Severity,
            new RuleScope(projectedDepartments ?? JsonSerializer.Deserialize<string[]>(version.ScopeDepartmentIds)!,
                JsonSerializer.Deserialize<string[]>(version.ScopeRoleIds)!),
            version.ValidFrom, version.ValidTo, version.Retroactive, implemented, readOnly,
            DateTime.SpecifyKind(version.ChangedAt, DateTimeKind.Utc), actor);
    }
}
