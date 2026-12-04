using System.Text.Json;

namespace Ktm.Interpretation.Application.Rules;

public sealed record RuleCopySource(Guid RuleId, int? Revision);

public sealed record RuleMutationActor(Guid? UserId, string TraceId);

public sealed record RuleMutationResult(
    RuleSnapshot? Rule,
    string? Error,
    RuleSnapshot? Current,
    IReadOnlyDictionary<string, string[]> Errors,
    IReadOnlyList<RuleWarning> Warnings,
    Guid? RecalcJobId
)
{
    public bool Succeeded => Error is null;
}

/// <summary>Оркестрирует изменение правила и всех его версий в одной транзакции.</summary>
public sealed class RuleMutationService(
    IRuleMutationStore store,
    RuleValidator validator,
    IRuleAuditWriter audit,
    IRuleRecalcScheduler scheduler,
    TimeProvider time
)
{
    public async Task<RuleMutationResult> CreateAsync(
        RuleDraft draft,
        RuleCopySource? copyOf,
        bool enable,
        RuleMutationActor actor,
        CancellationToken cancellationToken
    )
    {
        var validation = await validator.ValidateAsync(draft, cancellationToken);
        if (!validation.IsValid)
            return Invalid(validation);
        var normalized = validation.Normalized!;
        return await store.ExecuteInTransactionAsync(
            async (session, ct) =>
            {
                var source = copyOf is null
                    ? null
                    : await session.FindCopySourceAsync(copyOf.RuleId, copyOf.Revision, ct);
                if (copyOf is not null && source is null)
                    return Failure("not_found");
                if (enable && !CanEnable(normalized.ConditionType))
                    return Failure("condition_not_implemented");
                if (enable)
                {
                    await session.LockConditionTypesAsync([normalized.ConditionType!], ct);
                    var overlap = await session.FindOverlapAsync(normalized, null, ct);
                    if (overlap is not null)
                        return Failure("rule_overlap", overlap);
                }
                var id = Guid.NewGuid();
                var code = await session.NextCodeAsync(ct);
                var refs = source?.Refs ?? JsonSerializer.SerializeToElement(new { });
                var created = NewSnapshot(
                    id,
                    code,
                    1,
                    false,
                    normalized,
                    refs,
                    actor.UserId,
                    source is null ? "create" : "copy",
                    BuildChanges(null, normalized, false)
                );
                var job = await PersistAsync(session, created, true, actor, "rule.create", ct);
                if (enable)
                {
                    var active = NewSnapshot(
                        id,
                        code,
                        2,
                        true,
                        normalized,
                        refs,
                        actor.UserId,
                        "toggle",
                        [
                            new RuleChange(
                                "status",
                                JsonSerializer.SerializeToElement("disabled"),
                                JsonSerializer.SerializeToElement("active")
                            ),
                        ]
                    );
                    job = await PersistAsync(session, active, false, actor, "rule.toggle", ct);
                    created = active;
                }
                return Success(created, validation.Warnings, job);
            },
            cancellationToken
        );
    }

    public async Task<RuleMutationResult> UpdateAsync(
        string idOrCode,
        RuleDraft draft,
        int expectedRevision,
        RuleMutationActor actor,
        CancellationToken cancellationToken
    )
    {
        return await store.ExecuteInTransactionAsync(
            async (session, ct) =>
            {
                var current = await session.FindCurrentForUpdateAsync(idOrCode, ct);
                if (current is null)
                    return Failure("not_found");
                if (IsReadOnly(current))
                    return Failure("system_rule_readonly");
                if (current.Revision != expectedRevision)
                    return Failure("conflict", current);
                var validation = await validator.ValidateAsync(draft, ct);
                if (!validation.IsValid)
                    return Invalid(validation);
                var normalized = validation.Normalized!;
                if (current.Enabled)
                {
                    if (!CanEnable(normalized.ConditionType))
                        return Failure("condition_not_implemented");
                    var types = new[] { current.Draft.ConditionType!, normalized.ConditionType! }
                        .Distinct()
                        .OrderBy(x => x, StringComparer.Ordinal)
                        .ToArray();
                    await session.LockConditionTypesAsync(types, ct);
                    var overlap = await session.FindOverlapAsync(normalized, current.Id, ct);
                    if (overlap is not null)
                        return Failure("rule_overlap", overlap);
                }
                var next = NewSnapshot(
                    current.Id,
                    current.Code,
                    current.Revision + 1,
                    current.Enabled,
                    normalized,
                    current.Refs,
                    actor.UserId,
                    "update",
                    BuildChanges(current.Draft, normalized, current.Enabled)
                );
                var job = await PersistAsync(session, next, false, actor, "rule.update", ct);
                return Success(next, validation.Warnings, job);
            },
            cancellationToken
        );
    }

    public Task<RuleMutationResult> ToggleAsync(
        string idOrCode,
        bool enabled,
        int expectedRevision,
        RuleMutationActor actor,
        CancellationToken cancellationToken
    ) =>
        store.ExecuteInTransactionAsync(
            async (session, ct) =>
            {
                var current = await session.FindCurrentForUpdateAsync(idOrCode, ct);
                if (current is null)
                    return Failure("not_found");
                if (IsReadOnly(current))
                    return Failure("system_rule_readonly");
                if (current.Revision != expectedRevision)
                    return Failure("conflict", current);
                if (current.Enabled == enabled)
                    return new RuleMutationResult(
                        null,
                        "validation",
                        null,
                        new Dictionary<string, string[]>
                        {
                            ["status"] = ["Выберите другой статус."],
                        },
                        [],
                        null
                    );
                if (enabled)
                {
                    if (!CanEnable(current.Draft.ConditionType))
                        return Failure("condition_not_implemented");
                    var validation = await validator.ValidateAsync(current.Draft, ct);
                    if (!validation.IsValid)
                        return Invalid(validation);
                    await session.LockConditionTypesAsync([current.Draft.ConditionType!], ct);
                    var overlap = await session.FindOverlapAsync(current.Draft, current.Id, ct);
                    if (overlap is not null)
                        return Failure("rule_overlap", overlap);
                }
                var before = JsonSerializer.SerializeToElement(
                    current.Enabled ? "active" : "disabled"
                );
                var after = JsonSerializer.SerializeToElement(enabled ? "active" : "disabled");
                var next = NewSnapshot(
                    current.Id,
                    current.Code,
                    current.Revision + 1,
                    enabled,
                    current.Draft,
                    current.Refs,
                    actor.UserId,
                    "toggle",
                    [new RuleChange("status", before, after)]
                );
                var job = await PersistAsync(session, next, false, actor, "rule.toggle", ct);
                return Success(next, [], job);
            },
            cancellationToken
        );

    private async Task<Guid?> PersistAsync(
        IRuleWriteSession session,
        RuleSnapshot snapshot,
        bool isNew,
        RuleMutationActor actor,
        string auditAction,
        CancellationToken ct
    )
    {
        await session.AppendAsync(snapshot, isNew, ct);
        await audit.AppendAsync(
            session,
            new RuleAuditEntry(
                actor.UserId,
                actor.TraceId,
                auditAction,
                snapshot.Code,
                snapshot.Changes
            ),
            ct
        );
        return await scheduler.EnqueueAsync(session, snapshot.Id, snapshot.Revision, ct);
    }

    private RuleSnapshot NewSnapshot(
        Guid id,
        string code,
        int revision,
        bool enabled,
        RuleDraft draft,
        JsonElement refs,
        Guid? actorId,
        string action,
        IReadOnlyList<RuleChange> changes
    ) =>
        new(
            id,
            code,
            "scoring",
            revision,
            enabled,
            draft,
            refs,
            time.GetUtcNow(),
            actorId,
            action,
            changes
        );

    private static bool IsReadOnly(RuleSnapshot rule) =>
        rule.Kind == "system" || rule.Draft.ConditionType == "task_cancelled_by_author";

    private static bool CanEnable(string? conditionType) =>
        RuleCatalog.ConditionTypes.Any(item => item.Id == conditionType && item.Implemented);

    private static RuleMutationResult Failure(string error, RuleSnapshot? current = null) =>
        new(null, error, current, new Dictionary<string, string[]>(), [], null);

    private static RuleMutationResult Invalid(RuleValidationResult result) =>
        new(null, "validation", null, result.Errors, result.Warnings, null);

    private static RuleMutationResult Success(
        RuleSnapshot rule,
        IReadOnlyList<RuleWarning> warnings,
        Guid? job
    ) => new(rule, null, null, new Dictionary<string, string[]>(), warnings, job);

    private static IReadOnlyList<RuleChange> BuildChanges(
        RuleDraft? before,
        RuleDraft after,
        bool enabled
    )
    {
        var oldValues = Fields(before, before is null ? null : enabled);
        var newValues = Fields(after, enabled);
        return newValues
            .Where(item =>
                !oldValues.TryGetValue(item.Key, out var previous)
                || !JsonElement.DeepEquals(previous!.Value, item.Value!.Value)
            )
            .Select(item => new RuleChange(
                item.Key,
                oldValues.GetValueOrDefault(item.Key),
                item.Value
            ))
            .ToArray();
    }

    private static Dictionary<string, JsonElement?> Fields(RuleDraft? draft, bool? enabled)
    {
        if (draft is null)
            return new();
        var options = new JsonSerializerOptions(JsonSerializerDefaults.Web);
        return new Dictionary<string, JsonElement?>
        {
            ["name"] = JsonSerializer.SerializeToElement(draft.Name),
            ["typeId"] = JsonSerializer.SerializeToElement(draft.TypeId),
            ["sourceId"] = JsonSerializer.SerializeToElement(draft.SourceId),
            ["conditionType"] = JsonSerializer.SerializeToElement(draft.ConditionType),
            ["condition.fieldId"] = JsonSerializer.SerializeToElement(draft.Condition?.FieldId),
            ["condition.operator"] = JsonSerializer.SerializeToElement(draft.Condition?.Operator),
            ["condition.threshold"] = JsonSerializer.SerializeToElement(draft.Condition?.Threshold),
            ["condition.unit"] = JsonSerializer.SerializeToElement(draft.Condition?.Unit),
            ["params"] = JsonSerializer.SerializeToElement(draft.Params),
            ["action.kind"] = JsonSerializer.SerializeToElement(draft.Action?.Kind),
            ["action.weightPoints"] = JsonSerializer.SerializeToElement(draft.Action?.WeightPoints),
            ["scope.departmentIds"] = JsonSerializer.SerializeToElement(
                draft.Scope?.DepartmentIds,
                options
            ),
            ["scope.roleIds"] = JsonSerializer.SerializeToElement(draft.Scope?.RoleIds, options),
            ["autoConfirm"] = JsonSerializer.SerializeToElement(draft.AutoConfirm),
            ["severity"] = JsonSerializer.SerializeToElement(draft.Severity),
            ["validFrom"] = JsonSerializer.SerializeToElement(draft.ValidFrom),
            ["validTo"] = JsonSerializer.SerializeToElement(draft.ValidTo),
            ["retroactive"] = JsonSerializer.SerializeToElement(draft.Retroactive),
            ["status"] = JsonSerializer.SerializeToElement(enabled == true ? "active" : "disabled"),
        };
    }
}
