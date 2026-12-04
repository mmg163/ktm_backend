using System.Text.Json;
using Ktm.Interpretation.Application.Rules;
using Microsoft.EntityFrameworkCore;

namespace Ktm.Interpretation.Infrastructure;

public sealed class RuleWriteSession(InterpretationDbContext db) : IRuleWriteSession
{
    private static readonly JsonSerializerOptions JsonOptions = new(JsonSerializerDefaults.Web);
    public InterpretationDbContext Context { get; } = db;

    public async Task<RuleSnapshot?> FindCurrentForUpdateAsync(
        string idOrCode,
        CancellationToken cancellationToken
    )
    {
        InterpretationRuleEntity? rule;
        if (Guid.TryParse(idOrCode, out var id))
            rule = await Context
                .Rules.FromSqlInterpolated(
                    $"SELECT * FROM ktm.interpretation_rules WHERE id = {id} FOR UPDATE"
                )
                .SingleOrDefaultAsync(cancellationToken);
        else
            rule = await Context
                .Rules.FromSqlInterpolated(
                    $"SELECT * FROM ktm.interpretation_rules WHERE code = {idOrCode} FOR UPDATE"
                )
                .SingleOrDefaultAsync(cancellationToken);

        if (rule is null)
            return null;
        var version = await Context
            .RuleVersions.AsNoTracking()
            .SingleAsync(
                item => item.RuleId == rule.Id && item.Version == rule.CurrentVersion,
                cancellationToken
            );
        return ToSnapshot(rule, version);
    }

    public async Task<RuleSnapshot?> FindCopySourceAsync(
        Guid ruleId,
        int? revision,
        CancellationToken cancellationToken
    )
    {
        var rule = await Context
            .Rules.AsNoTracking()
            .SingleOrDefaultAsync(item => item.Id == ruleId, cancellationToken);
        if (rule is null)
            return null;
        var version = await Context
            .RuleVersions.AsNoTracking()
            .SingleOrDefaultAsync(
                item => item.RuleId == ruleId && item.Version == (revision ?? rule.CurrentVersion),
                cancellationToken
            );
        return version is null ? null : ToSnapshot(rule, version);
    }

    public async Task LockConditionTypesAsync(
        IReadOnlyCollection<string> conditionTypes,
        CancellationToken cancellationToken
    )
    {
        foreach (
            var type in conditionTypes
                .Distinct(StringComparer.Ordinal)
                .Order(StringComparer.Ordinal)
        )
            await Context.Database.ExecuteSqlInterpolatedAsync(
                $"SELECT pg_advisory_xact_lock(hashtextextended({type}, 1263813453))",
                cancellationToken
            );
    }

    public async Task<RuleSnapshot?> FindOverlapAsync(
        RuleDraft candidate,
        Guid? excludeRuleId,
        CancellationToken cancellationToken
    )
    {
        var departments = candidate.Scope!.DepartmentIds!;
        var roles = candidate.Scope.RoleIds!;
        var specificity = RuleSpecificity.Get(candidate.Scope);
        var allDepartments = (specificity & 1) == 0;
        var allRoles = (specificity & 2) == 0;
        var departmentIds = allDepartments
            ? Array.Empty<Guid>()
            : departments.Select(Guid.Parse).ToArray();
        var roleIds = allRoles ? Array.Empty<string>() : roles.ToArray();
        var from = candidate.ValidFrom ?? DateOnly.MinValue;
        var to = candidate.ValidTo ?? DateOnly.MaxValue;
        var type = candidate.ConditionType!;
        var excluded = excludeRuleId ?? Guid.Empty;
        var ids = await Context
            .Database.SqlQuery<Guid>(
                $"""
                SELECT r.id AS "Value"
                FROM ktm.interpretation_rules r
                JOIN ktm.interpretation_rule_versions v ON v.rule_id = r.id AND v.version = r.current_version
                WHERE r.kind = 'scoring' AND r.enabled AND v.enabled AND r.id <> {excluded}
                  AND v.condition_type = {type}
                  AND (v.valid_to IS NULL OR v.valid_to >= {from})
                  AND (v.valid_from IS NULL OR v.valid_from <= {to})
                  AND (v.scope_role_ids = '["*"]'::jsonb) = {allRoles}
                  AND (v.scope_department_ids = '["*"]'::jsonb) = {allDepartments}
                  AND ({allRoles} OR v.scope_role_ids ?| {roleIds})
                  AND ({allDepartments} OR EXISTS (
                        SELECT 1 FROM ktm.departments stored
                        JOIN ktm.departments candidate ON candidate.id = ANY ({departmentIds})
                        WHERE v.scope_department_ids ? stored.id::text
                          AND (stored.path LIKE candidate.path || '%' OR candidate.path LIKE stored.path || '%')
                      ))
                ORDER BY r.id LIMIT 1
                """
            )
            .ToArrayAsync(cancellationToken);
        return ids.Length == 0 ? null : await FindCopySourceAsync(ids[0], null, cancellationToken);
    }

    public Task<string> NextCodeAsync(CancellationToken cancellationToken) =>
        new InterpretationRuleRepository(Context).NextCodeAsync(cancellationToken);

    public async Task AppendAsync(
        RuleSnapshot snapshot,
        bool isNew,
        CancellationToken cancellationToken
    )
    {
        InterpretationRuleEntity rule;
        if (isNew)
        {
            rule = new InterpretationRuleEntity
            {
                Id = snapshot.Id,
                Code = snapshot.Code,
                Kind = snapshot.Kind,
                CreatedAt = ToDatabaseTime(snapshot.ChangedAt),
                CreatedBy = snapshot.ChangedBy,
            };
            Context.Rules.Add(rule);
        }
        else
        {
            rule = await Context.Rules.SingleAsync(
                item => item.Id == snapshot.Id,
                cancellationToken
            );
        }
        rule.CurrentVersion = snapshot.Revision;
        rule.Enabled = snapshot.Enabled;
        Context.RuleVersions.Add(ToEntity(snapshot));
        await Context.SaveChangesAsync(cancellationToken);
    }

    private static InterpretationRuleVersionEntity ToEntity(RuleSnapshot snapshot)
    {
        var draft = snapshot.Draft;
        return new InterpretationRuleVersionEntity
        {
            RuleId = snapshot.Id,
            Version = snapshot.Revision,
            Name = draft.Name!,
            Category = draft.TypeId,
            Source = draft.SourceId,
            ConditionType = draft.ConditionType,
            Condition = draft.Condition is null
                ? null
                : JsonSerializer.Serialize(draft.Condition, JsonOptions),
            Params = draft.Params.GetRawText(),
            ActionKind = draft.Action!.Kind!,
            WeightPoints = draft.Action.WeightPoints,
            AutoConfirm = draft.AutoConfirm,
            Severity = draft.Severity!,
            ScopeDepartmentIds = JsonSerializer.Serialize(draft.Scope!.DepartmentIds, JsonOptions),
            ScopeRoleIds = JsonSerializer.Serialize(draft.Scope.RoleIds, JsonOptions),
            ValidFrom = draft.ValidFrom,
            ValidTo = draft.ValidTo,
            Retroactive = draft.Retroactive,
            Refs = snapshot.Refs.GetRawText(),
            Enabled = snapshot.Enabled,
            ChangeAction = snapshot.ChangeAction,
            Changes = JsonSerializer.Serialize(snapshot.Changes, JsonOptions),
            ChangedBy = snapshot.ChangedBy,
            ChangedAt = ToDatabaseTime(snapshot.ChangedAt),
        };
    }

    internal static RuleSnapshot ToSnapshot(
        InterpretationRuleEntity rule,
        InterpretationRuleVersionEntity version
    )
    {
        var condition = version.Condition is null
            ? null
            : JsonSerializer.Deserialize<RuleCondition>(version.Condition, JsonOptions);
        var draft = new RuleDraft(
            version.Name,
            version.Category,
            version.Source,
            version.ConditionType,
            condition,
            JsonSerializer.Deserialize<JsonElement>(version.Params),
            new RuleAction(version.ActionKind, version.WeightPoints),
            version.AutoConfirm,
            version.Severity,
            new RuleScope(
                JsonSerializer.Deserialize<string[]>(version.ScopeDepartmentIds, JsonOptions),
                JsonSerializer.Deserialize<string[]>(version.ScopeRoleIds, JsonOptions)
            ),
            version.ValidFrom,
            version.ValidTo,
            version.Retroactive
        );
        return new RuleSnapshot(
            rule.Id,
            rule.Code,
            rule.Kind,
            version.Version,
            version.Enabled,
            draft,
            JsonSerializer.Deserialize<JsonElement>(version.Refs),
            new DateTimeOffset(DateTime.SpecifyKind(version.ChangedAt, DateTimeKind.Utc)),
            version.ChangedBy,
            version.ChangeAction,
            JsonSerializer.Deserialize<RuleChange[]>(version.Changes, JsonOptions) ?? []
        );
    }

    private static DateTime ToDatabaseTime(DateTimeOffset value) =>
        DateTime.SpecifyKind(value.UtcDateTime, DateTimeKind.Unspecified);
}
