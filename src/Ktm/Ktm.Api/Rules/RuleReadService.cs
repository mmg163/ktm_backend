using System.Text.Json;
using Ktm.Directory.Infrastructure;
using Ktm.Identity.Infrastructure;
using Ktm.Interpretation.Application.Rules;
using Ktm.Interpretation.Infrastructure;
using Ktm.Shared;
using Microsoft.EntityFrameworkCore;

namespace Ktm.Api.Rules;

internal sealed record RulePage(IReadOnlyList<RuleResponse> Items, int Total, int Page, int PageSize);
internal sealed record RuleHistoryEntry(string Id, Guid RuleId, int Revision, string? Actor,
    DateTime At, string Action, JsonElement Changes);
internal sealed record RuleHistoryPage(IReadOnlyList<RuleHistoryEntry> Items, int Total, int Page, int PageSize);
internal sealed record RuleCatalogDepartment(Guid Id, string Label, Guid? ParentId);
internal sealed record RuleCatalogRole(Guid Id, string Label);
internal sealed record SystemRule(string Code, string Name, string Description);

internal sealed class RuleReadService(InterpretationDbContext db, InterpretationRuleRepository repository,
    DirectoryDbContext directory, IdentityDbContext identity)
{
    private IQueryable<Guid> VisibleIds(IAccessScope scope)
    {
        var all = scope.Kind == ScopeKind.All;
        var paths = scope.DepartmentPaths?.ToArray() ?? [];
        return db.Database.SqlQuery<Guid>($"""
            SELECT r.id AS "Value"
            FROM ktm.interpretation_rules r
            JOIN ktm.interpretation_rule_versions v ON v.rule_id = r.id AND v.version = r.current_version
            WHERE {all} OR (cardinality({paths}) > 0 AND (
                v.scope_department_ids @> '["*"]'::jsonb OR EXISTS (
                    SELECT 1 FROM jsonb_array_elements_text(v.scope_department_ids) item(value)
                    JOIN ktm.departments d ON d.id::text = item.value
                    WHERE EXISTS (SELECT 1 FROM unnest({paths}) root(path)
                        WHERE d.path LIKE root.path || '%' OR root.path LIKE d.path || '%')
                )))
            """);
    }

    private IQueryable<int> SafeVersions(Guid ruleId, IAccessScope scope)
    {
        var all = scope.Kind == ScopeKind.All;
        var paths = scope.DepartmentPaths?.ToArray() ?? [];
        return db.Database.SqlQuery<int>($"""
            SELECT v.version AS "Value"
            FROM ktm.interpretation_rule_versions v
            LEFT JOIN ktm.interpretation_rule_versions previous
                ON previous.rule_id = v.rule_id AND previous.version = v.version - 1
            WHERE v.rule_id = {ruleId} AND ({all} OR (
                cardinality({paths}) > 0
                AND NOT EXISTS (
                    SELECT 1 FROM jsonb_array_elements_text(v.scope_department_ids) item(value)
                    WHERE item.value = '*' OR NOT EXISTS (
                        SELECT 1 FROM ktm.departments d WHERE d.id::text = item.value
                        AND EXISTS (SELECT 1 FROM unnest({paths}) root(path) WHERE d.path LIKE root.path || '%')))
                AND (previous.rule_id IS NULL OR NOT EXISTS (
                    SELECT 1 FROM jsonb_array_elements_text(previous.scope_department_ids) item(value)
                    WHERE item.value = '*' OR NOT EXISTS (
                        SELECT 1 FROM ktm.departments d WHERE d.id::text = item.value
                        AND EXISTS (SELECT 1 FROM unnest({paths}) root(path) WHERE d.path LIKE root.path || '%'))))
                AND NOT EXISTS (
                    SELECT 1 FROM jsonb_array_elements(v.changes) change
                    WHERE change->>'field' = 'scope.departmentIds' AND EXISTS (
                        SELECT 1 FROM jsonb_array_elements_text(
                            CASE WHEN jsonb_typeof(change->'before') = 'array' THEN change->'before' ELSE '[]'::jsonb END ||
                            CASE WHEN jsonb_typeof(change->'after') = 'array' THEN change->'after' ELSE '[]'::jsonb END
                        ) item(value)
                        WHERE item.value = '*' OR NOT EXISTS (
                            SELECT 1 FROM ktm.departments d WHERE d.id::text = item.value
                            AND EXISTS (SELECT 1 FROM unnest({paths}) root(path) WHERE d.path LIKE root.path || '%'))))
            ))
            """);
    }

    internal async Task<RulePage> ListAsync(IAccessScope scope, string? status, string? source,
        string? category, string? text, int page, int pageSize, CancellationToken ct)
    {
        var visibleIds = VisibleIds(scope);
        var query = from rule in db.Rules.AsNoTracking().Where(rule => visibleIds.Contains(rule.Id))
                    join version in db.RuleVersions.AsNoTracking()
                        on new { RuleId = rule.Id, Version = rule.CurrentVersion }
                        equals new { version.RuleId, version.Version }
                    select new { Rule = rule, Version = version };
        if (status is not null) query = query.Where(item => item.Version.Enabled == (status == "active"));
        if (source is not null) query = query.Where(item => item.Version.Source == source);
        if (category is not null) query = query.Where(item => item.Version.Category == category);
        if (!string.IsNullOrWhiteSpace(text))
        {
            var escaped = text.Trim().Replace("\\", "\\\\", StringComparison.Ordinal)
                .Replace("%", "\\%", StringComparison.Ordinal).Replace("_", "\\_", StringComparison.Ordinal);
            var pattern = "%" + escaped + "%";
            query = query.Where(item => EF.Functions.ILike(item.Version.Name, pattern, "\\") ||
                EF.Functions.ILike(item.Rule.Code, pattern, "\\"));
        }
        var total = await query.CountAsync(ct);
        var rows = await query.OrderBy(item => item.Version.Name).ThenBy(item => item.Rule.Id)
            .Skip((page - 1) * pageSize).Take(pageSize).ToArrayAsync(ct);
        var snapshots = rows.Select(item => new InterpretationRuleSnapshot(item.Rule, item.Version)).ToArray();
        return new RulePage(await MapAsync(snapshots, scope, ct), total, page, pageSize);
    }

    internal async Task<RuleResponse?> GetAsync(IAccessScope scope, string id, int? version, CancellationToken ct)
    {
        var ruleId = Guid.TryParse(id, out var guid) ? guid : Guid.Empty;
        var visibleIds = VisibleIds(scope);
        var currentRow = await (from rule in db.Rules.AsNoTracking().Where(rule => visibleIds.Contains(rule.Id))
                                join snapshot in db.RuleVersions.AsNoTracking()
                                    on new { RuleId = rule.Id, Version = rule.CurrentVersion }
                                    equals new { snapshot.RuleId, snapshot.Version }
                                select new { Rule = rule, Version = snapshot })
            .SingleOrDefaultAsync(item => item.Rule.Id == ruleId || item.Rule.Code == id, ct);
        if (currentRow is null) return null;
        var current = new InterpretationRuleSnapshot(currentRow.Rule, currentRow.Version);
        if (version is not null)
        {
            var safeVersions = SafeVersions(current.Rule.Id, scope);
            var row = await repository.Versions(current.Rule.Id)
                .Where(item => safeVersions.Contains(item.Version))
                .SingleOrDefaultAsync(item => item.Version == version, ct);
            if (row is null) return null;
            current = new InterpretationRuleSnapshot(current.Rule, row);
        }
        return (await MapAsync([current], scope, ct))[0];
    }

    internal async Task<RuleHistoryPage?> HistoryAsync(IAccessScope scope, string id, int page, int pageSize, CancellationToken ct)
    {
        var ruleId = Guid.TryParse(id, out var guid) ? guid : Guid.Empty;
        var visibleIds = VisibleIds(scope);
        var head = await db.Rules.AsNoTracking().Where(rule => visibleIds.Contains(rule.Id))
            .SingleOrDefaultAsync(rule => rule.Id == ruleId || rule.Code == id, ct);
        if (head is null) return null;
        var safeVersions = SafeVersions(head.Id, scope);
        var query = repository.Versions(head.Id).Where(item => safeVersions.Contains(item.Version));
        var total = await query.CountAsync(ct);
        var rows = await query.OrderByDescending(item => item.Version).Skip((page - 1) * pageSize).Take(pageSize).ToArrayAsync(ct);
        var actors = await ActorNamesAsync(rows.Select(row => row.ChangedBy), ct);
        var items = rows.Select(row => new RuleHistoryEntry($"{row.RuleId}:{row.Version}", row.RuleId, row.Version,
            row.ChangedBy is { } actor && actors.TryGetValue(actor, out var name) ? name : null,
            DateTime.SpecifyKind(row.ChangedAt, DateTimeKind.Utc), row.ChangeAction,
            JsonSerializer.Deserialize<JsonElement>(row.Changes))).ToArray();
        return new RuleHistoryPage(items, total, page, pageSize);
    }

    internal async Task<object> CatalogAsync(IAccessScope scope, CancellationToken ct)
    {
        var departments = await VisibleDepartmentsAsync(scope, ct);
        var ids = departments.Select(item => item.Id).ToHashSet();
        var roles = await directory.JobRoles.AsNoTracking().OrderBy(role => role.Name).ThenBy(role => role.Id)
            .Select(role => new RuleCatalogRole(role.Id, role.Name)).ToArrayAsync(ct);
        var system = await (from rule in db.Rules.AsNoTracking().Where(rule => rule.Kind == "system")
                            join version in db.RuleVersions.AsNoTracking()
                                on new { RuleId = rule.Id, Version = rule.CurrentVersion }
                                equals new { version.RuleId, version.Version }
                            orderby rule.Code
                            select new { Rule = rule, Version = version }).ToArrayAsync(ct);
        return new
        {
            types = RuleCatalog.Types, sources = RuleCatalog.Sources, operators = RuleCatalog.Operators,
            actions = RuleCatalog.Actions, severities = RuleCatalog.Severities,
            departments = departments.Select(item => new RuleCatalogDepartment(item.Id, item.Name,
                item.ParentId is { } parent && ids.Contains(parent) ? parent : null)).ToArray(),
            roles, paramSchemas = RuleCatalog.ParamSchemas,
            systemRules = system.Select(item => new SystemRule(item.Rule.Code, item.Version.Name,
                JsonSerializer.Deserialize<JsonElement>(item.Version.Refs).GetProperty("description").GetString() ?? "")).ToArray(),
            projectRules = RuleCatalog.ProjectRules, limits = new { nameMax = 120 }
        };
    }

    private async Task<RuleResponse[]> MapAsync(InterpretationRuleSnapshot[] snapshots, IAccessScope scope, CancellationToken ct)
    {
        var names = await ActorNamesAsync(snapshots.Select(item => item.Version.ChangedBy), ct);
        var visible = scope.Kind == ScopeKind.All ? [] : await VisibleDepartmentsAsync(scope, ct);
        var targetIds = snapshots.SelectMany(item => JsonSerializer.Deserialize<string[]>(item.Version.ScopeDepartmentIds)!)
            .Select(value => Guid.TryParse(value, out var id) ? id : Guid.Empty).Where(id => id != Guid.Empty).Distinct().ToArray();
        var targets = scope.Kind == ScopeKind.All ? [] : await directory.Departments.AsNoTracking()
            .Where(item => targetIds.Contains(item.Id)).ToArrayAsync(ct);
        return snapshots.Select(item =>
        {
            var original = JsonSerializer.Deserialize<string[]>(item.Version.ScopeDepartmentIds)!;
            string[]? projected = null;
            if (scope.Kind != ScopeKind.All)
            {
                var ids = original.ToHashSet(StringComparer.OrdinalIgnoreCase);
                projected = visible.Where(department => ids.Contains(department.Id.ToString()) ||
                    scope.DepartmentIds.Contains(department.Id) && (ids.Contains("*") || targets.Any(target =>
                        ids.Contains(target.Id.ToString()) && department.Path.StartsWith(target.Path, StringComparison.Ordinal))))
                    .Select(department => department.Id.ToString()).Distinct(StringComparer.OrdinalIgnoreCase).ToArray();
            }
            var actor = item.Version.ChangedBy is { } actorId && names.TryGetValue(actorId, out var name)
                ? new RuleActorResponse(actorId, name) : null;
            return RuleResponseMapper.FromSnapshot(item, projected, actor);
        }).ToArray();
    }

    private Task<DepartmentEntity[]> VisibleDepartmentsAsync(IAccessScope scope, CancellationToken ct)
    {
        var all = scope.Kind == ScopeKind.All;
        var prefixes = scope.DepartmentPaths?.Select(path => path + "%").ToArray() ?? [];
        return directory.Departments.AsNoTracking().Where(department => all || prefixes.Any(pattern => EF.Functions.Like(department.Path, pattern)))
            .OrderBy(department => department.Path).ToArrayAsync(ct);
    }

    private async Task<Dictionary<Guid, string>> ActorNamesAsync(IEnumerable<Guid?> candidates, CancellationToken ct)
    {
        var ids = candidates.Where(id => id.HasValue).Select(id => id!.Value).Distinct().ToArray();
        return await identity.Users.AsNoTracking().Where(user => ids.Contains(user.Id))
            .ToDictionaryAsync(user => user.Id, user => user.DisplayName, ct);
    }
}
