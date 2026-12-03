using Ktm.Interpretation.Application.Rules;
using Microsoft.EntityFrameworkCore;

namespace Ktm.Interpretation.Infrastructure;

public sealed class RuleSetSource(InterpretationDbContext db) : IRuleSetSource
{
    public async Task<IReadOnlyList<RuleSnapshot>> ReadAsync(DateOnly localDate, CancellationToken cancellationToken)
    {
        var supportedTypes = RuleCatalog.ConditionTypes.Where(type => type.Implemented)
            .Select(type => type.Id).Append("task_cancelled_by_author").ToArray();
        var rows = await (from rule in db.Rules.AsNoTracking()
                          join version in db.RuleVersions.AsNoTracking()
                              on new { RuleId = rule.Id, Version = rule.CurrentVersion }
                              equals new { version.RuleId, version.Version }
                          where rule.Kind == "scoring" && rule.Enabled && version.Enabled &&
                                version.ConditionType != null && supportedTypes.Contains(version.ConditionType) &&
                                (version.ValidFrom == null || version.ValidFrom <= localDate) &&
                                (version.ValidTo == null || version.ValidTo >= localDate)
                          orderby rule.Id
                          select new InterpretationRuleSnapshot(rule, version)).ToArrayAsync(cancellationToken);
        return rows.Select(item => RuleWriteSession.ToSnapshot(item.Rule, item.Version)).ToArray();
    }
}
