using Ktm.Interpretation.Application.Rules;
using Microsoft.EntityFrameworkCore;

namespace Ktm.Interpretation.Infrastructure;

public sealed class RuleSetSource(InterpretationDbContext db) : IRuleSetSource
{
    public async Task<IReadOnlyList<RuleSnapshot>> ReadAsync(
        DateOnly localDate,
        CancellationToken cancellationToken
    )
    {
        var supportedTypes = RuleCatalog
            .ConditionTypes.Where(type => type.Implemented)
            .Select(type => type.Id)
            .Append("task_cancelled_by_author")
            .ToArray();
        var rows = await (
            db
                .Rules.AsNoTracking()
                .Join(
                    db.RuleVersions.AsNoTracking(),
                    rule => new { RuleId = rule.Id, Version = rule.CurrentVersion },
                    version => new { version.RuleId, version.Version },
                    (rule, version) => new { rule, version }
                )
                .Where(@t =>
                    @t.rule.Kind == "scoring"
                    && @t.rule.Enabled
                    && @t.version.Enabled
                    && @t.version.ConditionType != null
                    && supportedTypes.Contains(@t.version.ConditionType)
                    && (@t.version.ValidFrom == null || @t.version.ValidFrom <= localDate)
                    && (@t.version.ValidTo == null || @t.version.ValidTo >= localDate)
                )
                .OrderBy(@t => @t.rule.Id)
                .Select(@t => new InterpretationRuleSnapshot(@t.rule, @t.version))
        ).ToArrayAsync(cancellationToken);
        return rows.Select(item => RuleWriteSession.ToSnapshot(item.Rule, item.Version)).ToArray();
    }
}
