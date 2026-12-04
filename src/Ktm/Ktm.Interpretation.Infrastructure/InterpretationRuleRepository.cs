using System.Diagnostics.CodeAnalysis;
using System.Globalization;
using Microsoft.EntityFrameworkCore;

namespace Ktm.Interpretation.Infrastructure;

public sealed record InterpretationRuleSnapshot
{
    public required InterpretationRuleEntity Rule { get; init; }
    public required InterpretationRuleVersionEntity Version { get; init; }

    public InterpretationRuleSnapshot() { }

    [SetsRequiredMembers]
    public InterpretationRuleSnapshot(
        InterpretationRuleEntity rule,
        InterpretationRuleVersionEntity version
    )
    {
        Rule = rule;
        Version = version;
    }
}

public sealed class InterpretationRuleRepository(InterpretationDbContext db)
{
    public IQueryable<InterpretationRuleSnapshot> CurrentVersions() =>
        db
            .Rules.AsNoTracking()
            .Join(
                db.RuleVersions.AsNoTracking(),
                rule => new { RuleId = rule.Id, Version = rule.CurrentVersion },
                version => new { version.RuleId, version.Version },
                (rule, version) => new InterpretationRuleSnapshot { Rule = rule, Version = version }
            );

    public IQueryable<InterpretationRuleVersionEntity> Versions(Guid ruleId) =>
        db.RuleVersions.AsNoTracking().Where(version => version.RuleId == ruleId);

    public Task<InterpretationRuleVersionEntity?> FindVersionAsync(
        Guid ruleId,
        int version,
        CancellationToken cancellationToken
    ) => Versions(ruleId).SingleOrDefaultAsync(item => item.Version == version, cancellationToken);

    public async Task<string> NextCodeAsync(CancellationToken cancellationToken)
    {
        var value = await db
            .Database.SqlQueryRaw<long>(
                "SELECT nextval('ktm.interpretation_rule_code_seq') AS \"Value\""
            )
            .SingleAsync(cancellationToken);
        return "USR-" + value.ToString("D4", CultureInfo.InvariantCulture);
    }
}
