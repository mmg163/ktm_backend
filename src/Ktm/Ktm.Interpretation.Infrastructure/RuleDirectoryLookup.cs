using Ktm.Interpretation.Application.Rules;
using Microsoft.EntityFrameworkCore;

namespace Ktm.Interpretation.Infrastructure;

public sealed class RuleDirectoryLookup(InterpretationDbContext db) : IRuleDirectoryLookup
{
    public async Task<IReadOnlySet<Guid>> ExistingDepartmentIdsAsync(
        IReadOnlyCollection<Guid> ids,
        CancellationToken cancellationToken
    )
    {
        if (ids.Count == 0)
            return new HashSet<Guid>();

        var values = ids.ToArray();
        var found = await db
            .Database.SqlQuery<Guid>(
                $"""
                SELECT id AS "Value" FROM ktm.departments WHERE id = ANY ({values})
                """
            )
            .ToArrayAsync(cancellationToken);
        return found.ToHashSet();
    }

    public async Task<IReadOnlySet<Guid>> ExistingRoleIdsAsync(
        IReadOnlyCollection<Guid> ids,
        CancellationToken cancellationToken
    )
    {
        if (ids.Count == 0)
            return new HashSet<Guid>();

        var values = ids.ToArray();
        var found = await db
            .Database.SqlQuery<Guid>(
                $"""
                SELECT id AS "Value" FROM ktm.job_roles WHERE id = ANY ({values})
                """
            )
            .ToArrayAsync(cancellationToken);
        return found.ToHashSet();
    }
}
