using System.Data;
using Ktm.Interpretation.Application.Rules;
using Microsoft.EntityFrameworkCore;

namespace Ktm.Interpretation.Infrastructure;

public sealed class RuleMutationStore(InterpretationDbContext db) : IRuleMutationStore
{
    public async Task<T> ExecuteInTransactionAsync<T>(
        Func<IRuleWriteSession, CancellationToken, Task<T>> action,
        CancellationToken cancellationToken
    )
    {
        await using var transaction = await db.Database.BeginTransactionAsync(
            IsolationLevel.ReadCommitted,
            cancellationToken
        );
        var result = await action(new RuleWriteSession(db), cancellationToken);
        await db.SaveChangesAsync(cancellationToken);
        await transaction.CommitAsync(cancellationToken);
        return result;
    }
}
