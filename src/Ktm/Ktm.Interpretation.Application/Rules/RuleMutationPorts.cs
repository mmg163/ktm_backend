using System.Text.Json;

namespace Ktm.Interpretation.Application.Rules;

public sealed record RuleChange(string Field, JsonElement? Before, JsonElement? After);

public sealed record RuleSnapshot(
    Guid Id,
    string Code,
    string Kind,
    int Revision,
    bool Enabled,
    RuleDraft Draft,
    JsonElement Refs,
    DateTimeOffset ChangedAt,
    Guid? ChangedBy,
    string ChangeAction,
    IReadOnlyList<RuleChange> Changes
);

public sealed record RuleAuditEntry(
    Guid? ActorId,
    string TraceId,
    string Action,
    string RuleCode,
    IReadOnlyList<RuleChange> Changes
);

public interface IRuleMutationStore
{
    Task<T> ExecuteInTransactionAsync<T>(
        Func<IRuleWriteSession, CancellationToken, Task<T>> action,
        CancellationToken cancellationToken
    );
}

public interface IRuleWriteSession
{
    Task<RuleSnapshot?> FindCurrentForUpdateAsync(
        string idOrCode,
        CancellationToken cancellationToken
    );
    Task<RuleSnapshot?> FindCopySourceAsync(
        Guid ruleId,
        int? revision,
        CancellationToken cancellationToken
    );
    Task LockConditionTypesAsync(
        IReadOnlyCollection<string> conditionTypes,
        CancellationToken cancellationToken
    );
    Task<RuleSnapshot?> FindOverlapAsync(
        RuleDraft candidate,
        Guid? excludeRuleId,
        CancellationToken cancellationToken
    );
    Task<string> NextCodeAsync(CancellationToken cancellationToken);
    Task AppendAsync(RuleSnapshot snapshot, bool isNew, CancellationToken cancellationToken);
}

public interface IRuleAuditWriter
{
    Task AppendAsync(
        IRuleWriteSession session,
        RuleAuditEntry entry,
        CancellationToken cancellationToken
    );
}

public interface IRuleRecalcScheduler
{
    Task<Guid?> EnqueueAsync(
        IRuleWriteSession session,
        Guid ruleId,
        int revision,
        CancellationToken cancellationToken
    );
}
