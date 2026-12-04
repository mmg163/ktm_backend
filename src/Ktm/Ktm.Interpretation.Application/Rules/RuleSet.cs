namespace Ktm.Interpretation.Application.Rules;

public interface IRuleSet
{
    IReadOnlyList<RuleSnapshot> Current { get; }
}

public interface IRuleSetSource
{
    Task<IReadOnlyList<RuleSnapshot>> ReadAsync(
        DateOnly localDate,
        CancellationToken cancellationToken
    );
}

public sealed class RuleSet : IRuleSet
{
    private IReadOnlyList<RuleSnapshot> _current = Array.AsReadOnly(Array.Empty<RuleSnapshot>());

    public IReadOnlyList<RuleSnapshot> Current => Volatile.Read(ref _current);

    public async Task RefreshAsync(
        IRuleSetSource source,
        DateOnly localDate,
        CancellationToken cancellationToken
    )
    {
        var rules = await source.ReadAsync(localDate, cancellationToken);
        cancellationToken.ThrowIfCancellationRequested();
        var snapshots = rules.Select(Freeze).ToArray();
        Volatile.Write(ref _current, Array.AsReadOnly(snapshots));
    }

    private static RuleSnapshot Freeze(RuleSnapshot snapshot)
    {
        var draft = snapshot.Draft;
        var scope = draft.Scope;
        var frozenScope = scope is null
            ? null
            : new RuleScope(
                scope.DepartmentIds is null
                    ? null
                    : Array.AsReadOnly(scope.DepartmentIds.ToArray()),
                scope.RoleIds is null ? null : Array.AsReadOnly(scope.RoleIds.ToArray())
            );
        var changes = Array.AsReadOnly(
            snapshot
                .Changes.Select(change => new RuleChange(
                    change.Field,
                    change.Before?.Clone(),
                    change.After?.Clone()
                ))
                .ToArray()
        );
        return snapshot with
        {
            Draft = draft with { Scope = frozenScope, Params = draft.Params.Clone() },
            Refs = snapshot.Refs.Clone(),
            Changes = changes,
        };
    }
}
