using System.Text.Json;
using Ktm.Interpretation.Application.Rules;
using Xunit;

namespace Ktm.Interpretation.Tests;

public sealed class RuleSetTests
{
    [Fact]
    public async Task Refresh_publishes_successful_snapshot_and_copies_mutable_collections()
    {
        var departments = new List<string> { "original" };
        var source = new FakeSource { Rules = [Snapshot("first", departments)] };
        var set = new RuleSet();
        await set.RefreshAsync(source, new DateOnly(2026, 12, 3), CancellationToken.None);
        departments[0] = "changed";
        var previous = set.Current;
        Assert.Equal("original", previous[0].Draft.Scope!.DepartmentIds![0]);

        source.Rules = [Snapshot("second", ["another"])];
        await set.RefreshAsync(source, new DateOnly(2026, 12, 4), CancellationToken.None);
        Assert.Equal("second", set.Current[0].Draft.Name);
        Assert.Equal("first", previous[0].Draft.Name);
        Assert.Equal(new DateOnly(2026, 12, 4), source.LastDate);
    }

    [Fact]
    public async Task Failed_refresh_preserves_last_successful_snapshot()
    {
        var source = new FakeSource { Rules = [Snapshot("first", ["*"])] };
        var set = new RuleSet();
        await set.RefreshAsync(source, new DateOnly(2026, 12, 3), CancellationToken.None);
        var previous = set.Current;
        source.Failure = new InvalidOperationException("source unavailable");
        await Assert.ThrowsAsync<InvalidOperationException>(() =>
            set.RefreshAsync(source, new DateOnly(2026, 12, 4), CancellationToken.None));
        Assert.Same(previous, set.Current);
    }

    [Fact]
    public async Task Cancellation_does_not_replace_snapshot()
    {
        var source = new FakeSource { Rules = [Snapshot("first", ["*"])] };
        var set = new RuleSet();
        await set.RefreshAsync(source, new DateOnly(2026, 12, 3), CancellationToken.None);
        var previous = set.Current;
        using var cancellation = new CancellationTokenSource();
        cancellation.Cancel();
        await Assert.ThrowsAnyAsync<OperationCanceledException>(() =>
            set.RefreshAsync(source, new DateOnly(2026, 12, 4), cancellation.Token));
        Assert.Same(previous, set.Current);
    }

    private static RuleSnapshot Snapshot(string name, IReadOnlyList<string> departments)
    {
        var draft = new RuleDraft(name, "presence", "skud", "late_arrival",
            new RuleCondition("lateMinutes", "gt", 5, "мин"), JsonSerializer.SerializeToElement(new { }),
            new RuleAction("score", 2), false, "low", new RuleScope(departments, ["*"]), null, null, false);
        return new RuleSnapshot(Guid.NewGuid(), "ALL-05", "scoring", 1, true, draft,
            JsonSerializer.SerializeToElement(new { }), DateTimeOffset.UtcNow, null, "seed", []);
    }

    private sealed class FakeSource : IRuleSetSource
    {
        public IReadOnlyList<RuleSnapshot> Rules { get; set; } = [];
        public Exception? Failure { get; set; }
        public DateOnly LastDate { get; private set; }

        public Task<IReadOnlyList<RuleSnapshot>> ReadAsync(DateOnly localDate, CancellationToken cancellationToken)
        {
            LastDate = localDate;
            if (Failure is not null) throw Failure;
            return Task.FromResult(Rules);
        }
    }
}
