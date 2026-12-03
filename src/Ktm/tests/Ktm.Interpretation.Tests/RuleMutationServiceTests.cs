using System.Text.Json;
using Ktm.Interpretation.Application.Rules;
using Xunit;

namespace Ktm.Interpretation.Tests;

public sealed class RuleMutationServiceTests
{
    private static RuleDraft Draft() => new("Опоздание", "presence", "skud", "late_arrival",
        new("lateMinutes", "gt", 5, "мин"), JsonSerializer.Deserialize<JsonElement>("{}"),
        new("score", 2), false, "low", new(["*"], ["*"]), null, null, false);
    private static readonly RuleMutationActor Actor = new(Guid.Parse("aaaaaaaa-aaaa-aaaa-aaaa-aaaaaaaaaaaa"), "trace");

    [Fact]
    public async Task Create_DisabledRule_AppendsVersionAuditAndRecalculation()
    {
        var fixture = new Fixture();
        var result = await fixture.Service.CreateAsync(Draft(), null, false, Actor, CancellationToken.None);
        Assert.True(result.Succeeded);
        Assert.Equal("USR-0001", result.Rule!.Code);
        Assert.Equal(1, result.Rule.Revision);
        Assert.False(result.Rule.Enabled);
        Assert.Equal("create", result.Rule.ChangeAction);
        Assert.Single(fixture.Session.Snapshots);
        Assert.Equal("rule.create", Assert.Single(fixture.Audit.Entries).Action);
        Assert.Equal((result.Rule.Id, 1), Assert.Single(fixture.Scheduler.Jobs));
        Assert.Null(result.RecalcJobId);
    }

    [Fact]
    public async Task Create_Enable_SavesTwoVersionsAndReturnsFinalJob()
    {
        var fixture = new Fixture();
        fixture.Scheduler.JobId = Guid.Parse("dddddddd-dddd-dddd-dddd-dddddddddddd");
        var result = await fixture.Service.CreateAsync(Draft(), null, true, Actor, CancellationToken.None);
        Assert.True(result.Succeeded);
        Assert.Equal(2, result.Rule!.Revision);
        Assert.True(result.Rule.Enabled);
        Assert.Equal(new[] { false, true }, fixture.Session.Snapshots.Select(s => s.Enabled));
        Assert.Equal(new[] { "rule.create", "rule.toggle" }, fixture.Audit.Entries.Select(e => e.Action));
        Assert.Equal(new[] { 1, 2 }, fixture.Scheduler.Jobs.Select(j => j.Revision));
        Assert.Equal(fixture.Scheduler.JobId, result.RecalcJobId);
    }

    [Fact]
    public async Task Create_Overlap_DoesNotAppendOrAudit()
    {
        var fixture = new Fixture();
        fixture.Session.Overlap = Snapshot(Draft(), enabled: true);
        var result = await fixture.Service.CreateAsync(Draft(), null, true, Actor, CancellationToken.None);
        Assert.Equal("rule_overlap", result.Error);
        Assert.Equal(fixture.Session.Overlap, result.Current);
        Assert.Empty(fixture.Session.Snapshots);
        Assert.Empty(fixture.Audit.Entries);
    }

    [Fact]
    public async Task Create_Copy_UsesNewIdentityAndCopiesRefs()
    {
        var fixture = new Fixture();
        var source = Snapshot(Draft(), enabled: false) with { Refs = JsonSerializer.Deserialize<JsonElement>("{\"engineDoc\":\"ALL-12\"}") };
        fixture.Session.CopySource = source;
        var result = await fixture.Service.CreateAsync(Draft() with { Name = "Копия" }, new(source.Id, 1), false, Actor, CancellationToken.None);
        Assert.True(result.Succeeded);
        Assert.NotEqual(source.Id, result.Rule!.Id);
        Assert.Equal("copy", result.Rule.ChangeAction);
        Assert.Equal("ALL-12", result.Rule.Refs.GetProperty("engineDoc").GetString());
        Assert.Equal("Копия", result.Rule.Draft.Name);
        Assert.Equal("rule.create", Assert.Single(fixture.Audit.Entries).Action);
    }

    [Fact]
    public async Task Update_StaleRevision_ReturnsCurrentWithoutWriting()
    {
        var fixture = new Fixture();
        fixture.Session.Current = Snapshot(Draft(), enabled: false) with { Revision = 2 };
        var result = await fixture.Service.UpdateAsync("ALL-05", Draft(), 1, Actor, CancellationToken.None);
        Assert.Equal("conflict", result.Error);
        Assert.Equal(2, result.Current!.Revision);
        Assert.Empty(fixture.Session.Snapshots);
    }

    [Fact]
    public async Task Update_Threshold_RecordsDiffAndKeepsEnabled()
    {
        var fixture = new Fixture();
        fixture.Session.Current = Snapshot(Draft(), enabled: true);
        var updated = Draft() with { Condition = Draft().Condition! with { Threshold = 0 } };
        var result = await fixture.Service.UpdateAsync("ALL-05", updated, 1, Actor, CancellationToken.None);
        Assert.True(result.Succeeded);
        Assert.True(result.Rule!.Enabled);
        Assert.Equal(2, result.Rule.Revision);
        var change = Assert.Single(result.Rule.Changes, c => c.Field == "condition.threshold");
        Assert.Equal(5, change.Before!.Value.GetDecimal());
        Assert.Equal(0, change.After!.Value.GetDecimal());
    }

    [Fact]
    public async Task Toggle_SameStatus_DoesNotCreateRevision()
    {
        var fixture = new Fixture();
        fixture.Session.Current = Snapshot(Draft(), enabled: false);
        var result = await fixture.Service.ToggleAsync("ALL-05", false, 1, Actor, CancellationToken.None);
        Assert.Equal("validation", result.Error);
        Assert.Contains("status", result.Errors.Keys);
        Assert.Empty(fixture.Session.Snapshots);
    }

    [Fact]
    public async Task Toggle_UnsupportedCondition_RejectsActivation()
    {
        var fixture = new Fixture();
        fixture.Session.Current = Snapshot(Draft() with { TypeId = "execution", SourceId = "1c-do", ConditionType = "subtask_incomplete", Condition = null }, enabled: false);
        var result = await fixture.Service.ToggleAsync("ALL-03", true, 1, Actor, CancellationToken.None);
        Assert.Equal("condition_not_implemented", result.Error);
        Assert.Empty(fixture.Session.Snapshots);
    }

    [Fact]
    public async Task Toggle_SystemRule_IsReadOnly()
    {
        var fixture = new Fixture();
        fixture.Session.Current = Snapshot(Draft(), enabled: true) with { Kind = "system" };
        var result = await fixture.Service.ToggleAsync("SYS-01", false, 1, Actor, CancellationToken.None);
        Assert.Equal("system_rule_readonly", result.Error);
        Assert.Empty(fixture.Session.Snapshots);
    }

    [Fact]
    public async Task Create_WhenAuditFails_TransactionRollsBack()
    {
        var fixture = new Fixture();
        fixture.Audit.Fail = true;
        await Assert.ThrowsAsync<InvalidOperationException>(() => fixture.Service.CreateAsync(Draft(), null, true, Actor, CancellationToken.None));
        Assert.Empty(fixture.Session.Snapshots);
        Assert.Empty(fixture.Scheduler.Jobs);
    }

    private static RuleSnapshot Snapshot(RuleDraft draft, bool enabled) =>
        new(Guid.NewGuid(), "ALL-05", "scoring", 1, enabled, draft,
            JsonSerializer.Deserialize<JsonElement>("{}"), DateTimeOffset.UtcNow, Actor.UserId, "seed", []);

    private sealed class Fixture
    {
        public MemorySession Session { get; } = new();
        public AuditWriter Audit { get; } = new();
        public Scheduler Scheduler { get; } = new();
        public RuleMutationService Service => new(new Store(Session), new RuleValidator(new DirectoryLookup()), Audit, Scheduler, TimeProvider.System);
    }

    private sealed class Store(MemorySession session) : IRuleMutationStore
    {
        public async Task<T> ExecuteInTransactionAsync<T>(Func<IRuleWriteSession, CancellationToken, Task<T>> action, CancellationToken ct)
        {
            var saved = session.Snapshots.ToArray();
            try { return await action(session, ct); }
            catch { session.Snapshots.Clear(); session.Snapshots.AddRange(saved); throw; }
        }
    }

    private sealed class MemorySession : IRuleWriteSession
    {
        public List<RuleSnapshot> Snapshots { get; } = [];
        public RuleSnapshot? Current { get; set; }
        public RuleSnapshot? CopySource { get; set; }
        public RuleSnapshot? Overlap { get; set; }
        public Task<RuleSnapshot?> FindCurrentForUpdateAsync(string idOrCode, CancellationToken ct) => Task.FromResult(Current);
        public Task<RuleSnapshot?> FindCopySourceAsync(Guid ruleId, int? revision, CancellationToken ct) => Task.FromResult(CopySource);
        public Task LockConditionTypesAsync(IReadOnlyCollection<string> conditionTypes, CancellationToken ct) => Task.CompletedTask;
        public Task<RuleSnapshot?> FindOverlapAsync(RuleDraft candidate, Guid? excludeRuleId, CancellationToken ct) => Task.FromResult(Overlap);
        public Task<string> NextCodeAsync(CancellationToken ct) => Task.FromResult("USR-0001");
        public Task AppendAsync(RuleSnapshot snapshot, bool isNew, CancellationToken ct) { Snapshots.Add(snapshot); return Task.CompletedTask; }
    }

    private sealed class AuditWriter : IRuleAuditWriter
    {
        public List<RuleAuditEntry> Entries { get; } = [];
        public bool Fail { get; set; }
        public Task AppendAsync(IRuleWriteSession session, RuleAuditEntry entry, CancellationToken ct)
        {
            if (Fail) throw new InvalidOperationException("audit failed");
            Entries.Add(entry);
            return Task.CompletedTask;
        }
    }

    private sealed class Scheduler : IRuleRecalcScheduler
    {
        public List<(Guid RuleId, int Revision)> Jobs { get; } = [];
        public Guid? JobId { get; set; }
        public Task<Guid?> EnqueueAsync(IRuleWriteSession session, Guid ruleId, int revision, CancellationToken ct)
        {
            Jobs.Add((ruleId, revision));
            return Task.FromResult(JobId);
        }
    }

    private sealed class DirectoryLookup : IRuleDirectoryLookup
    {
        public Task<IReadOnlySet<Guid>> ExistingDepartmentIdsAsync(IReadOnlyCollection<Guid> ids, CancellationToken ct) => Task.FromResult<IReadOnlySet<Guid>>(ids.ToHashSet());
        public Task<IReadOnlySet<Guid>> ExistingRoleIdsAsync(IReadOnlyCollection<Guid> ids, CancellationToken ct) => Task.FromResult<IReadOnlySet<Guid>>(ids.ToHashSet());
    }
}
