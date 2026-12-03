using System.Text.Json;
using Ktm.DataSaver.IntegrationTests.Postgres;
using Ktm.Interpretation.Application.Rules;
using Ktm.Interpretation.Infrastructure;
using Microsoft.EntityFrameworkCore;
using Npgsql;
using Xunit;

namespace Ktm.Api.IntegrationTests;

public sealed class RulesConcurrencyTests
{
    [Fact]
    public async Task Parallel_activation_of_overlapping_rules_commits_only_one()
    {
        await using var container = DatabaseProvisioner.NewBuilder().Build();
        await container.StartAsync();
        var admin = container.GetConnectionString();
        await DatabaseProvisioner.ProvisionAsync(admin);
        var options = Options(admin);
        var draft = Draft(["*"], [Guid.NewGuid().ToString()]);
        var first = Snapshot(Guid.NewGuid(), "USR-CONCURRENCY-1", draft);
        var second = Snapshot(Guid.NewGuid(), "USR-CONCURRENCY-2", draft);
        await InsertAsync(options, first);
        await InsertAsync(options, second);

        var ready = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var readers = 0;
        async Task<bool> ActivateAsync(RuleSnapshot snapshot)
        {
            await using var db = new InterpretationDbContext(options);
            return await new RuleMutationStore(db).ExecuteInTransactionAsync(async (session, ct) =>
            {
                var current = await session.FindCurrentForUpdateAsync(snapshot.Id.ToString(), ct);
                Assert.NotNull(current);
                if (Interlocked.Increment(ref readers) == 2) ready.SetResult();
                await ready.Task.WaitAsync(ct);
                await session.LockConditionTypesAsync(["late_arrival"], ct);
                if (await session.FindOverlapAsync(current.Draft, current.Id, ct) is not null) return false;
                await session.AppendAsync(current with { Revision = 2, Enabled = true, ChangeAction = "toggle" }, false, ct);
                return true;
            }, CancellationToken.None);
        }

        var results = await Task.WhenAll(ActivateAsync(first), ActivateAsync(second));
        Assert.Single(results, success => success);
        await using var verify = new InterpretationDbContext(options);
        Assert.Equal(1, await verify.Rules.CountAsync(rule => (rule.Id == first.Id || rule.Id == second.Id) && rule.Enabled));
    }

    [Fact]
    public async Task Parallel_mutations_observe_serialized_current_revision()
    {
        await using var container = DatabaseProvisioner.NewBuilder().Build();
        await container.StartAsync();
        var admin = container.GetConnectionString();
        await DatabaseProvisioner.ProvisionAsync(admin);
        var options = Options(admin);
        var snapshot = Snapshot(Guid.NewGuid(), "USR-CONCURRENCY-3", Draft(["*"], ["*"]));
        await InsertAsync(options, snapshot);

        async Task<bool> UpdateAsync()
        {
            await using var db = new InterpretationDbContext(options);
            return await new RuleMutationStore(db).ExecuteInTransactionAsync(async (session, ct) =>
            {
                var current = await session.FindCurrentForUpdateAsync(snapshot.Id.ToString(), ct);
                Assert.NotNull(current);
                if (current.Revision != 1) return false;
                await session.AppendAsync(current with { Revision = 2, ChangeAction = "update" }, false, ct);
                return true;
            }, CancellationToken.None);
        }

        var results = await Task.WhenAll(UpdateAsync(), UpdateAsync());
        Assert.Single(results, success => success);
        await using var verify = new InterpretationDbContext(options);
        Assert.Equal(2, (await verify.Rules.SingleAsync(item => item.Id == snapshot.Id)).CurrentVersion);
    }

    [Fact]
    public async Task Overlap_uses_roles_department_ancestry_specificity_and_inclusive_dates()
    {
        await using var container = DatabaseProvisioner.NewBuilder().Build();
        await container.StartAsync();
        var admin = container.GetConnectionString();
        await DatabaseProvisioner.ProvisionAsync(admin);
        var root = Guid.NewGuid();
        var child = Guid.NewGuid();
        var other = Guid.NewGuid();
        var role = Guid.NewGuid();
        await using (var connection = new NpgsqlConnection(admin))
        {
            await connection.OpenAsync();
            await using var command = new NpgsqlCommand("""
                INSERT INTO ktm.departments (id, name, path, depth) VALUES
                    (@root, 'Overlap root', '/1/', 0), (@child, 'Overlap child', '/1/2/', 1),
                    (@other, 'Other', '/3/', 0);
                """, connection);
            command.Parameters.AddWithValue("root", root);
            command.Parameters.AddWithValue("child", child);
            command.Parameters.AddWithValue("other", other);
            await command.ExecuteNonQueryAsync();
        }

        var options = Options(admin);
        var storedDraft = Draft([root.ToString()], [role.ToString()]) with
        {
            ValidFrom = new DateOnly(2026, 12, 1), ValidTo = new DateOnly(2026, 12, 3)
        };
        var stored = Snapshot(Guid.NewGuid(), "USR-OVERLAP", storedDraft) with { Enabled = true };
        await InsertAsync(options, stored);
        await using var db = new InterpretationDbContext(options);
        await new RuleMutationStore(db).ExecuteInTransactionAsync(async (session, ct) =>
        {
            await session.LockConditionTypesAsync(["late_arrival"], ct);
            var candidate = Draft([child.ToString()], [role.ToString()]) with
            {
                ValidFrom = new DateOnly(2026, 12, 3), ValidTo = new DateOnly(2026, 12, 5)
            };
            Assert.Equal(stored.Id, (await session.FindOverlapAsync(candidate, null, ct))?.Id);
            Assert.Null(await session.FindOverlapAsync(candidate with { ValidFrom = new DateOnly(2026, 12, 4) }, null, ct));
            Assert.Null(await session.FindOverlapAsync(candidate with { Scope = new RuleScope([other.ToString()], [role.ToString()]) }, null, ct));
            Assert.Null(await session.FindOverlapAsync(candidate with { Scope = new RuleScope([child.ToString()], ["*"]) }, null, ct));
            Assert.Null(await session.FindOverlapAsync(candidate with { Scope = new RuleScope([child.ToString()], [Guid.NewGuid().ToString()]) }, null, ct));
            Assert.Null(await session.FindOverlapAsync(candidate, stored.Id, ct));
            return true;
        }, CancellationToken.None);
    }

    private static DbContextOptions<InterpretationDbContext> Options(string admin) =>
        new DbContextOptionsBuilder<InterpretationDbContext>()
            .UseNpgsql(DatabaseProvisioner.ConnectionFor(admin, "ktm_app", DatabaseProvisioner.AppPassword)).Options;

    private static async Task InsertAsync(DbContextOptions<InterpretationDbContext> options, RuleSnapshot snapshot)
    {
        await using var db = new InterpretationDbContext(options);
        await new RuleMutationStore(db).ExecuteInTransactionAsync(async (session, ct) =>
        {
            await session.AppendAsync(snapshot, true, ct);
            return true;
        }, CancellationToken.None);
    }

    private static RuleDraft Draft(string[] departments, string[] roles) => new(
        "Rule", "presence", "skud", "late_arrival", new RuleCondition("lateMinutes", "gt", 5, "мин"),
        JsonSerializer.SerializeToElement(new { shift = new { mode = "schedule" }, category = "auto" }),
        new RuleAction("score", 2), false, "low", new RuleScope(departments, roles), null, null, false);

    private static RuleSnapshot Snapshot(Guid id, string code, RuleDraft draft) => new(
        id, code, "scoring", 1, false, draft, JsonSerializer.SerializeToElement(new { }),
        DateTimeOffset.UtcNow, null, "create", []);
}
