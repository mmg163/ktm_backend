using System.Text.Json;
using Ktm.DataSaver.IntegrationTests.Postgres;
using Ktm.Interpretation.Application.Rules;
using Ktm.Interpretation.Infrastructure;
using Microsoft.EntityFrameworkCore;
using Xunit;

namespace Ktm.Api.IntegrationTests;

public sealed class RuleSetSourceTests
{
    [Fact]
    public async Task Current_enabled_rules_follow_inclusive_local_dates_and_exclude_system_rules()
    {
        await using var container = DatabaseProvisioner.NewBuilder().Build();
        await container.StartAsync();
        var admin = container.GetConnectionString();
        await DatabaseProvisioner.ProvisionAsync(admin);
        var connection = DatabaseProvisioner.ConnectionFor(admin, "ktm_app", DatabaseProvisioner.AppPassword);
        var options = new DbContextOptionsBuilder<InterpretationDbContext>().UseNpgsql(connection).Options;
        var id = Guid.NewGuid();
        var draft = new RuleDraft("Windowed", "presence", "skud", "late_arrival",
            new RuleCondition("lateMinutes", "gt", 5, "мин"), JsonSerializer.SerializeToElement(new { }),
            new RuleAction("score", 2), false, "low", new RuleScope(["*"], ["*"]),
            new DateOnly(2026, 12, 3), new DateOnly(2026, 12, 4), false);
        var snapshot = new RuleSnapshot(id, "USR-WINDOWED", "scoring", 1, true, draft,
            JsonSerializer.SerializeToElement(new { }), DateTimeOffset.UtcNow, null, "create", []);
        await using (var db = new InterpretationDbContext(options))
        {
            await new RuleMutationStore(db).ExecuteInTransactionAsync(async (session, ct) =>
            {
                await session.AppendAsync(snapshot, true, ct);
                return true;
            }, CancellationToken.None);
        }

        await using (var db = new InterpretationDbContext(options))
        {
            var source = new RuleSetSource(db);
            var before = await source.ReadAsync(new DateOnly(2026, 12, 2), CancellationToken.None);
            var start = await source.ReadAsync(new DateOnly(2026, 12, 3), CancellationToken.None);
            var end = await source.ReadAsync(new DateOnly(2026, 12, 4), CancellationToken.None);
            var after = await source.ReadAsync(new DateOnly(2026, 12, 5), CancellationToken.None);
            Assert.DoesNotContain(before, item => item.Id == id);
            Assert.Contains(start, item => item.Id == id);
            Assert.Contains(end, item => item.Id == id);
            Assert.DoesNotContain(after, item => item.Id == id);
            Assert.DoesNotContain(start, item => item.Kind == "system");
            Assert.Contains(start, item => item.Code == "ALL-02");
            Assert.DoesNotContain(start, item => item.Code == "CV-01");
        }
    }
}
