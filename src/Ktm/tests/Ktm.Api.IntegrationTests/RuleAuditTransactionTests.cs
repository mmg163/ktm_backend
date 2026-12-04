using System.Text.Json;
using Ktm.Api.Rules;
using Ktm.DataSaver.IntegrationTests.Postgres;
using Ktm.Interpretation.Application.Rules;
using Ktm.Interpretation.Infrastructure;
using Microsoft.EntityFrameworkCore;
using Npgsql;
using Xunit;

namespace Ktm.Api.IntegrationTests;

public sealed class RuleAuditTransactionTests
{
    [Fact]
    public async Task Audit_and_rule_changes_commit_together_and_rollback_together()
    {
        await using var container = DatabaseProvisioner.NewBuilder().Build();
        await container.StartAsync();
        var admin = container.GetConnectionString();
        await DatabaseProvisioner.ProvisionAsync(admin);
        var app = DatabaseProvisioner.ConnectionFor(admin, "ktm_app", DatabaseProvisioner.AppPassword);
        var options = new DbContextOptionsBuilder<InterpretationDbContext>().UseNpgsql(app).Options;
        await using var db = new InterpretationDbContext(options);
        var store = new RuleMutationStore(db);
        var writer = new RuleAuditWriter(TimeProvider.System);
        var scheduler = new UnavailableRuleRecalcScheduler();
        var actor = Guid.NewGuid();
        var traceId = Guid.NewGuid().ToString();
        var change = new RuleChange("condition.threshold", JsonSerializer.SerializeToElement(5),
            JsonSerializer.SerializeToElement(0));

        await Assert.ThrowsAsync<InvalidOperationException>(async () => await store.ExecuteInTransactionAsync<bool>(async (session, ct) =>
        {
            await db.Database.ExecuteSqlRawAsync("UPDATE ktm.interpretation_rules SET enabled = false WHERE code = 'ALL-05'", ct);
            await writer.AppendAsync(session, new RuleAuditEntry(actor, traceId, "rule.update", "ALL-05", [change]), ct);
            throw new InvalidOperationException("force rollback");
        }, CancellationToken.None));

        await using (var verify = new NpgsqlConnection(app))
        {
            await verify.OpenAsync();
            await using var command = new NpgsqlCommand("""
                SELECT enabled, (SELECT count(*) FROM ktm.audit_events WHERE trace_id = @trace)
                FROM ktm.interpretation_rules WHERE code = 'ALL-05'
                """, verify);
            command.Parameters.AddWithValue("trace", traceId);
            await using var reader = await command.ExecuteReaderAsync();
            Assert.True(await reader.ReadAsync());
            Assert.True(reader.GetBoolean(0));
            Assert.Equal(0L, reader.GetInt64(1));
        }

        await store.ExecuteInTransactionAsync(async (session, ct) =>
        {
            await db.Database.ExecuteSqlRawAsync("UPDATE ktm.interpretation_rules SET enabled = false WHERE code = 'ALL-05'", ct);
            await writer.AppendAsync(session, new RuleAuditEntry(actor, traceId, "rule.create", "ALL-05", [change]), ct);
            await writer.AppendAsync(session, new RuleAuditEntry(actor, traceId, "rule.toggle", "ALL-05", [change]), ct);
            Assert.Null(await scheduler.EnqueueAsync(session, Guid.NewGuid(), 2, ct));
            return true;
        }, CancellationToken.None);

        await using var connection = new NpgsqlConnection(app);
        await connection.OpenAsync();
        await using var verifyCommitted = new NpgsqlCommand("""
            SELECT action, target_type, target_id, actor_id, before->>'condition.threshold',
                   after->>'condition.threshold', (SELECT enabled FROM ktm.interpretation_rules WHERE code = 'ALL-05')
            FROM ktm.audit_events WHERE trace_id = @trace ORDER BY action
            """, connection);
        verifyCommitted.Parameters.AddWithValue("trace", traceId);
        await using var result = await verifyCommitted.ExecuteReaderAsync();
        var actions = new List<string>();
        while (await result.ReadAsync())
        {
            actions.Add(result.GetString(0));
            Assert.Equal("rule", result.GetString(1));
            Assert.Equal("ALL-05", result.GetString(2));
            Assert.Equal(actor.ToString(), result.GetString(3));
            Assert.Equal("5", result.GetString(4));
            Assert.Equal("0", result.GetString(5));
            Assert.False(result.GetBoolean(6));
        }
        Assert.Equal(new[] { "rule.create", "rule.toggle" }, actions);
    }

    [Fact]
    public async Task Audit_requires_active_transaction()
    {
        var options = new DbContextOptionsBuilder<InterpretationDbContext>().UseNpgsql("Host=localhost;Database=unused").Options;
        await using var db = new InterpretationDbContext(options);
        var session = new RuleWriteSession(db);
        var writer = new RuleAuditWriter(TimeProvider.System);
        await Assert.ThrowsAsync<InvalidOperationException>(() => writer.AppendAsync(session,
            new RuleAuditEntry(null, "trace", "rule.create", "USR-0001", []), CancellationToken.None));
    }
}
