using System.Text.Json;
using Ktm.DataSaver.IntegrationTests.Postgres;
using Ktm.Interpretation.Infrastructure;
using Microsoft.EntityFrameworkCore;
using Xunit;

namespace Ktm.Api.IntegrationTests;

public sealed class RulesPersistenceTests
{
    [Fact]
    public async Task Current_and_historical_versions_preserve_json_dates_and_utc_timestamps()
    {
        await using var container = DatabaseProvisioner.NewBuilder().Build();
        await container.StartAsync();
        var admin = container.GetConnectionString();
        await DatabaseProvisioner.ProvisionAsync(admin);
        var connection = DatabaseProvisioner.ConnectionFor(admin, "ktm_app", DatabaseProvisioner.AppPassword);
        var options = new DbContextOptionsBuilder<InterpretationDbContext>().UseNpgsql(connection).Options;
        var id = Guid.NewGuid();
        var created = new DateTime(2026, 12, 3, 10, 11, 12, DateTimeKind.Unspecified);

        await using (var db = new InterpretationDbContext(options))
        {
            db.Rules.Add(new InterpretationRuleEntity
            {
                Id = id, Code = "USR-TEST-PERSISTENCE", Kind = "scoring", CurrentVersion = 2,
                Enabled = true, CreatedAt = created
            });
            db.RuleVersions.AddRange(
                Version(id, 1, "First", false, created),
                Version(id, 2, "Second", true, created.AddMinutes(1)));
            await db.SaveChangesAsync();
        }

        await using (var db = new InterpretationDbContext(options))
        {
            var repository = new InterpretationRuleRepository(db);
            var current = await repository.CurrentVersions().SingleAsync(item => item.Rule.Id == id);
            var previous = await repository.FindVersionAsync(id, 1, CancellationToken.None);
            Assert.Equal(2, current.Rule.CurrentVersion);
            Assert.Equal("Second", current.Version.Name);
            Assert.True(current.Version.Enabled);
            Assert.NotNull(previous);
            Assert.Equal("First", previous.Name);
            Assert.False(previous.Enabled);
            Assert.Equal(new DateOnly(2026, 12, 3), previous.ValidFrom);
            Assert.Equal(new DateOnly(2027, 1, 2), previous.ValidTo);
            Assert.Equal(created, previous.ChangedAt);
            Assert.Equal(DateTimeKind.Unspecified, previous.ChangedAt.Kind);
            Assert.Equal(new DateTimeOffset(2026, 12, 3, 10, 11, 12, TimeSpan.Zero),
                new DateTimeOffset(DateTime.SpecifyKind(previous.ChangedAt, DateTimeKind.Utc)));
            using var condition = JsonDocument.Parse(previous.Condition!);
            Assert.Equal(5, condition.RootElement.GetProperty("threshold").GetInt32());
            using var departments = JsonDocument.Parse(previous.ScopeDepartmentIds);
            Assert.Equal("*", departments.RootElement[0].GetString());
            Assert.Null(await repository.FindVersionAsync(id, 3, CancellationToken.None));
        }
    }

    [Fact]
    public async Task Code_sequence_allocates_distinct_codes_across_concurrent_contexts()
    {
        await using var container = DatabaseProvisioner.NewBuilder().Build();
        await container.StartAsync();
        var admin = container.GetConnectionString();
        await DatabaseProvisioner.ProvisionAsync(admin);
        var connection = DatabaseProvisioner.ConnectionFor(admin, "ktm_app", DatabaseProvisioner.AppPassword);
        var options = new DbContextOptionsBuilder<InterpretationDbContext>().UseNpgsql(connection).Options;

        var codes = await Task.WhenAll(Enumerable.Range(0, 20).Select(async _ =>
        {
            await using var db = new InterpretationDbContext(options);
            return await new InterpretationRuleRepository(db).NextCodeAsync(CancellationToken.None);
        }));

        Assert.Equal(20, codes.Distinct(StringComparer.Ordinal).Count());
        Assert.All(codes, code => Assert.Matches("^USR-[0-9]{4,}$", code));
    }

    [Fact]
    public async Task Directory_lookup_returns_only_existing_ids_in_each_directory()
    {
        await using var container = DatabaseProvisioner.NewBuilder().Build();
        await container.StartAsync();
        var admin = container.GetConnectionString();
        await DatabaseProvisioner.ProvisionAsync(admin);
        var department = Guid.NewGuid();
        var role = Guid.NewGuid();
        var missing = Guid.NewGuid();

        await using (var connection = new Npgsql.NpgsqlConnection(admin))
        {
            await connection.OpenAsync();
            await using var command = new Npgsql.NpgsqlCommand("""
                INSERT INTO ktm.departments (id, name, path, depth) VALUES (@department, 'Test', '/123/', 0);
                INSERT INTO ktm.job_roles (id, code, name) VALUES (@role, 'test-rule-role', 'Test');
                """, connection);
            command.Parameters.AddWithValue("department", department);
            command.Parameters.AddWithValue("role", role);
            await command.ExecuteNonQueryAsync();
        }

        var app = DatabaseProvisioner.ConnectionFor(admin, "ktm_app", DatabaseProvisioner.AppPassword);
        var options = new DbContextOptionsBuilder<InterpretationDbContext>().UseNpgsql(app).Options;
        await using var db = new InterpretationDbContext(options);
        var lookup = new RuleDirectoryLookup(db);
        Assert.Equal(new[] { department }, await lookup.ExistingDepartmentIdsAsync([department, role, missing], CancellationToken.None));
        Assert.Equal(new[] { role }, await lookup.ExistingRoleIdsAsync([department, role, missing], CancellationToken.None));
        Assert.Empty(await lookup.ExistingDepartmentIdsAsync([], CancellationToken.None));
        Assert.Empty(await lookup.ExistingRoleIdsAsync([], CancellationToken.None));
    }

    private static InterpretationRuleVersionEntity Version(Guid ruleId, int version, string name, bool enabled,
        DateTime changedAt) => new()
    {
        RuleId = ruleId, Version = version, Name = name, Category = "presence", Source = "skud",
        ConditionType = "late_arrival", Condition = "{\"fieldId\":\"lateMinutes\",\"operator\":\"gt\",\"threshold\":5,\"unit\":\"мин\"}",
        Params = "{\"shift\":{\"mode\":\"schedule\"},\"category\":\"auto\"}",
        ActionKind = "score", WeightPoints = 2, AutoConfirm = false, Severity = "low",
        ScopeDepartmentIds = "[\"*\"]", ScopeRoleIds = "[\"*\"]",
        ValidFrom = new DateOnly(2026, 12, 3), ValidTo = new DateOnly(2027, 1, 2),
        Retroactive = false, Refs = "{}", Enabled = enabled,
        ChangeAction = version == 1 ? "create" : "toggle", Changes = "[]", ChangedAt = changedAt
    };
}
