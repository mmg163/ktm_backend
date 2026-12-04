using Ktm.DataSaver.IntegrationTests.Postgres;
using Npgsql;
using Xunit;

namespace Ktm.Api.IntegrationTests;

public sealed class RulesMigrationTests
{
    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task Seed_uses_explicit_demo_mode_and_replay_preserves_current_version(bool demo)
    {
        await using var container = DatabaseProvisioner.NewBuilder().Build();
        await container.StartAsync();
        var admin = container.GetConnectionString();
        await DatabaseProvisioner.ProvisionWithoutMigrationsAsync(admin, DatabaseProvisioner.MigratorPassword);
        var migrator = DatabaseProvisioner.ConnectionFor(admin, "ktm_migrator", DatabaseProvisioner.MigratorPassword);
        await using var connection = new NpgsqlConnection(migrator);
        await connection.OpenAsync();
        if (demo)
        {
            await ExecuteAsync(connection, "SET ktm.interpretation_rules_demo_seed = 'on'");
        }

        var directory = Path.Combine(DatabaseProvisioner.RepositoryRoot(), "db", "migrations");
        foreach (var file in System.IO.Directory.GetFiles(directory, "V*.sql").Order(StringComparer.Ordinal))
        {
            await ExecuteAsync(connection, await File.ReadAllTextAsync(file));
        }

        await using (var verify = new NpgsqlCommand("""
            SELECT r.code, r.kind, r.current_version, r.enabled, v.category, v.source, v.condition_type,
                   v.condition::text, v.auto_confirm, v.retroactive, v.weight_points, v.change_action,
                   v.scope_department_ids::text, v.scope_role_ids::text, v.refs->>'description'
            FROM ktm.interpretation_rules r
            JOIN ktm.interpretation_rule_versions v ON v.rule_id = r.id AND v.version = r.current_version
            ORDER BY r.code
            """, connection))
        await using (var reader = await verify.ExecuteReaderAsync())
        {
            var codes = new List<string>();
            while (await reader.ReadAsync())
            {
                var code = reader.GetString(0);
                codes.Add(code);
                Assert.Equal(1, reader.GetInt32(2));
                Assert.Equal(code != "CV-01", reader.GetBoolean(3));
                Assert.Equal("seed", reader.GetString(11));
                Assert.Equal("[\"*\"]", reader.GetString(12));
                Assert.Equal("[\"*\"]", reader.GetString(13));
                if (code.StartsWith("SYS-", StringComparison.Ordinal))
                {
                    Assert.Equal("system", reader.GetString(1));
                    Assert.True(reader.IsDBNull(4));
                    Assert.True(reader.IsDBNull(5));
                    Assert.True(reader.IsDBNull(6));
                    Assert.True(reader.IsDBNull(7));
                    Assert.NotEmpty(reader.GetString(14));
                    Assert.Equal(0m, reader.GetDecimal(10));
                }
                else if (code == "ALL-02")
                {
                    Assert.Equal("task_cancelled_by_author", reader.GetString(6));
                    Assert.True(reader.IsDBNull(7));
                    Assert.Equal(0m, reader.GetDecimal(10));
                }
                else
                {
                    Assert.Equal(demo, reader.GetBoolean(8));
                    Assert.Equal(demo, reader.GetBoolean(9));
                }
            }
            Assert.Equal(new[] { "ALL-01", "ALL-02", "ALL-05", "CV-01", "SYS-01", "SYS-02", "SYS-03", "SYS-04", "SYS-05", "SYS-06", "SYS-07", "SYS-08" }, codes);
        }

        await ExecuteAsync(connection, """
            INSERT INTO ktm.interpretation_rule_versions
                (rule_id, version, name, category, source, condition_type, condition, params, action_kind, weight_points,
                 auto_confirm, severity, scope_department_ids, scope_role_ids, valid_from, valid_to, retroactive, refs,
                 enabled, change_action, changes, changed_by)
            SELECT rule_id, 2, 'Изменённое правило', category, source, condition_type, condition, params, action_kind,
                   weight_points, auto_confirm, severity, scope_department_ids, scope_role_ids, valid_from, valid_to,
                   retroactive, refs, false, 'update', changes, changed_by
            FROM ktm.interpretation_rule_versions WHERE rule_id = (SELECT id FROM ktm.interpretation_rules WHERE code = 'ALL-05') AND version = 1;
            UPDATE ktm.interpretation_rules SET current_version = 2, enabled = false WHERE code = 'ALL-05';
            """);
        await ExecuteAsync(connection, await File.ReadAllTextAsync(Path.Combine(directory, "V013__interpretation_rules.sql")));
        await using var check = new NpgsqlCommand("""
            SELECT r.current_version, r.enabled, count(v.*),
                   max(v.name) FILTER (WHERE v.version = 2),
                   bool_and(v.auto_confirm = @demo AND v.retroactive = @demo)
            FROM ktm.interpretation_rules r JOIN ktm.interpretation_rule_versions v ON v.rule_id = r.id
            WHERE r.code = 'ALL-05' GROUP BY r.current_version, r.enabled
            """, connection);
        check.Parameters.AddWithValue("demo", demo);
        await using var result = await check.ExecuteReaderAsync();
        Assert.True(await result.ReadAsync());
        Assert.Equal(2, result.GetInt32(0));
        Assert.False(result.GetBoolean(1));
        Assert.Equal(2L, result.GetInt64(2));
        Assert.Equal("Изменённое правило", result.GetString(3));
        Assert.True(result.GetBoolean(4));
    }

    [Fact]
    public async Task Version_snapshots_are_append_only_for_app_and_migrator()
    {
        await using var container = DatabaseProvisioner.NewBuilder().Build();
        await container.StartAsync();
        var admin = container.GetConnectionString();
        await DatabaseProvisioner.ProvisionAsync(admin);
        var migrator = DatabaseProvisioner.ConnectionFor(admin, "ktm_migrator", DatabaseProvisioner.MigratorPassword);
        await using var owner = new NpgsqlConnection(migrator);
        await owner.OpenAsync();
        foreach (var sql in new[]
                 {
                     "UPDATE ktm.interpretation_rule_versions SET name = 'x' WHERE version = 1",
                     "DELETE FROM ktm.interpretation_rule_versions WHERE version = 1",
                     "TRUNCATE ktm.interpretation_rule_versions"
                 })
        {
            var error = await Assert.ThrowsAsync<PostgresException>(() => ExecuteAsync(owner, sql));
            Assert.Equal(PostgresErrorCodes.InsufficientPrivilege, error.SqlState);
        }

        await using var connection = new NpgsqlConnection(DatabaseProvisioner.ConnectionFor(admin, "ktm_app", DatabaseProvisioner.AppPassword));
        await connection.OpenAsync();
        await using var privileges = new NpgsqlCommand("""
            SELECT has_table_privilege(current_user, 'ktm.interpretation_rules', 'SELECT'),
                   has_table_privilege(current_user, 'ktm.interpretation_rules', 'INSERT'),
                   has_table_privilege(current_user, 'ktm.interpretation_rules', 'UPDATE'),
                   has_table_privilege(current_user, 'ktm.interpretation_rules', 'DELETE'),
                   has_table_privilege(current_user, 'ktm.interpretation_rule_versions', 'SELECT'),
                   has_table_privilege(current_user, 'ktm.interpretation_rule_versions', 'INSERT'),
                   has_table_privilege(current_user, 'ktm.interpretation_rule_versions', 'UPDATE'),
                   has_table_privilege(current_user, 'ktm.interpretation_rule_versions', 'DELETE'),
                   has_sequence_privilege(current_user, 'ktm.interpretation_rule_code_seq', 'USAGE')
            """, connection);
        await using var result = await privileges.ExecuteReaderAsync();
        Assert.True(await result.ReadAsync());
        Assert.True(result.GetBoolean(0));
        Assert.True(result.GetBoolean(1));
        Assert.True(result.GetBoolean(2));
        Assert.False(result.GetBoolean(3));
        Assert.True(result.GetBoolean(4));
        Assert.True(result.GetBoolean(5));
        Assert.False(result.GetBoolean(6));
        Assert.False(result.GetBoolean(7));
        Assert.True(result.GetBoolean(8));
    }

    private static async Task ExecuteAsync(NpgsqlConnection connection, string sql)
    {
        await using var command = new NpgsqlCommand(sql, connection);
        await command.ExecuteNonQueryAsync();
    }
}
