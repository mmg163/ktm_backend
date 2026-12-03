using Ktm.DataSaver.IntegrationTests.Postgres;
using Ktm.Binding.Application;
using Ktm.Binding.Infrastructure;
using Npgsql;
using Xunit;

namespace Ktm.Api.IntegrationTests;

public sealed class BindingMigrationTests
{
    [Fact]
    public async Task Snapshot_UsesCommittedDataAndRefreshesAfterTtlOrForce()
    {
        await using var container = DatabaseProvisioner.NewBuilder().Build();
        await container.StartAsync();
        await DatabaseProvisioner.ProvisionAsync(container.GetConnectionString());
        var app = DatabaseProvisioner.ConnectionFor(container.GetConnectionString(), "ktm_app", DatabaseProvisioner.AppPassword);
        await using var source = NpgsqlDataSource.Create(app);
        var clock = new TestClock();
        var provider = new BindingSnapshotProvider(source, clock, TimeSpan.FromSeconds(30));
        var before = await provider.GetSnapshotAsync(false, CancellationToken.None);
        await using var connection = await source.OpenConnectionAsync();
        await ExecuteAsync(connection, """
            INSERT INTO ktm.employees(id, display_name, last_name, full_name, full_name_norm, status, is_pilot, tab_number)
            VALUES ('00000000-0000-0000-0000-000000000021', 'Archived', 'Archived', 'Archived', 'archived', 'archived', false, '0012');
            INSERT INTO ktm.employee_identifiers(id, employee_id, source, external_id, valid_from, created_at)
            VALUES ('00000000-0000-0000-0000-000000000022', '00000000-0000-0000-0000-000000000021', 'skud', '42', '2026-01-01', '2026-01-01');
            """);
        Assert.Same(before, await provider.GetSnapshotAsync(false, CancellationToken.None));
        var refreshed = await provider.GetSnapshotAsync(true, CancellationToken.None);
        var result = new PersonResolver().Resolve(new BindingEvent(Guid.NewGuid(), clock.GetUtcNow(), clock.GetUtcNow(), "skud", null, "42"), refreshed);
        Assert.Equal(Guid.Parse("00000000-0000-0000-0000-000000000021"), result.EmployeeId);
        Assert.Equal("bound", result.Status);
        clock.Advance(TimeSpan.FromSeconds(30));
        Assert.NotSame(refreshed, await provider.GetSnapshotAsync(false, CancellationToken.None));
    }

    [Fact]
    public async Task BindingMigration_ReplayAndCurrentView_PreserveHistoryAndEnforcePermissions()
    {
        await using var container = DatabaseProvisioner.NewBuilder().Build();
        await container.StartAsync();
        var admin = container.GetConnectionString();
        await DatabaseProvisioner.ProvisionAsync(admin);
        var migrator = DatabaseProvisioner.ConnectionFor(admin, "ktm_migrator", DatabaseProvisioner.MigratorPassword);
        await using var migrationConnection = new NpgsqlConnection(migrator);
        await migrationConnection.OpenAsync();
        var migration = await File.ReadAllTextAsync(Path.Combine(DatabaseProvisioner.RepositoryRoot(), "db", "migrations", "V012__binding.sql"));
        await ExecuteAsync(migrationConnection, migration);

        await using var connection = new NpgsqlConnection(admin);
        await connection.OpenAsync();
        await ExecuteAsync(connection, """
            INSERT INTO ktm.employees(id, display_name, last_name, full_name, full_name_norm, status)
            VALUES ('00000000-0000-0000-0000-000000000001', 'Employee', 'Employee', 'Employee', 'employee', 'active');
            INSERT INTO ktm.event_bindings(event_id, occurred_at, version, status, employee_id, rule_kind, reason, bound_at)
            VALUES ('00000000-0000-0000-0000-000000000002', '2026-01-01', 1, 'unmatched', NULL, 'none', 'identifier_not_found', '2026-01-01'),
                   ('00000000-0000-0000-0000-000000000002', '2026-01-01', 2, 'bound', '00000000-0000-0000-0000-000000000001', 'identifier', 'ok', '2026-01-01');
            SET ROLE ktm_app;
            """);
        Assert.Equal(2, (int)(await ScalarAsync(connection, "SELECT version FROM ktm.event_bindings_current WHERE event_id='00000000-0000-0000-0000-000000000002'"))!);
        Assert.Equal(2L, (long)(await ScalarAsync(connection, "SELECT count(*) FROM ktm.event_bindings WHERE event_id='00000000-0000-0000-0000-000000000002'"))!);
        Assert.False((bool)(await ScalarAsync(connection, "SELECT has_table_privilege(current_user, 'ktm.event_bindings', 'UPDATE')"))!);
        Assert.False((bool)(await ScalarAsync(connection, "SELECT has_table_privilege(current_user, 'ktm.event_bindings', 'DELETE')"))!);
        Assert.False((bool)(await ScalarAsync(connection, "SELECT has_table_privilege(current_user, 'ktm.event_bindings', 'TRUNCATE')"))!);
        foreach (var sql in new[] { "UPDATE ktm.event_bindings SET version=3", "DELETE FROM ktm.event_bindings", "TRUNCATE ktm.event_bindings" })
        {
            var error = await Assert.ThrowsAsync<PostgresException>(() => ExecuteAsync(connection, sql));
            Assert.Equal(PostgresErrorCodes.InsufficientPrivilege, error.SqlState);
        }
        var foreignKey = await Assert.ThrowsAsync<PostgresException>(() => ExecuteAsync(connection, """
            INSERT INTO ktm.event_bindings(event_id, occurred_at, status, employee_id, rule_kind, reason, bound_at)
            VALUES ('00000000-0000-0000-0000-000000000003', '2026-01-01', 'bound', '00000000-0000-0000-0000-000000000099', 'identifier', 'ok', '2026-01-01')
            """));
        Assert.Equal(PostgresErrorCodes.ForeignKeyViolation, foreignKey.SqlState);
        Assert.Equal(1L, (long)(await ScalarAsync(connection, "SELECT count(*) FROM timescaledb_information.hypertables WHERE hypertable_schema='ktm' AND hypertable_name='event_bindings'"))!);
    }

    [Fact]
    public async Task BindingMigration_IdentifierAndRules_SignalEarliestChangedDateTransactionally()
    {
        await using var container = DatabaseProvisioner.NewBuilder().Build();
        await container.StartAsync();
        await DatabaseProvisioner.ProvisionAsync(container.GetConnectionString());
        await using var connection = new NpgsqlConnection(DatabaseProvisioner.ConnectionFor(container.GetConnectionString(), "ktm_app", DatabaseProvisioner.AppPassword));
        await connection.OpenAsync();
        await ExecuteAsync(connection, """
            INSERT INTO ktm.employees(id, display_name, last_name, full_name, full_name_norm, status)
            VALUES ('00000000-0000-0000-0000-000000000011', 'Employee', 'Employee', 'Employee', 'employee', 'active');
            """);
        await ExecuteAsync(connection, """
            BEGIN;
            INSERT INTO ktm.employee_identifiers(id, employee_id, source, external_id, valid_from, created_at)
            VALUES ('00000000-0000-0000-0000-000000000012', '00000000-0000-0000-0000-000000000011', 'skud', '42', '2026-01-01', '2026-01-01');
            ROLLBACK;
            """);
        Assert.Equal(0L, (long)(await ScalarAsync(connection, "SELECT rebind_generation FROM ktm.binding_state WHERE worker='binding'"))!);
        await ExecuteAsync(connection, """
            INSERT INTO ktm.employee_identifiers(id, employee_id, source, external_id, valid_from, created_at)
            VALUES ('00000000-0000-0000-0000-000000000012', '00000000-0000-0000-0000-000000000011', 'skud', '42', '2026-01-01', '2026-01-01');
            INSERT INTO ktm.binding_rules(rule_id, name, source, device_id, valid_from)
            VALUES ('00000000-0000-0000-0000-000000000013', 'Camera', 'cv', 'cam', '2025-12-01');
            INSERT INTO ktm.binding_rule_employees(rule_id, employee_id)
            VALUES ('00000000-0000-0000-0000-000000000013', '00000000-0000-0000-0000-000000000011');
            """);
        Assert.Equal(new DateTime(2025, 12, 1), (DateTime)(await ScalarAsync(connection, "SELECT rebind_from FROM ktm.binding_state WHERE worker='binding'"))!);
        Assert.Equal(3L, (long)(await ScalarAsync(connection, "SELECT rebind_generation FROM ktm.binding_state WHERE worker='binding'"))!);
    }

    private static async Task ExecuteAsync(NpgsqlConnection connection, string sql)
    {
        await using var command = new NpgsqlCommand(sql, connection);
        await command.ExecuteNonQueryAsync();
    }

    private static async Task<object?> ScalarAsync(NpgsqlConnection connection, string sql)
    {
        await using var command = new NpgsqlCommand(sql, connection);
        return await command.ExecuteScalarAsync();
    }

    private sealed class TestClock : TimeProvider
    {
        private DateTimeOffset now = new(2026, 12, 1, 0, 0, 0, TimeSpan.Zero);
        public override DateTimeOffset GetUtcNow() => now;
        public void Advance(TimeSpan amount) => now += amount;
    }
}
