using Ktm.DataSaver.IntegrationTests.Postgres;
using Npgsql;
using Xunit;

namespace Ktm.Api.IntegrationTests;

public sealed class DirectoryMigrationTests
{
    [Fact]
    public async Task Legacy_directory_and_identity_links_survive_migration_and_replay()
    {
        await using var container = DatabaseProvisioner.NewBuilder().Build();
        await container.StartAsync();
        var admin = container.GetConnectionString();
        await DatabaseProvisioner.ProvisionWithoutMigrationsAsync(admin, DatabaseProvisioner.MigratorPassword);
        var migrator = DatabaseProvisioner.ConnectionFor(admin, "ktm_migrator", DatabaseProvisioner.MigratorPassword);
        await using var migrationConnection = new NpgsqlConnection(migrator);
        await migrationConnection.OpenAsync();
        foreach (var script in new[] { "V006__identity.sql", "V007__local_credentials.sql", "V008__access_administration.sql" })
            await RunMigrationAsync(migrationConnection, script);

        await ExecuteAsync(migrationConnection, """
            INSERT INTO ktm.departments(id, parent_id, name) VALUES
                ('00000000-0000-0000-0000-000000000001', NULL, 'Legacy root'),
                ('00000000-0000-0000-0000-000000000002', '00000000-0000-0000-0000-000000000001', 'Legacy child');
            INSERT INTO ktm.employees(id, department_id, display_name) VALUES
                ('00000000-0000-0000-0000-000000000003', '00000000-0000-0000-0000-000000000002', 'Семёнов (Тест)');
            INSERT INTO ktm.users(id, login, provider, external_id, display_name, employee_id) VALUES
                ('00000000-0000-0000-0000-000000000004', 'first', 'local', 'first', 'First', '00000000-0000-0000-0000-000000000003'),
                ('00000000-0000-0000-0000-000000000005', 'second', 'local', 'second', 'Second', '00000000-0000-0000-0000-000000000003');
            """);
        var conflict = await Assert.ThrowsAsync<PostgresException>(() => RunMigrationAsync(migrationConnection, "V010__directory.sql"));
        Assert.Contains("linked to multiple users", conflict.MessageText, StringComparison.Ordinal);
        await ExecuteAsync(migrationConnection, "ROLLBACK");
        await ExecuteAsync(migrationConnection, "DELETE FROM ktm.users WHERE login = 'second'");

        await RunMigrationAsync(migrationConnection, "V010__directory.sql");
        await RunMigrationAsync(migrationConnection, "V008__access_administration.sql");
        await RunMigrationAsync(migrationConnection, "V010__directory.sql");

        var app = DatabaseProvisioner.ConnectionFor(admin, "ktm_app", DatabaseProvisioner.AppPassword);
        await using var connection = new NpgsqlConnection(admin);
        await connection.OpenAsync();
        await ExecuteAsync(connection, "SET ROLE ktm_app");
        await using (var verify = new NpgsqlCommand("""
            SELECT employee.display_name, employee.full_name, employee.full_name_norm,
                   child.path = root.path || child.num || '/', child.depth, root.num >= 1000000000,
                   has_table_privilege(current_user, 'ktm.employees', 'INSERT'),
                   has_table_privilege(current_user, 'ktm.employees', 'DELETE')
            FROM ktm.users account
            JOIN ktm.employees employee ON employee.id = account.employee_id
            JOIN ktm.departments child ON child.id = employee.department_id
            JOIN ktm.departments root ON root.id = child.parent_id
            WHERE account.id = '00000000-0000-0000-0000-000000000004'
            """, connection))
        await using (var reader = await verify.ExecuteReaderAsync())
        {
            Assert.True(await reader.ReadAsync());
            Assert.Equal("Семёнов (Тест)", reader.GetString(0));
            Assert.Equal(reader.GetString(0), reader.GetString(1));
            Assert.Equal("семенов тест", reader.GetString(2));
            Assert.True(reader.GetBoolean(3));
            Assert.Equal((short)1, reader.GetInt16(4));
            Assert.True(reader.GetBoolean(5));
            Assert.True(reader.GetBoolean(6));
            Assert.False(reader.GetBoolean(7));
        }

        var foreignKey = await Assert.ThrowsAsync<PostgresException>(() => ExecuteAsync(connection,
            "UPDATE ktm.users SET employee_id = '00000000-0000-0000-0000-000000000099' WHERE login = 'first'"));
        Assert.Equal(PostgresErrorCodes.ForeignKeyViolation, foreignKey.SqlState);
    }

    private static async Task RunMigrationAsync(NpgsqlConnection connection, string fileName)
    {
        var path = Path.Combine(DatabaseProvisioner.RepositoryRoot(), "db", "migrations", fileName);
        await ExecuteAsync(connection, await File.ReadAllTextAsync(path));
    }

    private static async Task ExecuteAsync(NpgsqlConnection connection, string sql)
    {
        await using var command = new NpgsqlCommand(sql, connection);
        await command.ExecuteNonQueryAsync();
    }
}
