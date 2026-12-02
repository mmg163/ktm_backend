using Ktm.DataSaver.IntegrationTests.Postgres;
using Ktm.Identity.Application;
using Ktm.Identity.Infrastructure;
using Microsoft.EntityFrameworkCore;
using Microsoft.Extensions.Options;
using Npgsql;
using Xunit;

namespace Ktm.Api.IntegrationTests;

public sealed class LocalAuthMigrationTests
{
    [Fact]
    public async Task V009_preserves_legacy_passwords_and_marks_only_the_verified_bootstrap_assignment()
    {
        await using var container = DatabaseProvisioner.NewBuilder().Build();
        await container.StartAsync();
        var adminConnection = container.GetConnectionString();
        await DatabaseProvisioner.ProvisionWithoutMigrationsAsync(adminConnection, DatabaseProvisioner.MigratorPassword);
        var connectionString = DatabaseProvisioner.ConnectionFor(adminConnection, "ktm_migrator", DatabaseProvisioner.MigratorPassword);
        await using var connection = new NpgsqlConnection(connectionString);
        await connection.OpenAsync();
        var directory = Path.Combine(DatabaseProvisioner.RepositoryRoot(), "db", "migrations");
        var v009 = Path.Combine(directory, "V009__local_auth_roles.sql");
        foreach (var file in System.IO.Directory.GetFiles(directory, "V*.sql").Order(StringComparer.Ordinal)
                     .TakeWhile(file => !string.Equals(file, v009, StringComparison.Ordinal)))
        {
            await ExecuteAsync(connection, await File.ReadAllTextAsync(file));
        }

        var hasher = new Argon2PasswordHasher(Options.Create(new LocalAuthOptions
        {
            Argon2 = new Argon2Options { MemoryKiB = 65536, Iterations = 2, Parallelism = 4 }
        }));
        const string password = "an example legacy password";
        var originalPhc = hasher.Hash(password);
        var segments = originalPhc.Split('$');
        var admin = Guid.NewGuid();
        var other = Guid.NewGuid();
        var collision = Guid.NewGuid();
        await ExecuteAsync(connection, """
            INSERT INTO ktm.users (id, login, provider, external_id, display_name)
            VALUES (@admin, 'Legacy.Admin', 'local', 'original-admin', 'Legacy Admin'),
                   (@other, 'Other.Admin', 'local', 'unconfirmed-admin', 'Other Admin'),
                   (@collision, 'legacy.admin', 'local', 'conflicting-admin', 'Conflict');
            INSERT INTO ktm.local_credentials (user_id, password_hash, salt, iterations, memory_size, parallelism, password_changed_at)
            VALUES (@admin, @hash, @salt, 2, 65536, 4, timestamp '2026-01-01'),
                   (@other, @hash, @salt, 2, 65536, 4, timestamp '2026-01-01');
            INSERT INTO ktm.user_role_assignments (id, user_id, role_id, scope_kind)
            VALUES (gen_random_uuid(), @admin, '1e8533ba-2f4d-40e0-8b47-000000000001', 'global'),
                   (gen_random_uuid(), @other, '1e8533ba-2f4d-40e0-8b47-000000000001', 'global');
            INSERT INTO ktm.audit_events (event_id, occurred_at, action, target_type, target_id, outcome, trace_id)
            VALUES (gen_random_uuid(), timestamp '2026-01-01', 'bootstrap.initialize', 'user', @admin::text, 'succeeded', 'bootstrap');
            UPDATE ktm.access_serialization SET bootstrap_completed = true WHERE id = 1;
            """, ("admin", admin), ("other", other), ("collision", collision),
            ("hash", Convert.FromBase64String(segments[5] + "=")), ("salt", Convert.FromBase64String(segments[4] + "==")));

        var migration = await File.ReadAllTextAsync(v009);
        var failure = await Assert.ThrowsAsync<PostgresException>(() => ExecuteAsync(connection, migration));
        Assert.Contains("case-insensitive login collisions", failure.MessageText);
        await ExecuteAsync(connection, "ROLLBACK");
        await ExecuteAsync(connection, "DELETE FROM ktm.users WHERE id = @collision", ("collision", collision));
        await ExecuteAsync(connection, migration);

        await using var db = new IdentityDbContext(new DbContextOptionsBuilder<IdentityDbContext>()
            .UseNpgsql(connectionString).Options);
        var preservedHash = await db.LocalCredentials.Where(value => value.UserId == admin)
            .Select(value => value.PasswordHash).SingleAsync();
        Assert.Equal(originalPhc, preservedHash);
        Assert.Equal(admin, await db.UserRoleAssignments.Where(assignment => assignment.IsPrimary)
            .Select(assignment => assignment.UserId).SingleAsync());

        var options = Options.Create(new LocalAuthOptions());
        var provider = new LocalIdentityProvider(db, options, new Argon2PasswordHasher(options), TimeProvider.System, new NoAudit());
        var signedIn = await provider.AuthenticateAsync("legacy.admin", password, CancellationToken.None);
        Assert.Equal(IdentityAuthStatus.Success, signedIn.Status);
        Assert.Equal("original-admin", signedIn.ExternalId);

        await ExecuteAsync(connection, "UPDATE ktm.user_role_assignments SET is_primary = false WHERE user_id = @admin", ("admin", admin));
        await DatabaseProvisioner.ApplyMigrationsAsync(connectionString);
        Assert.False(await db.UserRoleAssignments.AnyAsync(assignment => assignment.IsPrimary));
        Assert.Equal(originalPhc, await db.LocalCredentials.Where(value => value.UserId == admin)
            .Select(value => value.PasswordHash).SingleAsync());
    }

    private static async Task ExecuteAsync(NpgsqlConnection connection, string sql, params (string Name, object Value)[] parameters)
    {
        await using var command = new NpgsqlCommand(sql, connection);
        foreach (var (name, value) in parameters)
        {
            command.Parameters.AddWithValue(name, value);
        }
        await command.ExecuteNonQueryAsync();
    }

    private sealed class NoAudit : IAuditSink
    {
        public Task WriteAsync(IdentityAuditEvent auditEvent, CancellationToken cancellationToken) => Task.CompletedTask;
    }
}
