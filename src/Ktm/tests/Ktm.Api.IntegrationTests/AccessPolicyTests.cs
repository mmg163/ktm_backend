using System.Text.Json;
using Ktm.DataSaver.IntegrationTests.Postgres;
using Ktm.Identity.Application;
using Ktm.Identity.Infrastructure;
using Microsoft.EntityFrameworkCore;
using Microsoft.Extensions.Configuration;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Logging.Abstractions;
using Microsoft.Extensions.Options;
using Npgsql;
using Testcontainers.PostgreSql;
using Xunit;

namespace Ktm.Api.IntegrationTests;

public sealed class AccessPolicyTests : IAsyncLifetime
{
    private static readonly Guid AdminRole = Guid.Parse("1e8533ba-2f4d-40e0-8b47-000000000001");
    private static readonly Guid SecurityRole = Guid.Parse("1e8533ba-2f4d-40e0-8b47-000000000003");
    private static readonly Guid ManagerRole = Guid.Parse("1e8533ba-2f4d-40e0-8b47-000000000004");
    private static readonly Guid HrRole = Guid.Parse("1e8533ba-2f4d-40e0-8b47-000000000005");
    private static readonly Guid TopRole = Guid.Parse("1e8533ba-2f4d-40e0-8b47-000000000002");
    private static readonly Guid AnalystRole = Guid.Parse("1e8533ba-2f4d-40e0-8b47-000000000006");
    private readonly PostgreSqlContainer container = DatabaseProvisioner.NewBuilder().Build();
    private readonly MutableTimeProvider time = new(new DateTimeOffset(2026, 12, 2, 12, 0, 0, TimeSpan.Zero));
    private ServiceProvider services = null!;

    public async Task InitializeAsync()
    {
        await container.StartAsync();
        await DatabaseProvisioner.ProvisionAsync(container.GetConnectionString());
        var appConnection = DatabaseProvisioner.ConnectionFor(container.GetConnectionString(), "ktm_app", DatabaseProvisioner.AppPassword);
        var registrations = new ServiceCollection();
        registrations.AddDbContext<IdentityDbContext>(options => options.UseNpgsql(appConnection));
        registrations.AddSingleton<TimeProvider>(time);
        registrations.AddSingleton(Options.Create(new LocalAuthOptions()));
        registrations.AddSingleton<IPasswordHasher, Argon2PasswordHasher>();
        registrations.AddScoped<IEffectiveAccessReader, EffectiveAccessReader>();
        registrations.AddScoped<IAccessAdministration, AccessAdministrationService>();
        services = registrations.BuildServiceProvider();
    }

    public async Task DisposeAsync()
    {
        await services.DisposeAsync();
        await container.DisposeAsync();
    }

    [Fact]
    public async Task Mandatory_combination_cannot_be_permitted_in_either_order()
    {
        foreach (var pair in new[]
                 {
                     new[] { "system-administrator", "top-management" },
                     new[] { "top-management", "system-administrator" }
                 })
        {
            await Assert.ThrowsAsync<InvalidOperationException>(() => RunPolicyAsync("set", pair[0], pair[1], "allowed", "decision"));
        }

        await using var scope = services.CreateAsyncScope();
        var db = scope.ServiceProvider.GetRequiredService<IdentityDbContext>();
        var rule = await db.RoleConflicts.SingleAsync(x => x.FirstDuty == "system-administrator" && x.SecondDuty == "top-management");
        Assert.Equal("forbidden", rule.Mode);
        Assert.Null(rule.DecisionId);
        Assert.False(await db.Set<AuditEventEntity>().AnyAsync(x => x.Action == "role_policy.set" && x.Outcome == "succeeded"));
    }

    [Fact]
    public async Task Tightening_conflicting_policy_rolls_back_rule_and_audits_successful_change()
    {
        await RunPolicyAsync("set", "hr", "department-manager", "allowed", "allow-decision");
        var userId = await InsertUserWithRolesAsync(ManagerRole, HrRole);

        var error = await Assert.ThrowsAsync<AccessException>(() =>
            RunPolicyAsync("set", "department-manager", "hr", "forbidden", "block-decision"));
        Assert.Equal("role_combination_forbidden", error.Code);

        await using var scope = services.CreateAsyncScope();
        var db = scope.ServiceProvider.GetRequiredService<IdentityDbContext>();
        var rule = await db.RoleConflicts.SingleAsync(x => x.FirstDuty == "department-manager" && x.SecondDuty == "hr");
        Assert.Equal("allowed", rule.Mode);
        Assert.Equal("allow-decision", rule.DecisionId);
        Assert.Equal(2, await db.UserRoleAssignments.CountAsync(x => x.UserId == userId));
        var audit = Assert.Single(await db.Set<AuditEventEntity>().Where(x => x.Action == "role_policy.set").ToListAsync());
        Assert.Equal("operator", audit.ActorKind);
        Assert.Equal("succeeded", audit.Outcome);
        Assert.NotNull(audit.Before);
        Assert.NotNull(audit.After);
        using var before = JsonDocument.Parse(audit.Before);
        using var after = JsonDocument.Parse(audit.After);
        Assert.Equal("forbidden", before.RootElement.GetProperty("mode").GetString());
        Assert.Equal("allowed", after.RootElement.GetProperty("mode").GetString());
        Assert.Equal("allow-decision", after.RootElement.GetProperty("decisionId").GetString());
    }

    [Fact]
    public async Task Expired_individual_approval_suspends_security_and_preserves_admin()
    {
        var userId = await InsertUserWithRolesAsync(AdminRole, SecurityRole);
        await using (var connection = new NpgsqlConnection(container.GetConnectionString()))
        {
            await connection.OpenAsync();
            await using var command = new NpgsqlCommand("INSERT INTO ktm.role_permissions(role_id, permission_code) VALUES (@role, 'security.events.read')", connection);
            command.Parameters.AddWithValue("role", SecurityRole);
            await command.ExecuteNonQueryAsync();
        }

        var expires = time.GetUtcNow().AddMinutes(1);
        await RunPolicyAsync("approve", userId.ToString(), "approval-decision", expires.ToString("O"));
        await using var scope = services.CreateAsyncScope();
        var reader = scope.ServiceProvider.GetRequiredService<IEffectiveAccessReader>();
        var approved = await reader.GetGrantsAsync(userId, CancellationToken.None);
        Assert.Contains(approved, grant => grant.PermissionCode == "security.events.read");
        Assert.Contains(approved, grant => grant.PermissionCode == "identity.admin.users.manage");

        time.UtcNow = expires;
        var expired = await reader.GetGrantsAsync(userId, CancellationToken.None);
        Assert.DoesNotContain(expired, grant => grant.PermissionCode == "security.events.read");
        Assert.Contains(expired, grant => grant.PermissionCode == "identity.admin.users.manage");
        var db = scope.ServiceProvider.GetRequiredService<IdentityDbContext>();
        var audit = Assert.Single(await db.Set<AuditEventEntity>().Where(x => x.Action == "role_approval.set").ToListAsync());
        Assert.Equal("succeeded", audit.Outcome);
        Assert.Equal(userId.ToString(), audit.TargetId);
        Assert.Null(audit.Before);
        Assert.NotNull(audit.After);
    }

    [Fact]
    public async Task Configured_custom_role_pair_blocks_existing_combination_and_unknown_role_is_rejected()
    {
        var firstRole = Guid.NewGuid();
        var secondRole = Guid.NewGuid();
        await using (var connection = new NpgsqlConnection(container.GetConnectionString()))
        {
            await connection.OpenAsync();
            await using var command = new NpgsqlCommand("""
                INSERT INTO ktm.access_roles(id, code, display_name, active)
                VALUES (@first, 'custom-first', 'First', true), (@second, 'custom-second', 'Second', true)
                """, connection);
            command.Parameters.AddWithValue("first", firstRole);
            command.Parameters.AddWithValue("second", secondRole);
            await command.ExecuteNonQueryAsync();
        }

        await Assert.ThrowsAsync<ArgumentException>(() => RunPolicyAsync("set", "custom-first", "unknown-role", "forbidden", "decision"));
        await RunPolicyAsync("set", "custom-second", "custom-first", "allowed", "initial");
        await InsertUserWithRolesAsync(firstRole, secondRole);
        var error = await Assert.ThrowsAsync<AccessException>(() =>
            RunPolicyAsync("set", "custom-first", "custom-second", "forbidden", "tighten"));
        Assert.Equal("role_combination_forbidden", error.Code);

        await using var scope = services.CreateAsyncScope();
        var db = scope.ServiceProvider.GetRequiredService<IdentityDbContext>();
        var rule = await db.RoleConflicts.SingleAsync(x => x.FirstDuty == "custom-first" && x.SecondDuty == "custom-second");
        Assert.Equal("allowed", rule.Mode);
        Assert.False(await db.RoleConflicts.AnyAsync(x => x.SecondDuty == "unknown-role"));
    }

    [Fact]
    public async Task Bootstrap_links_existing_local_user_once_and_does_not_infer_roles_from_groups()
    {
        var existingId = Guid.NewGuid();
        var unrelatedId = Guid.NewGuid();
        await using (var connection = new NpgsqlConnection(container.GetConnectionString()))
        {
            await connection.OpenAsync();
            await using var command = new NpgsqlCommand("""
                INSERT INTO ktm.users(id, login, provider, external_id, display_name, groups)
                VALUES (@existing, 'bootstrap-existing', 'local', 'existing', 'Existing', ARRAY['users']),
                       (@other, 'other', 'local', 'other', 'Other', ARRAY['admins']);
                INSERT INTO ktm.local_credentials(user_id, password_hash, must_change, failed_attempts, password_changed_at)
                VALUES (@existing, @password_hash, false, 0, timestamp '2026-01-01');
                """, connection);
            command.Parameters.AddWithValue("existing", existingId);
            command.Parameters.AddWithValue("other", unrelatedId);
            command.Parameters.AddWithValue("password_hash",
                services.GetRequiredService<IPasswordHasher>().Hash("example-existing-password"));
            await command.ExecuteNonQueryAsync();
        }

        var bootstrap = CreateBootstrap("bootstrap-existing");
        await bootstrap.StartAsync(CancellationToken.None);
        await using (var scope = services.CreateAsyncScope())
        {
            var db = scope.ServiceProvider.GetRequiredService<IdentityDbContext>();
            var assignment = Assert.Single(await db.UserRoleAssignments.ToListAsync());
            Assert.Equal(existingId, assignment.UserId);
            Assert.Equal(AdminRole, assignment.RoleId);
            Assert.Equal("global", assignment.ScopeKind);
            Assert.True(assignment.IsPrimary);
            Assert.False(await db.UserRoleAssignments.AnyAsync(item => item.UserId == unrelatedId));
            var audit = Assert.Single(await db.Set<AuditEventEntity>().Where(item => item.Action == "bootstrap.initialize").ToListAsync());
            Assert.Equal(existingId.ToString(), audit.TargetId);
        }

        await using (var connection = new NpgsqlConnection(container.GetConnectionString()))
        {
            await connection.OpenAsync();
            await using var command = new NpgsqlCommand("DELETE FROM ktm.user_role_assignments WHERE user_id = @id", connection);
            command.Parameters.AddWithValue("id", existingId);
            await command.ExecuteNonQueryAsync();
        }
        await bootstrap.StartAsync(CancellationToken.None);
        await using var verifyScope = services.CreateAsyncScope();
        var verifyDb = verifyScope.ServiceProvider.GetRequiredService<IdentityDbContext>();
        Assert.False(await verifyDb.UserRoleAssignments.AnyAsync());
        Assert.Equal(1, await verifyDb.Set<AuditEventEntity>().CountAsync(item => item.Action == "bootstrap.initialize"));
    }

    [Fact]
    public async Task Demo_seed_is_idempotent_and_can_run_before_directory_adds_tab_numbers()
    {
        var emptySettings = Options.Create(new IdentityConfiguration
        {
            Providers = ["local"], Seed = new IdentitySeedConfiguration { Enabled = true }
        });
        var scopeFactory = services.GetRequiredService<IServiceScopeFactory>();
        await new LocalDemoSeedService(scopeFactory, NullLogger<LocalDemoSeedService>.Instance, time, emptySettings)
            .StartAsync(CancellationToken.None);
        await using var verifyScope = services.CreateAsyncScope();
        var db = verifyScope.ServiceProvider.GetRequiredService<IdentityDbContext>();
        Assert.False(await db.Users.AnyAsync());

        var passwordFile = Path.GetTempFileName();
        try
        {
            const string firstPassword = "example initial demo password";
            await File.WriteAllTextAsync(passwordFile, firstPassword + "\r\n");
            var settings = Options.Create(new IdentityConfiguration
            {
                Providers = ["local"],
                Seed = new IdentitySeedConfiguration
                {
                    AdminPassword_FILE = passwordFile,
                    DemoPassword_FILE = passwordFile,
                    DemoEmployees = "demo.employee=test-employee,demo.manager=test-manager"
                }
            });
            var adminSeeder = new LocalAdminSeedService(scopeFactory, new ConfigurationBuilder().Build(),
                NullLogger<LocalAdminSeedService>.Instance, time, settings);
            await adminSeeder.SeedIdentityAsync(CancellationToken.None);
            var seeder = new LocalDemoSeedService(scopeFactory, NullLogger<LocalDemoSeedService>.Instance, time, settings);
            await seeder.SeedIdentityAsync(CancellationToken.None);

            var users = await db.Users.AsNoTracking().Where(value => value.Login.StartsWith("demo."))
                .OrderBy(value => value.Login).ToArrayAsync();
            Assert.Equal(["demo.admin", "demo.employee", "demo.executive", "demo.hr", "demo.manager"], users.Select(value => value.Login));
            Assert.All(users, value => Assert.Null(value.EmployeeId));
            var primaryRoles = await db.UserRoleAssignments.AsNoTracking()
                .Where(value => value.IsPrimary).ToDictionaryAsync(value => value.UserId, value => value.RoleId);
            Assert.Equal(["admin", "employee", "executive", "hr", "manager"],
                users.Select(value => IdentityRoles.FromPrimaryAssignment(primaryRoles[value.Id])));
            var employeeId = users.Single(user => user.Login == "demo.employee").Id;
            var originalHash = (await db.LocalCredentials.AsNoTracking().SingleAsync(value => value.UserId == employeeId)).PasswordHash;
            Assert.True(services.GetRequiredService<IPasswordHasher>().Verify(firstPassword, originalHash));
            await db.UserRoleAssignments.Where(value => value.UserId == employeeId)
                .ExecuteUpdateAsync(set => set.SetProperty(value => value.IsPrimary, false));

            await File.WriteAllTextAsync(passwordFile, "a different demo password");
            await adminSeeder.SeedIdentityAsync(CancellationToken.None);
            await seeder.SeedIdentityAsync(CancellationToken.None);
            Assert.Equal(6, await db.Users.CountAsync());
            Assert.Equal(5, await db.UserRoleAssignments.CountAsync(value => value.IsPrimary));
            Assert.Equal(1, await db.Set<AuditEventEntity>().CountAsync(value => value.Action == "bootstrap.initialize"));
            Assert.Equal(originalHash, (await db.LocalCredentials.AsNoTracking()
                .SingleAsync(value => value.UserId == employeeId)).PasswordHash);
            Assert.Equal(5, await db.Set<AuditEventEntity>().CountAsync(value => value.Action == "user.seed"));
        }
        finally
        {
            File.Delete(passwordFile);
        }
    }

    [Fact]
    public async Task Concurrent_policy_tightening_and_assignment_leave_no_forbidden_combination()
    {
        await CreateBootstrap("admin").StartAsync(CancellationToken.None);
        Guid adminId;
        await using (var scope = services.CreateAsyncScope())
        {
            var db = scope.ServiceProvider.GetRequiredService<IdentityDbContext>();
            adminId = await db.Users.Where(user => user.Login == "admin").Select(user => user.Id).SingleAsync();
        }
        var target = await InsertUserWithRolesAsync();
        await RunPolicyAsync("set", "department-manager", "hr", "allowed", "initial");
        var assignments = new[]
        {
            new RoleAssignment(ManagerRole, new AccessScope("global")),
            new RoleAssignment(HrRole, new AccessScope("global"))
        };

        async Task<Exception?> TryAssignmentAsync()
        {
            try
            {
                await using var scope = services.CreateAsyncScope();
                var service = scope.ServiceProvider.GetRequiredService<IAccessAdministration>();
                await service.ReplaceAssignmentsAsync(adminId, "assignment-race", target, assignments, CancellationToken.None);
                return null;
            }
            catch (AccessException error) { return error; }
        }

        async Task<Exception?> TryTighteningAsync()
        {
            try
            {
                await RunPolicyAsync("set", "department-manager", "hr", "forbidden", "tighten");
                return null;
            }
            catch (AccessException error) { return error; }
        }

        var results = await Task.WhenAll(TryAssignmentAsync(), TryTighteningAsync());
        Assert.Single(results, result => result is null);
        var conflict = Assert.IsType<AccessException>(Assert.Single(results, result => result is not null));
        Assert.Equal("role_combination_forbidden", conflict.Code);
        await using var verifyScope = services.CreateAsyncScope();
        var verifyDb = verifyScope.ServiceProvider.GetRequiredService<IdentityDbContext>();
        var rule = await verifyDb.RoleConflicts.SingleAsync(item => item.FirstDuty == "department-manager" && item.SecondDuty == "hr");
        var assignedCount = await verifyDb.UserRoleAssignments.CountAsync(item => item.UserId == target);
        Assert.True((rule.Mode == "allowed" && assignedCount == 2) || (rule.Mode == "forbidden" && assignedCount == 0));
    }

    [Fact]
    public async Task Assignment_checks_conditional_pair_individual_approval_and_custom_admin_duty()
    {
        await CreateBootstrap("admin").StartAsync(CancellationToken.None);
        await using var scope = services.CreateAsyncScope();
        var db = scope.ServiceProvider.GetRequiredService<IdentityDbContext>();
        var adminId = await db.Users.Where(user => user.Login == "admin").Select(user => user.Id).SingleAsync();
        var approvedUser = await InsertUserWithRolesAsync();
        var otherUser = await InsertUserWithRolesAsync();
        await RunPolicyAsync("approve", approvedUser.ToString(), "individual-decision", "never");

        var customRole = Guid.NewGuid();
        await using (var connection = new NpgsqlConnection(container.GetConnectionString()))
        {
            await connection.OpenAsync();
            await using var command = new NpgsqlCommand("""
                INSERT INTO ktm.access_roles(id, code, display_name, active) VALUES (@role, 'custom-admin', 'Custom admin', true);
                INSERT INTO ktm.role_permissions(role_id, permission_code) VALUES (@role, 'identity.admin.users.manage');
                """, connection);
            command.Parameters.AddWithValue("role", customRole);
            await command.ExecuteNonQueryAsync();
        }

        async Task AssertConflictAsync(params Guid[] roles)
        {
            await using var requestScope = services.CreateAsyncScope();
            var service = requestScope.ServiceProvider.GetRequiredService<IAccessAdministration>();
            var assignments = roles.Select(role => new RoleAssignment(role, new AccessScope("global"))).ToArray();
            var error = await Assert.ThrowsAsync<AccessException>(() => service.ReplaceAssignmentsAsync(
                adminId, "conflict-check", otherUser, assignments, CancellationToken.None));
            Assert.Equal(409, error.Status);
            Assert.Equal("role_combination_forbidden", error.Code);
        }

        await AssertConflictAsync(ManagerRole, AnalystRole);
        await AssertConflictAsync(AdminRole, SecurityRole);
        await AssertConflictAsync(customRole, TopRole);

        await using var verifyScope = services.CreateAsyncScope();
        var verifyDb = verifyScope.ServiceProvider.GetRequiredService<IdentityDbContext>();
        Assert.False(await verifyDb.UserRoleAssignments.AnyAsync(assignment => assignment.UserId == otherUser));
        Assert.True(await verifyDb.RoleApprovals.AnyAsync(approval => approval.UserId == approvedUser));
        Assert.False(await verifyDb.RoleApprovals.AnyAsync(approval => approval.UserId == otherUser));
    }

    private LocalAdminSeedService CreateBootstrap(string login)
    {
        var configuration = new ConfigurationBuilder().AddInMemoryCollection(new Dictionary<string, string?>
        {
            ["Identity:Local:AdminLogin"] = login,
            ["Identity:Local:AdminPassword"] = "Example-password-123!"
        }).Build();
        return new LocalAdminSeedService(services.GetRequiredService<IServiceScopeFactory>(), configuration,
            NullLogger<LocalAdminSeedService>.Instance, time, Options.Create(new IdentityConfiguration { Providers = ["local"] }));
    }

    private Task RunPolicyAsync(params string[] args) =>
        AccessPolicyOperator.RunAsync(services, ["access-policy", .. args], CancellationToken.None);

    private async Task<Guid> InsertUserWithRolesAsync(params Guid[] roles)
    {
        var userId = Guid.NewGuid();
        await using var connection = new NpgsqlConnection(container.GetConnectionString());
        await connection.OpenAsync();
        await using (var command = new NpgsqlCommand("INSERT INTO ktm.users(id, login, provider, external_id, display_name) VALUES (@id, @login, 'local', @login, 'Test')", connection))
        {
            command.Parameters.AddWithValue("id", userId);
            command.Parameters.AddWithValue("login", userId.ToString());
            await command.ExecuteNonQueryAsync();
        }
        foreach (var role in roles)
        {
            await using var command = new NpgsqlCommand("INSERT INTO ktm.user_role_assignments(id, user_id, role_id, scope_kind) VALUES (@id, @user, @role, 'global')", connection);
            command.Parameters.AddWithValue("id", Guid.NewGuid());
            command.Parameters.AddWithValue("user", userId);
            command.Parameters.AddWithValue("role", role);
            await command.ExecuteNonQueryAsync();
        }
        return userId;
    }

    private sealed class MutableTimeProvider(DateTimeOffset utcNow) : TimeProvider
    {
        public DateTimeOffset UtcNow { get; set; } = utcNow;
        public override DateTimeOffset GetUtcNow() => UtcNow;
    }
}
