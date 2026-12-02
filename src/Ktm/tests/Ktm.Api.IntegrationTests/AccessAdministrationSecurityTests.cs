using System.Net;
using System.Net.Http.Headers;
using System.Net.Http.Json;
using System.Text.Json;
using Ktm.DataSaver.IntegrationTests.Postgres;
using Ktm.Identity.Infrastructure;
using Microsoft.EntityFrameworkCore;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.AspNetCore.Hosting;
using Microsoft.AspNetCore.Mvc.Testing;
using Microsoft.Extensions.Configuration;
using Npgsql;
using Testcontainers.PostgreSql;
using Xunit;

namespace Ktm.Api.IntegrationTests;

public sealed class AccessAdministrationSecurityTests : IAsyncLifetime
{
    private const string Password = "Example-password-123!";
    private const string NewPassword = "Changed-password-456!";
    private static readonly Guid SystemRole = Guid.Parse("1e8533ba-2f4d-40e0-8b47-000000000001");
    private static readonly Guid TopRole = Guid.Parse("1e8533ba-2f4d-40e0-8b47-000000000002");
    private readonly PostgreSqlContainer container = DatabaseProvisioner.NewBuilder().Build();
    private WebApplicationFactory<Program> factory = null!;

    public async Task InitializeAsync()
    {
        await container.StartAsync();
        await DatabaseProvisioner.ProvisionAsync(container.GetConnectionString());
        var appConnection = DatabaseProvisioner.ConnectionFor(container.GetConnectionString(), "ktm_app", DatabaseProvisioner.AppPassword);
        var connection = new NpgsqlConnectionStringBuilder(appConnection);
        var settings = new Dictionary<string, string?>
        {
            ["Identity:Providers"] = null,
            ["Identity:Providers:0"] = "local",
            ["Identity:Local:AdminLogin"] = "admin",
            ["Identity:Local:AdminPassword"] = Password,
            ["Identity:Tokens:Issuer"] = "ktm-security-tests",
            ["Identity:Tokens:Audience"] = "ktm-api-tests",
            ["Identity:Tokens:SigningKeys:0:Kid"] = "test-key",
            ["Identity:Tokens:SigningKeys:0:Key"] = Convert.ToBase64String(Enumerable.Range(1, 32).Select(i => (byte)i).ToArray()),
            ["Identity:Login:MinDuration"] = "00:00:00",
            ["Ktm:Api:Postgres:Host"] = connection.Host,
            ["Ktm:Api:Postgres:Port"] = connection.Port.ToString(),
            ["Ktm:Api:Postgres:Database"] = connection.Database,
            ["Ktm:Api:Postgres:Username"] = connection.Username,
            ["Ktm:Api:Postgres:Password"] = connection.Password
        };
        factory = new WebApplicationFactory<Program>().WithWebHostBuilder(builder =>
        {
            builder.UseEnvironment("Test");
            builder.ConfigureAppConfiguration(config => config.AddInMemoryCollection(settings));
            foreach (var (key, value) in settings) builder.UseSetting(key, value);
        });
    }

    public async Task DisposeAsync()
    {
        await factory.DisposeAsync();
        await container.DisposeAsync();
    }

    [Fact]
    public async Task Limited_administrator_cannot_grant_self_permissions_outside_own_authority()
    {
        using var admin = factory.CreateClient();
        await LoginAsync(admin, "admin", Password);
        var role = await CreateRoleAsync(admin, "limited-admin", ["identity.admin.read", "identity.admin.users.manage"]);
        var user = await CreateUserAsync(admin, "limited");
        await AssignAsync(admin, user, role);
        using var limited = factory.CreateClient();
        await LoginAsync(limited, "limited", Password);

        using var response = await limited.PutAsJsonAsync($"/api/v1/admin/users/{user}/role-assignments", Assignments(SystemRole));
        await AssertStatusAsync(HttpStatusCode.Forbidden, response);
        Assert.Equal("access_grant_exceeds_authority", (await response.Content.ReadFromJsonAsync<JsonElement>()).GetProperty("code").GetString());
        using var get = await admin.GetAsync($"/api/v1/admin/users/{user}");
        await AssertStatusAsync(HttpStatusCode.OK, get);
        var roles = (await get.Content.ReadFromJsonAsync<JsonElement>()).GetProperty("assignments").EnumerateArray().Select(x => x.GetProperty("roleId").GetGuid());
        Assert.Equal(new[] { role }, roles);
    }

    [Fact]
    public async Task Limited_administrator_cannot_grant_or_reset_more_privileged_account()
    {
        using var admin = factory.CreateClient();
        await LoginAsync(admin, "admin", Password);
        var role = await CreateRoleAsync(admin, "limited-reset", ["identity.admin.read", "identity.admin.users.manage", "identity.admin.password.reset"]);
        var limitedId = await CreateUserAsync(admin, "limited-reset-user");
        var targetId = await CreateUserAsync(admin, "other-target");
        await AssignAsync(admin, limitedId, role);
        using var me = await admin.GetAsync("/api/v1/auth/me");
        await AssertStatusAsync(HttpStatusCode.OK, me);
        var adminId = (await me.Content.ReadFromJsonAsync<JsonElement>()).GetProperty("id").GetGuid();
        using var limited = factory.CreateClient();
        await LoginAsync(limited, "limited-reset-user", Password);

        using var grant = await limited.PutAsJsonAsync($"/api/v1/admin/users/{targetId}/role-assignments", Assignments(SystemRole));
        await AssertStatusAsync(HttpStatusCode.Forbidden, grant);
        Assert.Equal("access_grant_exceeds_authority", (await grant.Content.ReadFromJsonAsync<JsonElement>()).GetProperty("code").GetString());
        using var reset = await limited.PostAsJsonAsync($"/api/v1/admin/users/{adminId}/password-reset", new { newPassword = NewPassword });
        await AssertStatusAsync(HttpStatusCode.Forbidden, reset);
        Assert.Equal("access_grant_exceeds_authority", (await reset.Content.ReadFromJsonAsync<JsonElement>()).GetProperty("code").GetString());
        using var stillAdmin = factory.CreateClient();
        await LoginAsync(stillAdmin, "admin", Password);
        Assert.Equal(0L, await ScalarAsync("SELECT count(*) FROM ktm.user_role_assignments WHERE user_id = ANY(@ids)", targetId));
    }

    [Fact]
    public async Task Audit_append_with_same_event_id_is_idempotent_in_transaction()
    {
        using var client = factory.CreateClient();
        await LoginAsync(client, "admin", Password);
        using var scope = factory.Services.CreateScope();
        var db = scope.ServiceProvider.GetRequiredService<IdentityDbContext>();
        await using var tx = await db.Database.BeginTransactionAsync();
        var entry = AuditWriter.Create(TimeProvider.System, null, "audit.list", "auditJournal", null, "retry-test", "succeeded");
        entry.Before = "{\"active\":true}";
        Assert.Equal(1, await AuditWriter.AppendAsync(db, entry, CancellationToken.None));
        Assert.Equal(0, await AuditWriter.AppendAsync(db, entry, CancellationToken.None));
        await tx.CommitAsync();
        Assert.Equal(1L, await ScalarAsync("SELECT count(*) FROM ktm.audit_events WHERE event_id = ANY(@ids)", entry.EventId));
    }
    [Fact]
    public async Task Password_reset_revokes_existing_access_and_refresh_tokens_and_replaces_password()
    {
        using var admin = factory.CreateClient();
        await LoginAsync(admin, "admin", Password);
        var user = await CreateUserAsync(admin, "reset-target");
        using var target = factory.CreateClient();
        var refresh = await LoginAsync(target, "reset-target", Password);

        using var reset = await admin.PostAsJsonAsync($"/api/v1/admin/users/{user}/password-reset", new { newPassword = NewPassword });
        await AssertStatusAsync(HttpStatusCode.NoContent, reset);
        using var oldAccess = await target.GetAsync("/api/v1/auth/me");
        await AssertStatusAsync(HttpStatusCode.Unauthorized, oldAccess);
        using var oldRefresh = await target.PostAsJsonAsync("/api/v1/auth/refresh", new { refreshToken = refresh });
        await AssertStatusAsync(HttpStatusCode.Unauthorized, oldRefresh);
        using var oldPassword = await target.PostAsJsonAsync("/api/v1/auth/login", new { login = "reset-target", secret = Password });
        await AssertStatusAsync(HttpStatusCode.Unauthorized, oldPassword);
        await LoginAsync(target, "reset-target", NewPassword);
    }

    [Fact]
    public async Task Concurrent_login_and_refresh_cannot_preserve_a_session_after_password_reset()
    {
        using var admin = factory.CreateClient();
        await LoginAsync(admin, "admin", Password);
        var user = await CreateUserAsync(admin, "reset-race");
        using var target = factory.CreateClient();
        var oldRefresh = await LoginAsync(target, "reset-race", Password);
        var loginTask = target.PostAsJsonAsync("/api/v1/auth/login", new { login = "reset-race", secret = Password });
        var refreshTask = target.PostAsJsonAsync("/api/v1/auth/refresh", new { refreshToken = oldRefresh });
        var resetTask = admin.PostAsJsonAsync($"/api/v1/admin/users/{user}/password-reset", new { newPassword = NewPassword });
        using var reset = await resetTask;
        using var login = await loginTask;
        using var refresh = await refreshTask;
        await AssertStatusAsync(HttpStatusCode.NoContent, reset);
        foreach (var response in new[] { login, refresh })
        {
            Assert.True(response.StatusCode is HttpStatusCode.OK or HttpStatusCode.Unauthorized);
            if (response.StatusCode != HttpStatusCode.OK) continue;
            var tokens = await response.Content.ReadFromJsonAsync<JsonElement>();
            target.DefaultRequestHeaders.Authorization = new AuthenticationHeaderValue("Bearer", tokens.GetProperty("accessToken").GetString());
            using var access = await target.GetAsync("/api/v1/auth/me");
            await AssertStatusAsync(HttpStatusCode.Unauthorized, access);
            using var renewed = await target.PostAsJsonAsync("/api/v1/auth/refresh", new { refreshToken = tokens.GetProperty("refreshToken").GetString() });
            await AssertStatusAsync(HttpStatusCode.Unauthorized, renewed);
        }
        await LoginAsync(target, "reset-race", NewPassword);
    }
    [Fact]
    public async Task Concurrent_administrators_cannot_deactivate_each_other_and_remove_last_administrator()
    {
        using var first = factory.CreateClient();
        await LoginAsync(first, "admin", Password);
        using var me = await first.GetAsync("/api/v1/auth/me");
        await AssertStatusAsync(HttpStatusCode.OK, me);
        var firstId = (await me.Content.ReadFromJsonAsync<JsonElement>()).GetProperty("id").GetGuid();
        var secondId = await CreateUserAsync(first, "second-admin");
        await AssignAsync(first, secondId, SystemRole);
        using var second = factory.CreateClient();
        await LoginAsync(second, "second-admin", Password);

        var requests = await Task.WhenAll(
            first.PutAsJsonAsync($"/api/v1/admin/users/{secondId}/status", new { active = false }),
            second.PutAsJsonAsync($"/api/v1/admin/users/{firstId}/status", new { active = false }));
        try
        {
            Assert.Single(requests, item => item.StatusCode == HttpStatusCode.OK);
            Assert.Single(requests, item => item.StatusCode is HttpStatusCode.Conflict or HttpStatusCode.Unauthorized);
        }
        finally
        {
            foreach (var request in requests) request.Dispose();
        }
        Assert.Equal(1L, await ScalarAsync("SELECT count(*) FROM ktm.users WHERE id = ANY(@ids) AND active", firstId, secondId));
    }

    [Fact]
    public async Task Failed_audit_append_rolls_back_user_creation()
    {
        using var admin = factory.CreateClient();
        await LoginAsync(admin, "admin", Password);
        await ExecuteAsync("REVOKE INSERT ON ktm.audit_events FROM ktm_app");
        try
        {
            using var response = await admin.PostAsJsonAsync("/api/v1/admin/users", new { login = "audit-failure", displayName = "Failed creation", password = Password });
            await AssertStatusAsync(HttpStatusCode.ServiceUnavailable, response);
            Assert.Equal(0L, await ScalarAsync("SELECT count(*) FROM ktm.users WHERE login = 'audit-failure'"));
        }
        finally
        {
            await ExecuteAsync("GRANT INSERT ON ktm.audit_events TO ktm_app");
        }
    }

    [Fact]
    public async Task Concurrent_role_replacements_never_produce_a_forbidden_combination()
    {
        using var admin = factory.CreateClient();
        await LoginAsync(admin, "admin", Password);
        var user = await CreateUserAsync(admin, "concurrent-target");
        var responses = await Task.WhenAll(
            admin.PutAsJsonAsync($"/api/v1/admin/users/{user}/role-assignments", Assignments(SystemRole)),
            admin.PutAsJsonAsync($"/api/v1/admin/users/{user}/role-assignments", Assignments(TopRole)));
        try
        {
            foreach (var response in responses) await AssertStatusAsync(HttpStatusCode.OK, response);
        }
        finally
        {
            foreach (var response in responses) response.Dispose();
        }
        Assert.Equal(1L, await ScalarAsync("SELECT count(*) FROM ktm.user_role_assignments WHERE user_id = ANY(@ids)", user));
    }

    private async Task ExecuteAsync(string sql)
    {
        await using var connection = new NpgsqlConnection(container.GetConnectionString());
        await connection.OpenAsync();
        await using var command = new NpgsqlCommand(sql, connection);
        await command.ExecuteNonQueryAsync();
    }

    private async Task<long> ScalarAsync(string sql, params Guid[] ids)
    {
        await using var connection = new NpgsqlConnection(container.GetConnectionString());
        await connection.OpenAsync();
        await using var command = new NpgsqlCommand(sql, connection);
        if (ids.Length > 0) command.Parameters.AddWithValue("ids", ids);
        return (long)(await command.ExecuteScalarAsync())!;
    }

    private static object Assignments(Guid role) => new { assignments = new[] { new { roleId = role, scope = new { kind = "global" } } } };

    private static async Task<Guid> CreateUserAsync(HttpClient client, string login)
    {
        using var response = await client.PostAsJsonAsync("/api/v1/admin/users", new { login, displayName = login, password = Password });
        await AssertStatusAsync(HttpStatusCode.Created, response);
        return (await response.Content.ReadFromJsonAsync<JsonElement>()).GetProperty("id").GetGuid();
    }

    private static async Task<Guid> CreateRoleAsync(HttpClient client, string code, string[] permissions)
    {
        using var response = await client.PostAsJsonAsync("/api/v1/admin/roles", new { code, displayName = code, permissionCodes = permissions });
        await AssertStatusAsync(HttpStatusCode.Created, response);
        return (await response.Content.ReadFromJsonAsync<JsonElement>()).GetProperty("id").GetGuid();
    }

    private static async Task AssignAsync(HttpClient client, Guid user, Guid role)
    {
        using var response = await client.PutAsJsonAsync($"/api/v1/admin/users/{user}/role-assignments", Assignments(role));
        await AssertStatusAsync(HttpStatusCode.OK, response);
    }

    private static async Task<string> LoginAsync(HttpClient client, string login, string password)
    {
        using var response = await client.PostAsJsonAsync("/api/v1/auth/login", new { login, secret = password });
        await AssertStatusAsync(HttpStatusCode.OK, response);
        var tokens = await response.Content.ReadFromJsonAsync<JsonElement>();
        client.DefaultRequestHeaders.Authorization = new AuthenticationHeaderValue("Bearer", tokens.GetProperty("accessToken").GetString());
        return tokens.GetProperty("refreshToken").GetString()!;
    }

    private static async Task AssertStatusAsync(HttpStatusCode expected, HttpResponseMessage response)
    {
        var body = await response.Content.ReadAsStringAsync();
        Assert.True(response.StatusCode == expected, $"Expected {expected}, received {response.StatusCode}: {body}");
    }
}
