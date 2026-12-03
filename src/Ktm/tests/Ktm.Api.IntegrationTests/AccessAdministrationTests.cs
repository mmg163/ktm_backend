using System.Net;
using System.Net.Http.Headers;
using System.Net.Http.Json;
using System.Text.Json;
using System.Text;
using Ktm.DataSaver.IntegrationTests.Postgres;
using Microsoft.AspNetCore.Hosting;
using Microsoft.AspNetCore.Mvc.Testing;
using Microsoft.Extensions.Configuration;
using Microsoft.IdentityModel.JsonWebTokens;
using Npgsql;
using Testcontainers.PostgreSql;
using Xunit;

namespace Ktm.Api.IntegrationTests;

public sealed class AccessAdministrationTests : IAsyncLifetime
{
    private readonly PostgreSqlContainer container = DatabaseProvisioner.NewBuilder().Build();
    private WebApplicationFactory<Program> factory = null!;
    private const string Password = "Example-password-123!";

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
            ["Identity:Tokens:Issuer"] = "ktm-integration-tests",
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
    public async Task Local_user_api_issues_roles_and_temporary_passwords_then_revokes_changed_sessions()
    {
        using var admin = factory.CreateClient();
        await LoginAsync(admin, "admin", Password);
        Assert.Equal("admin", new JsonWebToken(admin.DefaultRequestHeaders.Authorization!.Parameter!).GetClaim("role").Value);
        var adminProfile = await admin.GetFromJsonAsync<JsonElement>("/api/v1/auth/me");
        Assert.Equal(new[] { "view", "history", "create", "edit", "toggle", "copy" },
            adminProfile.GetProperty("rulesCapabilities").EnumerateArray().Select(value => value.GetString()).ToArray());
        Assert.Equal("*", Assert.Single(adminProfile.GetProperty("rulesScope").GetProperty("departmentIds").EnumerateArray()).GetString());
        Assert.Equal("*", Assert.Single(adminProfile.GetProperty("rulesScope").GetProperty("roleIds").EnumerateArray()).GetString());

        (string Role, string Scope)[] users = [("employee", "self"), ("hr", "all"), ("manager", "departments"), ("executive", "all")];
        foreach (var (role, scope) in users)
        {
            var login = "be01-" + role;
            using var create = await admin.PostAsJsonAsync("/api/v1/users", new
            {
                login,
                name = "Test account " + role,
                role,
                password = role == "employee" ? null : Password
            });
            await AssertStatusAsync(HttpStatusCode.Created, create);
            var created = await create.Content.ReadFromJsonAsync<JsonElement>();
            var userId = created.GetProperty("id").GetGuid();
            Assert.Equal(role, created.GetProperty("role").GetString());
            Assert.Equal($"/api/v1/admin/users/{userId}", create.Headers.Location?.OriginalString);

            var effectivePassword = Password;
            if (role == "employee")
            {
                Assert.True(create.Headers.CacheControl?.NoStore);
                effectivePassword = created.GetProperty("temporaryPassword").GetString()!;
            }
            else
            {
                Assert.False(created.TryGetProperty("temporaryPassword", out _));
            }

            using var user = factory.CreateClient();
            using var signedIn = await user.PostAsJsonAsync("/api/v1/auth/login", new { login = login.ToUpperInvariant(), secret = effectivePassword });
            await AssertStatusAsync(HttpStatusCode.OK, signedIn);
            var pair = await signedIn.Content.ReadFromJsonAsync<JsonElement>();
            var access = pair.GetProperty("accessToken").GetString()!;
            var refresh = pair.GetProperty("refreshToken").GetString()!;
            Assert.Equal(role, new JsonWebToken(access).GetClaim("role").Value);
            user.DefaultRequestHeaders.Authorization = new AuthenticationHeaderValue("Bearer", access);
            var me = await user.GetFromJsonAsync<JsonElement>("/api/v1/auth/me");
            Assert.Equal(role, me.GetProperty("role").GetString());
            Assert.Equal(scope, me.GetProperty("scope").GetProperty("kind").GetString());
            Assert.Equal(login, me.GetProperty("login").GetString());
            if (role == "executive")
            {
                Assert.Equal(new[] { "view", "history" }, me.GetProperty("rulesCapabilities")
                    .EnumerateArray().Select(value => value.GetString()).ToArray());
                Assert.Equal("*", Assert.Single(me.GetProperty("rulesScope").GetProperty("departmentIds").EnumerateArray()).GetString());
                Assert.Equal("*", Assert.Single(me.GetProperty("rulesScope").GetProperty("roleIds").EnumerateArray()).GetString());
            }
            else
            {
                Assert.Empty(me.GetProperty("rulesCapabilities").EnumerateArray());
                Assert.Equal(JsonValueKind.Null, me.GetProperty("rulesScope").ValueKind);
            }
            using var forbidden = await user.GetAsync("/api/v1/users");
            await AssertStatusAsync(HttpStatusCode.Forbidden, forbidden);

            if (role == "employee")
            {
                Assert.True(me.GetProperty("mustChangePassword").GetBoolean());
                using var blockedRefresh = await user.PostAsJsonAsync("/api/v1/auth/refresh", new { refreshToken = refresh });
                await AssertStatusAsync(HttpStatusCode.Forbidden, blockedRefresh);
                Assert.Equal("/problems/password-change-required",
                    (await blockedRefresh.Content.ReadFromJsonAsync<JsonElement>()).GetProperty("type").GetString());
                using var invalid = await user.PostAsJsonAsync("/api/v1/auth/change-password",
                    new { currentPassword = "a wrong password", newPassword = Password });
                await AssertStatusAsync(HttpStatusCode.Unauthorized, invalid);
                using var change = await user.PostAsJsonAsync("/api/v1/auth/change-password",
                    new { currentPassword = effectivePassword, newPassword = Password });
                await AssertStatusAsync(HttpStatusCode.NoContent, change);
                using var oldMe = await user.GetAsync("/api/v1/auth/me");
                await AssertStatusAsync(HttpStatusCode.Unauthorized, oldMe);
                using var oldRefresh = await user.PostAsJsonAsync("/api/v1/auth/refresh", new { refreshToken = refresh });
                await AssertStatusAsync(HttpStatusCode.Unauthorized, oldRefresh);
                await LoginAsync(user, login, Password);
                var changedProfile = await user.GetFromJsonAsync<JsonElement>("/api/v1/auth/me");
                Assert.False(changedProfile.GetProperty("mustChangePassword").GetBoolean());
                using var reset = await admin.PostAsync($"/api/v1/users/{userId}/reset-password", null);
                await AssertStatusAsync(HttpStatusCode.OK, reset);
                Assert.True(reset.Headers.CacheControl?.NoStore);
                var resetPayload = await reset.Content.ReadFromJsonAsync<JsonElement>();
                await LoginAsync(user, login, resetPayload.GetProperty("temporaryPassword").GetString()!);
                var resetMe = await user.GetFromJsonAsync<JsonElement>("/api/v1/auth/me");
                Assert.True(resetMe.GetProperty("mustChangePassword").GetBoolean());
            }
            else if (role == "hr")
            {
                using var update = await admin.PatchAsJsonAsync($"/api/v1/users/{userId}", new { role = "manager", employeeId = (Guid?)null });
                await AssertStatusAsync(HttpStatusCode.OK, update);
                var updated = await update.Content.ReadFromJsonAsync<JsonElement>();
                Assert.EndsWith("Z", updated.GetProperty("lastLoginAt").GetString());
                Assert.Equal(me.GetProperty("lastLoginAt").GetString(), updated.GetProperty("lastLoginAt").GetString());
                using var oldRefresh = await user.PostAsJsonAsync("/api/v1/auth/refresh", new { refreshToken = refresh });
                await AssertStatusAsync(HttpStatusCode.Unauthorized, oldRefresh);
            }
        }

        using var duplicate = await admin.PostAsJsonAsync("/api/v1/users",
            new { login = "BE01-EMPLOYEE", name = "Duplicate", role = "employee", password = Password });
        await AssertStatusAsync(HttpStatusCode.Conflict, duplicate);
        var page = await admin.GetFromJsonAsync<JsonElement>("/api/v1/users?q=BE01&active=true&role=manager&pageSize=1");
        Assert.Equal(2, page.GetProperty("total").GetInt32());
        var listed = Assert.Single(page.GetProperty("items").EnumerateArray());
        Assert.EndsWith("Z", listed.GetProperty("lastLoginAt").GetString());
        Assert.DoesNotContain("temporaryPassword", page.GetRawText(), StringComparison.Ordinal);

        var adminId = (await admin.GetFromJsonAsync<JsonElement>("/api/v1/auth/me")).GetProperty("id").GetGuid();
        using var ownDemotion = await admin.PatchAsJsonAsync($"/api/v1/users/{adminId}", new { role = "employee" });
        await AssertStatusAsync(HttpStatusCode.Conflict, ownDemotion);
        using var ownDeactivation = await admin.PatchAsJsonAsync($"/api/v1/users/{adminId}", new { active = false });
        await AssertStatusAsync(HttpStatusCode.Conflict, ownDeactivation);

        using var legacy = await admin.PostAsJsonAsync("/api/v1/admin/users",
            new { login = "legacy-admin", displayName = "Legacy Admin", password = Password });
        await AssertStatusAsync(HttpStatusCode.Created, legacy);
        var legacyId = (await legacy.Content.ReadFromJsonAsync<JsonElement>()).GetProperty("id").GetGuid();
        var roleId = Guid.Parse("1e8533ba-2f4d-40e0-8b47-000000000001");
        using var assign = await admin.PutAsJsonAsync($"/api/v1/admin/users/{legacyId}/role-assignments",
            new { assignments = new[] { new { roleId, scope = new { kind = "global" } } } });
        await AssertStatusAsync(HttpStatusCode.OK, assign);
        using var legacyClient = factory.CreateClient();
        await LoginAsync(legacyClient, "legacy-admin", Password);
        using var removeLastPrimary = await legacyClient.PutAsJsonAsync($"/api/v1/admin/users/{adminId}/status", new { active = false });
        await AssertStatusAsync(HttpStatusCode.Conflict, removeLastPrimary);
        Assert.Equal("last_administrator",
            (await removeLastPrimary.Content.ReadFromJsonAsync<JsonElement>()).GetProperty("code").GetString());

        string[] allAdminPermissions =
            ["identity.admin.read", "identity.admin.users.manage", "identity.admin.roles.manage", "identity.admin.password.reset"];
        using var customRole = await admin.PostAsJsonAsync("/api/v1/admin/roles",
            new { code = "legacy-admin-grants", displayName = "Legacy Admin Grants", permissionCodes = allAdminPermissions });
        await AssertStatusAsync(HttpStatusCode.Created, customRole);
        var customRoleId = (await customRole.Content.ReadFromJsonAsync<JsonElement>()).GetProperty("id").GetGuid();
        using var grantCustom = await admin.PutAsJsonAsync($"/api/v1/admin/users/{legacyId}/role-assignments",
            new { assignments = new[] { new { roleId = customRoleId, scope = new { kind = "global" } } } });
        await AssertStatusAsync(HttpStatusCode.OK, grantCustom);
        using var removePrimaryGrants = await legacyClient.PutAsJsonAsync($"/api/v1/admin/roles/{roleId}/permissions",
            new { permissionCodes = allAdminPermissions.Where(permission => permission != "identity.admin.users.manage") });
        await AssertStatusAsync(HttpStatusCode.Conflict, removePrimaryGrants);
        Assert.Equal("last_administrator",
            (await removePrimaryGrants.Content.ReadFromJsonAsync<JsonElement>()).GetProperty("code").GetString());
    }

    [Fact]
    public async Task Assigned_user_sees_only_own_department_and_changes_are_in_audit()
    {
        var parent = Guid.NewGuid(); var child = Guid.NewGuid(); var other = Guid.NewGuid();
        var firstEmployee = Guid.NewGuid(); var childEmployee = Guid.NewGuid(); var hiddenEmployee = Guid.NewGuid();
        await using (var connection = new NpgsqlConnection(container.GetConnectionString()))
        {
            await connection.OpenAsync();
            await using var command = new NpgsqlCommand("""
                INSERT INTO ktm.departments (id,num,parent_id,name,path,depth)
                VALUES (@p,1,NULL,'parent','/1/',0),(@c,2,@p,'child','/1/2/',1),(@o,3,NULL,'other','/3/',0);
                INSERT INTO ktm.employees (id,department_id,last_name,full_name,full_name_norm)
                VALUES (@e1,@p,'one','one','one'),(@e2,@c,'two','two','two'),(@e3,@o,'hidden','hidden','hidden');
                """, connection);
            command.Parameters.AddWithValue("p", parent); command.Parameters.AddWithValue("c", child); command.Parameters.AddWithValue("o", other);
            command.Parameters.AddWithValue("e1", firstEmployee); command.Parameters.AddWithValue("e2", childEmployee); command.Parameters.AddWithValue("e3", hiddenEmployee);
            await command.ExecuteNonQueryAsync();
        }

        using var admin = factory.CreateClient();
        await LoginAsync(admin, "admin", Password);
        using var createRole = await admin.PostAsJsonAsync("/api/v1/admin/roles", new { code = "directory-viewer", displayName = "Directory viewer", permissionCodes = new[] { "directory.employees.read" } });
        await AssertStatusAsync(HttpStatusCode.Created, createRole);
        var role = (await createRole.Content.ReadFromJsonAsync<JsonElement>()).GetProperty("id").GetGuid();
        using var createUser = await admin.PostAsJsonAsync("/api/v1/admin/users", new { login = "worker", displayName = "Worker", password = Password });
        await AssertStatusAsync(HttpStatusCode.Created, createUser);
        var user = (await createUser.Content.ReadFromJsonAsync<JsonElement>()).GetProperty("id").GetGuid();
        using var assign = await admin.PutAsJsonAsync($"/api/v1/admin/users/{user}/role-assignments", new { assignments = new[] { new { roleId = role, scope = new { kind = "department", id = parent } } } });
        await AssertStatusAsync(HttpStatusCode.OK, assign);
        using var employee = await admin.PutAsJsonAsync($"/api/v1/admin/users/{user}/employee", new { employeeId = firstEmployee });
        await AssertStatusAsync(HttpStatusCode.OK, employee);

        using var duplicateTarget = await admin.PostAsJsonAsync("/api/v1/admin/users", new { login = "worker2", displayName = "Other worker", password = Password });
        await AssertStatusAsync(HttpStatusCode.Created, duplicateTarget);
        var duplicateUserId = (await duplicateTarget.Content.ReadFromJsonAsync<JsonElement>()).GetProperty("id").GetGuid();
        using var duplicate = await admin.PutAsJsonAsync($"/api/v1/admin/users/{duplicateUserId}/employee", new { employeeId = firstEmployee });
        await AssertStatusAsync(HttpStatusCode.Conflict, duplicate);
        Assert.Equal("employee_already_linked", (await duplicate.Content.ReadFromJsonAsync<JsonElement>()).GetProperty("code").GetString());
        using var unknown = await admin.PutAsJsonAsync($"/api/v1/admin/users/{duplicateUserId}/employee", new { employeeId = Guid.NewGuid() });
        await AssertStatusAsync(HttpStatusCode.NotFound, unknown);

        using var worker = factory.CreateClient();
        await LoginAsync(worker, "worker", Password);
        using var list = await worker.GetAsync("/api/v1/directory/employees");
        await AssertStatusAsync(HttpStatusCode.OK, list);
        var ids = (await list.Content.ReadFromJsonAsync<JsonElement>()).GetProperty("items").EnumerateArray().Select(x => x.GetProperty("id").GetGuid()).ToArray();
        Assert.Contains(firstEmployee, ids); Assert.Contains(childEmployee, ids); Assert.DoesNotContain(hiddenEmployee, ids);
        using var forbiddenAudit = await worker.GetAsync("/api/v1/admin/audit");
        await AssertStatusAsync(HttpStatusCode.Forbidden, forbiddenAudit);

        using var audit = await admin.GetAsync("/api/v1/admin/audit?page=1&pageSize=100");
        await AssertStatusAsync(HttpStatusCode.OK, audit);
        var events = (await audit.Content.ReadFromJsonAsync<JsonElement>()).GetProperty("items").EnumerateArray().ToArray();
        var assignment = Assert.Single(events, x => x.GetProperty("action").GetString() == "user.assignments.replace" && x.GetProperty("targetId").GetString() == user.ToString());
        Assert.Equal("succeeded", assignment.GetProperty("outcome").GetString());
        Assert.NotEqual(JsonValueKind.Null, assignment.GetProperty("before").ValueKind);
        Assert.NotEqual(JsonValueKind.Null, assignment.GetProperty("after").ValueKind);
        Assert.DoesNotContain(Password, await audit.Content.ReadAsStringAsync(), StringComparison.Ordinal);
        var eventId = assignment.GetProperty("eventId").GetGuid();
        using var filtered = await admin.GetAsync($"/api/v1/admin/audit?eventId={eventId}");
        await AssertStatusAsync(HttpStatusCode.OK, filtered);
        Assert.Single((await filtered.Content.ReadFromJsonAsync<JsonElement>()).GetProperty("items").EnumerateArray());
        using var revoke = await admin.PutAsJsonAsync($"/api/v1/admin/users/{user}/role-assignments", new { assignments = Array.Empty<object>() });
        await AssertStatusAsync(HttpStatusCode.OK, revoke);
        using var afterRevoke = await worker.GetAsync("/api/v1/directory/employees");
        await AssertStatusAsync(HttpStatusCode.Forbidden, afterRevoke);
    }

    [Fact]
    public async Task Conflicting_roles_and_removal_of_last_administrator_are_rejected()
    {
        using var admin = factory.CreateClient();
        await LoginAsync(admin, "admin", Password);
        using var me = await admin.GetAsync("/api/v1/auth/me");
        var adminId = (await me.Content.ReadFromJsonAsync<JsonElement>()).GetProperty("id").GetGuid();
        var systemRole = Guid.Parse("1e8533ba-2f4d-40e0-8b47-000000000001");
        var topRole = Guid.Parse("1e8533ba-2f4d-40e0-8b47-000000000002");
        using var conflict = await admin.PutAsJsonAsync($"/api/v1/admin/users/{adminId}/role-assignments", new { assignments = new[] { new { roleId = systemRole, scope = new { kind = "global" } }, new { roleId = topRole, scope = new { kind = "global" } } } });
        await AssertStatusAsync(HttpStatusCode.Conflict, conflict);
        Assert.Equal("role_combination_forbidden", (await conflict.Content.ReadFromJsonAsync<JsonElement>()).GetProperty("code").GetString());
        using var last = await admin.PutAsJsonAsync($"/api/v1/admin/users/{adminId}/status", new { active = false });
        await AssertStatusAsync(HttpStatusCode.Conflict, last);
        Assert.Equal("last_administrator", (await last.Content.ReadFromJsonAsync<JsonElement>()).GetProperty("code").GetString());
    }

    [Fact]
    public async Task Generated_openapi_describes_admin_endpoints_and_typed_filters()
    {
        using var developmentFactory = factory.WithWebHostBuilder(builder => builder.UseEnvironment("Development"));
        using var client = developmentFactory.CreateClient();
        using var anonymous = await client.GetAsync("/openapi/v1.json");
        await AssertStatusAsync(HttpStatusCode.OK, anonymous);
        await LoginAsync(client, "admin", Password);
        using var response = await client.GetAsync("/openapi/v1.json");
        await AssertStatusAsync(HttpStatusCode.OK, response);
        var paths = (await response.Content.ReadFromJsonAsync<JsonElement>()).GetProperty("paths");
        foreach (var path in new[] { "/api/v1/admin/users", "/api/v1/admin/roles", "/api/v1/admin/permissions", "/api/v1/directory/employees", "/api/v1/admin/audit",
                     "/api/v1/rules", "/api/v1/rules/catalog", "/api/v1/rules/{id}", "/api/v1/rules/{id}/history",
                     "/api/v1/rules/{id}/toggle", "/api/v1/rules/{id}/versions/{version}" })
            Assert.True(paths.TryGetProperty(path, out _), $"Missing OpenAPI path {path}.");
        foreach (var (path, method) in new[] { ("/api/v1/rules", "get"), ("/api/v1/rules", "post"),
                     ("/api/v1/rules/{id}", "put"), ("/api/v1/rules/{id}/toggle", "post") })
            Assert.NotEmpty(paths.GetProperty(path).GetProperty(method).GetProperty("security").EnumerateArray());
        var parameters = paths.GetProperty("/api/v1/admin/audit").GetProperty("get").GetProperty("parameters").EnumerateArray().ToArray();
        Assert.Equal("integer", Assert.Single(parameters, x => x.GetProperty("name").GetString() == "page").GetProperty("schema").GetProperty("type").GetString());
        Assert.Equal("uuid", Assert.Single(parameters, x => x.GetProperty("name").GetString() == "eventId").GetProperty("schema").GetProperty("format").GetString());
    }

    [Fact]
    public async Task Unauthenticated_and_malformed_requests_return_problem_and_one_audit_event()
    {
        using var anonymous = factory.CreateClient();
        using var unauthorized = await anonymous.GetAsync("/api/v1/admin/users");
        await AssertStatusAsync(HttpStatusCode.Unauthorized, unauthorized);
        Assert.Equal("Bearer", Assert.Single(unauthorized.Headers.WwwAuthenticate).Scheme);
        var unauthorizedBody = await unauthorized.Content.ReadFromJsonAsync<JsonElement>();
        Assert.Equal("unauthorized", unauthorizedBody.GetProperty("code").GetString());
        var unauthorizedTrace = unauthorizedBody.GetProperty("traceId").GetString();
        Assert.False(string.IsNullOrWhiteSpace(unauthorizedTrace));

        using var admin = factory.CreateClient();
        await LoginAsync(admin, "admin", Password);
        using var malformed = await admin.PostAsync("/api/v1/admin/users", new StringContent("{invalid", Encoding.UTF8, "application/json"));
        await AssertStatusAsync(HttpStatusCode.BadRequest, malformed);
        Assert.Equal("application/problem+json", malformed.Content.Headers.ContentType?.MediaType);
        var badBody = await malformed.Content.ReadFromJsonAsync<JsonElement>();
        Assert.Equal("validation_failed", badBody.GetProperty("code").GetString());
        var badTrace = badBody.GetProperty("traceId").GetString();
        Assert.False(string.IsNullOrWhiteSpace(badTrace));

        foreach (var (trace, reason) in new[] { (unauthorizedTrace, "unauthorized"), (badTrace, "validation_failed") })
        {
            using var audit = await admin.GetAsync($"/api/v1/admin/audit?traceId={Uri.EscapeDataString(trace!)}");
            await AssertStatusAsync(HttpStatusCode.OK, audit);
            var entries = (await audit.Content.ReadFromJsonAsync<JsonElement>()).GetProperty("items").EnumerateArray().ToArray();
            var entry = Assert.Single(entries);
            Assert.Equal("rejected", entry.GetProperty("outcome").GetString());
            Assert.Equal(reason, entry.GetProperty("reasonCode").GetString());
        }
    }

    [Fact]
    public async Task Local_provider_and_role_catalog_lifecycle_follow_contract()
    {
        using var admin = factory.CreateClient();
        await LoginAsync(admin, "admin", Password);
        using var unsupported = await admin.PostAsJsonAsync("/api/v1/admin/users", new { provider = "ldap", login = "external", displayName = "External", password = Password });
        await AssertStatusAsync(HttpStatusCode.BadRequest, unsupported);
        using var catalog = await admin.GetAsync("/api/v1/admin/permissions");
        await AssertStatusAsync(HttpStatusCode.OK, catalog);
        Assert.Contains((await catalog.Content.ReadFromJsonAsync<JsonElement>()).GetProperty("items").EnumerateArray(),
            item => item.GetProperty("code").GetString() == "directory.employees.read");
        using var created = await admin.PostAsJsonAsync("/api/v1/admin/roles", new { code = "temporary", displayName = "Temporary", permissionCodes = new[] { "directory.employees.read" } });
        await AssertStatusAsync(HttpStatusCode.Created, created);
        Assert.NotNull(created.Headers.Location);
        var id = (await created.Content.ReadFromJsonAsync<JsonElement>()).GetProperty("id").GetGuid();
        using var loaded = await admin.GetAsync($"/api/v1/admin/roles/{id}");
        await AssertStatusAsync(HttpStatusCode.OK, loaded);
        using var replace = await admin.PutAsJsonAsync($"/api/v1/admin/roles/{id}/permissions", new { permissionCodes = Array.Empty<string>() });
        await AssertStatusAsync(HttpStatusCode.OK, replace);
        Assert.Empty((await replace.Content.ReadFromJsonAsync<JsonElement>()).GetProperty("permissionCodes").EnumerateArray());
        using var unknown = await admin.PutAsJsonAsync($"/api/v1/admin/roles/{id}/permissions", new { permissionCodes = new[] { "unknown.permission" } });
        await AssertStatusAsync(HttpStatusCode.NotFound, unknown);
        using var deactivate = await admin.PutAsJsonAsync($"/api/v1/admin/roles/{id}/status", new { active = false });
        await AssertStatusAsync(HttpStatusCode.OK, deactivate);
        Assert.False((await deactivate.Content.ReadFromJsonAsync<JsonElement>()).GetProperty("active").GetBoolean());
    }

    private static async Task LoginAsync(HttpClient client, string login, string password)
    {
        using var response = await client.PostAsJsonAsync("/api/v1/auth/login", new { login, secret = password });
        await AssertStatusAsync(HttpStatusCode.OK, response);
        var token = (await response.Content.ReadFromJsonAsync<JsonElement>()).GetProperty("accessToken").GetString();
        client.DefaultRequestHeaders.Authorization = new AuthenticationHeaderValue("Bearer", token);
    }

    private static async Task AssertStatusAsync(HttpStatusCode expected, HttpResponseMessage response)
    {
        var body = await response.Content.ReadAsStringAsync();
        Assert.True(response.StatusCode == expected, $"Expected {expected}, received {response.StatusCode}: {body}");
    }
}
