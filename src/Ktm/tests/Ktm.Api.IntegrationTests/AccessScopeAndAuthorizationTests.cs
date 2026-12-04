using System.Net;
using System.Net.Http.Headers;
using Ktm.Api.Authentication;
using Ktm.DataSaver.IntegrationTests.Postgres;
using Ktm.Directory.Infrastructure;
using Ktm.Identity.Application;
using Ktm.Identity.Infrastructure;
using Ktm.Shared;
using Microsoft.AspNetCore.Builder;
using Microsoft.AspNetCore.Hosting;
using Microsoft.AspNetCore.TestHost;
using Microsoft.EntityFrameworkCore;
using Microsoft.Extensions.Configuration;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.DependencyInjection.Extensions;
using Microsoft.IdentityModel.JsonWebTokens;
using Microsoft.IdentityModel.Tokens;
using Npgsql;
using Xunit;
using static Ktm.Api.Authentication.Policies;

namespace Ktm.Api.IntegrationTests;

public sealed class AccessScopeAndAuthorizationTests
{
    private static readonly Guid UserId = Guid.Parse("ccc49c56-d499-458e-a1f9-53593cc28790");
    private static readonly Guid EmployeeId = Guid.Parse("2f242363-ceed-42f3-a983-03b09c49f9c0");
    private static readonly IdentitySigningKey SigningKey = new("policy-test-key", new byte[32]);
    private static readonly IdentityTokenSettings Settings = new("policy-test-issuer", "policy-test-audience",
        TimeSpan.FromMinutes(15), TimeSpan.FromDays(14), [SigningKey]);
    private static readonly string[] RolePolicies =
    [
        AnyUser, EmployeeRead, EmployeeSearch, EmployeeWrite, OrgRead, OperationsRead, EventsRead,
        IncidentRead, IncidentDispute, IncidentMessage, IncidentRespond, RulesRead, RulesWrite,
        ReportsRead, AdminOnly, WorkplaceZonesRead
    ];

    [Theory]
    [InlineData(IdentityRoles.Employee, AnyUser, EmployeeRead, IncidentRead, IncidentDispute, IncidentMessage)]
    [InlineData(IdentityRoles.Hr, AnyUser, EmployeeRead, EmployeeSearch, EmployeeWrite, OrgRead, EventsRead, IncidentRead, ReportsRead, WorkplaceZonesRead)]
    [InlineData(IdentityRoles.Manager, AnyUser, EmployeeRead, EmployeeSearch, OrgRead, OperationsRead, EventsRead, IncidentRead, IncidentMessage, IncidentRespond, RulesRead)]
    [InlineData(IdentityRoles.Executive, AnyUser, EmployeeRead, EmployeeSearch, OrgRead, OperationsRead, IncidentRead, RulesRead, ReportsRead)]
    [InlineData(IdentityRoles.Admin, AnyUser, EmployeeRead, EmployeeSearch, EmployeeWrite, OrgRead, OperationsRead, EventsRead, IncidentRead, RulesRead, RulesWrite, ReportsRead, AdminOnly, WorkplaceZonesRead)]
    public async Task CurrentRoleMustSatisfyEachNamedPolicy(string role, params string[] permitted)
    {
        await using var app = await StartAsync(new IdentitySessionState(true, 0, false, role));
        using var client = CreateClient(app, role);
        foreach (var policy in RolePolicies)
        {
            using var response = await client.GetAsync("/policy/" + policy);
            Assert.Equal(permitted.Contains(policy) ? HttpStatusCode.OK : HttpStatusCode.Forbidden, response.StatusCode);
        }
    }

    [Fact]
    public async Task TemporaryPasswordAllowsSetupOnlyAndReturnsTypedProblem()
    {
        await using var app = await StartAsync(new IdentitySessionState(true, 0, true, IdentityRoles.Admin));
        using var client = CreateClient(app, IdentityRoles.Admin);
        using var setup = await client.GetAsync("/setup");
        using var fallback = await client.GetAsync("/fallback");
        using var policy = await client.GetAsync("/policy/" + AdminOnly);
        using var rules = await client.GetAsync("/policy/" + RulesRead);
        Assert.Equal(HttpStatusCode.OK, setup.StatusCode);
        foreach (var blocked in new[] { fallback, policy, rules })
        {
            Assert.Equal(HttpStatusCode.Forbidden, blocked.StatusCode);
            Assert.Equal("application/problem+json", blocked.Content.Headers.ContentType?.MediaType);
            Assert.Contains("/problems/password-change-required", await blocked.Content.ReadAsStringAsync());
        }
    }

    [Fact]
    public async Task FallbackChallengesAnonymousAndStaleRoleCannotGrantAdminAccess()
    {
        await using var app = await StartAsync(new IdentitySessionState(true, 0, false, IdentityRoles.Executive));
        using var anonymous = app.GetTestClient();
        using var anonymousResponse = await anonymous.GetAsync("/fallback");
        using var publicResponse = await anonymous.GetAsync("/health");
        Assert.Equal(HttpStatusCode.Unauthorized, anonymousResponse.StatusCode);
        Assert.Equal(HttpStatusCode.OK, publicResponse.StatusCode);

        using var stale = CreateClient(app, IdentityRoles.Admin);
        using var staleResponse = await stale.GetAsync("/policy/" + AdminOnly);
        Assert.Equal(HttpStatusCode.Forbidden, staleResponse.StatusCode);
        Assert.Equal("application/problem+json", staleResponse.Content.Headers.ContentType?.MediaType);
    }

    [Theory]
    [InlineData(IdentityRoles.Employee, "Production", true, ScopeKind.Self, false, false)]
    [InlineData(IdentityRoles.Employee, "Development", true, ScopeKind.All, true, true)]
    [InlineData(IdentityRoles.Manager, "Development", false, ScopeKind.Departments, false, false)]
    [InlineData(IdentityRoles.Hr, "Production", false, ScopeKind.All, true, true)]
    [InlineData(IdentityRoles.Executive, "Production", false, ScopeKind.All, true, true)]
    [InlineData(IdentityRoles.Admin, "Production", false, ScopeKind.All, true, true)]
    public async Task ScopeKindAndMissingBindingAreFailClosedOutsideDevelopmentStub(string role, string environment,
        bool stub, ScopeKind expected, bool canSeeEmployee, bool canSeeDepartment)
    {
        await using var app = await StartAsync(new IdentitySessionState(true, 0, false, role), environment, stub);
        using var client = CreateClient(app, role);
        Assert.Equal($"{expected}:{canSeeEmployee}:{canSeeDepartment}", await client.GetStringAsync("/scope"));
    }

    [Fact]
    public void ExplicitScopeCoversSelfOrTheSelectedDepartmentSubtrees()
    {
        var root = Guid.Parse("88461c84-7937-4817-8281-77e286ec2a51");
        var child = Guid.Parse("294f4cd4-ce58-4884-9563-558c95a168ba");
        var outside = Guid.Parse("cbedda73-d54a-4aba-8b5a-e858ecfdcd6d");
        var self = new RequestAccessScope.AccessScope(UserId, IdentityRoles.Employee, EmployeeId, ScopeKind.Self, []);
        Assert.Equal(EmployeeId, self.OnlyEmployeeId);
        Assert.True(self.CanSeeEmployee(EmployeeId, null));
        Assert.False(self.CanSeeEmployee(outside, root));
        Assert.False(self.CanSeeDepartment(root));

        var manager = new RequestAccessScope.AccessScope(UserId, IdentityRoles.Manager, EmployeeId,
            ScopeKind.Departments, [new(root, "/123/", root), new(root, "/123/", child)]);
        Assert.Equal(new[] { root }, manager.DepartmentIds);
        Assert.Equal(new[] { "/123/" }, manager.DepartmentPaths);
        Assert.True(manager.CanSeeDepartment(root));
        Assert.True(manager.CanSeeEmployee(EmployeeId, child));
        Assert.False(manager.CanSeeEmployee(EmployeeId, outside));
        Assert.False(manager.CanSeeEmployee(EmployeeId, null));
    }

    [Fact]
    public async Task PostgresSessionAndScopeFollowCurrentAssignmentsAndMaterializedPaths()
    {
        await using var container = DatabaseProvisioner.NewBuilder().Build();
        await container.StartAsync();
        var database = container.GetConnectionString();
        await DatabaseProvisioner.ApplyInitAsync(database);
        var appDatabase = DatabaseProvisioner.ConnectionFor(database, "ktm_app", DatabaseProvisioner.AppPassword);
        var root = Guid.Parse("73c925c6-1c14-4ec6-8c43-7a13f7c94609");
        var child = Guid.Parse("0a117ab8-31f2-4f6c-bb09-3fa915f3361a");
        var sibling = Guid.Parse("14ac12aa-07e4-4bd0-8b5a-62dafe43f8a5");

        await using var connection = new NpgsqlConnection(database);
        await connection.OpenAsync();
        await ExecuteAsync($"ALTER ROLE ktm_app PASSWORD '{DatabaseProvisioner.AppPassword}'; SET ROLE ktm_migrator;");
        var migrations = Path.Combine(DatabaseProvisioner.RepositoryRoot(), "db", "migrations");
        var selectedVersions = new[] { "006", "007", "008", "009" };
        foreach (var migration in System.IO.Directory.GetFiles(migrations, "V*.sql")
                     .Where(file => selectedVersions.Contains(Path.GetFileName(file)[1..4])).Order(StringComparer.Ordinal))
        {
            await ExecuteAsync(await File.ReadAllTextAsync(migration));
        }
        await ExecuteAsync("""
            INSERT INTO ktm.users (id, provider, external_id, login, display_name, employee_id)
            VALUES (@user_id, 'local', 'manager', 'manager', 'Manager', @employee_id);
            INSERT INTO ktm.user_role_assignments (id, user_id, role_id, scope_kind, is_primary)
            VALUES (gen_random_uuid(), @user_id, @role_id, 'global', true);
            """);

        await using var app = await StartAsync(database: appDatabase);
        using var manager = CreateClient(app, IdentityRoles.Manager);
        using var authorized = await manager.GetAsync("/policy/" + OrgRead);
        Assert.Equal(HttpStatusCode.OK, authorized.StatusCode);
        using var missingColumns = await manager.GetAsync($"/scope/department/{root}");
        Assert.Equal(HttpStatusCode.NotFound, missingColumns.StatusCode);

        await ExecuteAsync("""
            ALTER TABLE ktm.departments ADD COLUMN path text, ADD COLUMN manager_employee_id uuid;
            INSERT INTO ktm.departments (id, parent_id, name, path, manager_employee_id)
            VALUES (@root, null, 'Root', '/12/', @employee_id),
                   (@child, @root, 'Child', '/12/3/', null),
                   (@sibling, null, 'Sibling', '/123/', null);
            """);
        using var inside = await manager.GetAsync($"/scope/department/{child}");
        using var outside = await manager.GetAsync($"/scope/department/{sibling}");
        Assert.Equal(HttpStatusCode.OK, inside.StatusCode);
        Assert.Equal(HttpStatusCode.NotFound, outside.StatusCode);

        await ExecuteAsync("UPDATE ktm.user_role_assignments SET is_primary = false WHERE user_id = @user_id;");
        using var revoked = await manager.GetAsync("/policy/" + OrgRead);
        Assert.Equal(HttpStatusCode.Forbidden, revoked.StatusCode);
        async Task ExecuteAsync(string sql)
        {
            await using var query = new NpgsqlCommand(sql, connection);
            query.Parameters.AddWithValue("user_id", UserId);
            query.Parameters.AddWithValue("employee_id", EmployeeId);
            query.Parameters.AddWithValue("role_id", IdentityRoles.ManagerId);
            query.Parameters.AddWithValue("root", root);
            query.Parameters.AddWithValue("child", child);
            query.Parameters.AddWithValue("sibling", sibling);
            await query.ExecuteNonQueryAsync();
        }
    }

    private static async Task<WebApplication> StartAsync(IdentitySessionState? session = null, string environment = "Production",
        bool scopeStub = false, string? database = null)
    {
        var builder = WebApplication.CreateSlimBuilder(new WebApplicationOptions { EnvironmentName = environment });
        builder.WebHost.UseTestServer();
        builder.Configuration.AddInMemoryCollection(new Dictionary<string, string?> { ["Identity:Scope:Stub"] = scopeStub.ToString() });
        builder.Services.AddDbContext<DirectoryDbContext>(options => options.UseNpgsql(database ?? "Host=localhost;Database=unused"));
        builder.Services.AddSingleton(Settings);
        builder.Services.AddKtmBearerAuthentication();
        if (session is not null)
        {
            builder.Services.RemoveAll<IIdentitySessionReader>();
            builder.Services.AddSingleton<IIdentitySessionReader>(new TestSessions(session));
        }
        else
        {
            builder.Services.AddDbContext<IdentityDbContext>(options => options.UseNpgsql(database));
        }
        var app = builder.Build();
        app.UseAuthentication();
        app.UseAuthorization();
        foreach (var policy in RolePolicies)
        {
            app.MapGet("/policy/" + policy, () => "ok").RequireAuthorization(policy);
        }
        app.MapGet("/fallback", () => "ok");
        app.MapGet("/health", () => "ok").AllowAnonymous();
        app.MapGet("/setup", () => "ok").RequireAuthorization(PasswordSetup);
        app.MapGet("/scope", async (IAccessScopeAccessor accessor, CancellationToken cancellationToken) =>
        {
            var scope = await accessor.GetAsync(cancellationToken);
            return $"{scope!.Kind}:{scope.CanSeeEmployee(EmployeeId, null)}:{scope.CanSeeDepartment(EmployeeId)}";
        });
        app.MapGet("/scope/department/{departmentId:guid}", async (Guid departmentId, IAccessScopeAccessor accessor,
            CancellationToken cancellationToken) =>
        {
            var scope = await accessor.GetAsync(cancellationToken);
            return scope?.CanSeeDepartment(departmentId) == true
                ? Microsoft.AspNetCore.Http.Results.Ok()
                : Microsoft.AspNetCore.Http.Results.NotFound();
        });
        await app.StartAsync();
        return app;
    }

    private static HttpClient CreateClient(WebApplication app, string role)
    {
        var client = app.GetTestClient();
        var key = new SymmetricSecurityKey(SigningKey.Key) { KeyId = SigningKey.Kid };
        var token = new JsonWebTokenHandler().CreateToken(new SecurityTokenDescriptor
        {
            Issuer = Settings.Issuer,
            Audience = Settings.Audience,
            Expires = DateTime.UtcNow.AddMinutes(15),
            SigningCredentials = new SigningCredentials(key, SecurityAlgorithms.HmacSha256),
            Claims = new Dictionary<string, object> { ["sub"] = UserId.ToString(), ["role"] = role }
        });
        client.DefaultRequestHeaders.Authorization = new AuthenticationHeaderValue("Bearer", token);
        return client;
    }

    private sealed class TestSessions(IdentitySessionState session) : IIdentitySessionReader
    {
        public Task<IdentitySessionState?> FindAsync(Guid userId, CancellationToken cancellationToken) =>
            Task.FromResult<IdentitySessionState?>(userId == UserId ? session : null);
    }
}
