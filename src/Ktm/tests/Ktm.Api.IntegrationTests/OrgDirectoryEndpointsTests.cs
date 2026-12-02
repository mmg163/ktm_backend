using System.Net;
using System.Net.Http.Headers;
using System.Text.Json;
using Ktm.Identity.Application;
using Microsoft.AspNetCore.Hosting;
using Microsoft.AspNetCore.Mvc.Testing;
using Microsoft.IdentityModel.JsonWebTokens;
using Microsoft.IdentityModel.Tokens;
using Npgsql;
using Xunit;

namespace Ktm.Api.IntegrationTests;

public sealed class OrgDirectoryEndpointsTests(IdentityFixture fixture) : IClassFixture<IdentityFixture>
{
    private static readonly Guid Root = new("11111111-0000-0000-0000-000000000001");
    private static readonly Guid Managed = new("11111111-0000-0000-0000-000000000002");
    private static readonly Guid Child = new("11111111-0000-0000-0000-000000000003");
    private static readonly Guid Grandchild = new("11111111-0000-0000-0000-000000000005");
    private static readonly Guid Sibling = new("11111111-0000-0000-0000-000000000020");
    private static readonly Guid Inactive = new("11111111-0000-0000-0000-000000000004");
    private static readonly Guid ManagerEmployee = new("11111111-0000-0000-0000-000000000101");
    private const string Departments = "/api/v1/departments";

    [Fact]
    public async Task DirectoryRoutesApplyRolesScopesCountsFiltersAndValidation()
    {
        await SeedAsync();
        using var anonymous = fixture.Factory.CreateClient();
        using var employee = Client(IdentityRoles.Employee, 1);
        using var manager = Client(IdentityRoles.Manager, 2);
        using var withoutRoots = Client(IdentityRoles.Manager, 3);
        using var hr = Client(IdentityRoles.Hr, 4);
        using var executive = Client(IdentityRoles.Executive, 5);
        using var admin = Client(IdentityRoles.Admin, 6);

        await AssertProblemAsync(anonymous, Departments, HttpStatusCode.Unauthorized);
        foreach (var route in new[] { Departments, Departments + "/" + Managed, "/api/v1/job-roles", "/api/v1/work-schedules" })
        {
            await AssertProblemAsync(employee, route, HttpStatusCode.Forbidden);
        }

        foreach (var global in new[] { hr, executive, admin })
        {
            var tree = await GetAsync(global, Departments);
            var corporate = Assert.Single(tree.GetProperty("items").EnumerateArray());
            Assert.Equal(Root, corporate.GetProperty("id").GetGuid());
            Assert.Equal(3, corporate.GetProperty("employeesCountTotal").GetInt32());
        }

        var managerTree = await GetAsync(manager, Departments);
        var managed = Assert.Single(managerTree.GetProperty("items").EnumerateArray());
        Assert.Equal(Managed, managed.GetProperty("id").GetGuid());
        Assert.Equal(1, managed.GetProperty("employeesCount").GetInt32());
        Assert.Equal(2, managed.GetProperty("employeesCountTotal").GetInt32());
        Assert.Equal(Child, Assert.Single(managed.GetProperty("children").EnumerateArray()).GetProperty("id").GetGuid());
        Assert.Equal(new[] { "Корень", "Цех" }, managed.GetProperty("pathNames").EnumerateArray().Select(value => value.GetString()));
        Assert.Empty((await GetAsync(manager, Departments + "?parentId=" + Root)).GetProperty("items").EnumerateArray());

        var subtree = await GetAsync(manager, Departments + "?format=tree&parentId=" + Managed);
        var subtreeRoot = Assert.Single(subtree.GetProperty("items").EnumerateArray());
        Assert.Equal(Child, subtreeRoot.GetProperty("id").GetGuid());
        Assert.Equal(Grandchild, Assert.Single(subtreeRoot.GetProperty("children").EnumerateArray()).GetProperty("id").GetGuid());

        var direct = await GetAsync(hr, Departments + "?format=flat&includeInactive=true&parentId=" + Managed);
        Assert.Equal(2, direct.GetProperty("total").GetInt32());
        Assert.All(direct.GetProperty("items").EnumerateArray(), child => Assert.False(child.TryGetProperty("children", out _)));
        Assert.Contains(direct.GetProperty("items").EnumerateArray(), child => child.GetProperty("id").GetGuid() == Inactive &&
            !child.GetProperty("isActive").GetBoolean());

        var detail = await GetAsync(manager, Departments + "/" + Managed);
        Assert.Equal(ManagerEmployee, detail.GetProperty("manager").GetProperty("employeeId").GetGuid());
        Assert.Equal(new[] { Root, Managed }, detail.GetProperty("breadcrumbs").EnumerateArray().Select(node => node.GetProperty("id").GetGuid()));
        Assert.Equal(42, Assert.Single(detail.GetProperty("skudDepartments").EnumerateArray()).GetProperty("skudDepartmentId").GetInt32());
        Assert.Equal(2, detail.GetProperty("children").GetArrayLength());
        await AssertProblemAsync(manager, Departments + "/" + Sibling, HttpStatusCode.NotFound);
        await AssertProblemAsync(manager, Departments + "/" + Root, HttpStatusCode.NotFound);
        await AssertProblemAsync(withoutRoots, Departments + "/" + Managed, HttpStatusCode.NotFound);
        Assert.Empty((await GetAsync(withoutRoots, Departments)).GetProperty("items").EnumerateArray());

        var roles = await GetAsync(manager, "/api/v1/job-roles?category=production&q=оператор&pageSize=1&page=2");
        Assert.Equal(2, roles.GetProperty("total").GetInt32());
        Assert.Equal(2, roles.GetProperty("page").GetInt32());
        Assert.False(Assert.Single(roles.GetProperty("items").EnumerateArray()).GetProperty("isActive").GetBoolean());
        var literalQuery = await GetAsync(hr, "/api/v1/job-roles?q=%25");
        Assert.Equal(0, literalQuery.GetProperty("total").GetInt32());
        var workSchedules = await GetAsync(hr, "/api/v1/work-schedules");
        var schedule = Assert.Single(workSchedules.GetProperty("items").EnumerateArray());
        Assert.Equal("09:00:00", schedule.GetProperty("startTime").GetString());
        Assert.Equal(5, schedule.GetProperty("workdays").GetArrayLength());

        foreach (var invalid in new[]
        {
            Departments + "?format=bad", Departments + "?includeInactive=10", Departments + "?parentId=10",
            Departments + "/10", "/api/v1/job-roles?category=invalid", "/api/v1/job-roles?pageSize=101",
            "/api/v1/job-roles?page=2147483647"
        })
        {
            await AssertProblemAsync(hr, invalid, HttpStatusCode.BadRequest);
        }

        await AssertOpenApiAsync();
    }

    private async Task AssertOpenApiAsync()
    {
        using var development = fixture.Factory.WithWebHostBuilder(builder => builder.UseEnvironment("Development"));
        using var hr = Client(IdentityRoles.Hr, 4, development);
        var api = await GetAsync(hr, "/openapi/v1.json");
        var paths = api.GetProperty("paths");
        var list = paths.GetProperty(Departments).GetProperty("get");
        var variants = list.GetProperty("responses").GetProperty("200").GetProperty("content")
            .GetProperty("application/json").GetProperty("schema").GetProperty("oneOf");
        Assert.Equal(2, variants.GetArrayLength());
        Assert.Equal("boolean", list.GetProperty("parameters").EnumerateArray()
            .Single(parameter => parameter.GetProperty("name").GetString() == "includeInactive")
            .GetProperty("schema").GetProperty("type").GetString());
        foreach (var route in new[] { Departments, Departments + "/{id}", "/api/v1/job-roles", "/api/v1/work-schedules" })
        {
            var operation = paths.GetProperty(route).GetProperty("get");
            Assert.True(operation.GetProperty("security")[0].TryGetProperty("Bearer", out _));
            Assert.True(operation.GetProperty("responses").TryGetProperty("401", out _));
            Assert.True(operation.GetProperty("responses").TryGetProperty("403", out _));
        }
    }

    private HttpClient Client(string role, int user, WebApplicationFactory<Program>? factory = null)
    {
        var client = (factory ?? fixture.Factory).CreateClient();
        var key = new SymmetricSecurityKey(Enumerable.Range(1, 32).Select(value => (byte)value).ToArray()) { KeyId = "test-key" };
        var token = new JsonWebTokenHandler().CreateToken(new SecurityTokenDescriptor
        {
            Issuer = "ktm-integration-tests",
            Audience = "ktm-api-tests",
            Expires = DateTime.UtcNow.AddMinutes(15),
            SigningCredentials = new SigningCredentials(key, SecurityAlgorithms.HmacSha256),
            Claims = new Dictionary<string, object> { ["sub"] = UserId(user).ToString(), ["role"] = role }
        });
        client.DefaultRequestHeaders.Authorization = new AuthenticationHeaderValue("Bearer", token);
        return client;
    }

    private static Guid UserId(int user) => new(22222222, 0, 0, 0, 0, 0, 0, 0, 0, 0, (byte)user);

    private async Task SeedAsync()
    {
        await using var connection = new NpgsqlConnection(fixture.AdminConnectionString);
        await connection.OpenAsync();
        await using var command = new NpgsqlCommand("""
            INSERT INTO ktm.departments(id, num, parent_id, name, path, depth, is_active)
            VALUES (@root, 1, NULL, 'Корень', '/1/', 0, true),
                   (@managed, 2, @root, 'Цех', '/1/2/', 1, true),
                   (@child, 3, @managed, 'Участок', '/1/2/3/', 2, true),
                   (@grandchild, 5, @child, 'Пост', '/1/2/3/5/', 3, true),
                   (@sibling, 20, @root, 'Другой цех', '/1/20/', 1, true),
                   (@inactive, 4, @managed, 'Исключённый участок', '/1/2/4/', 2, false);
            INSERT INTO ktm.employees(id, department_id, last_name, full_name, full_name_norm, status)
            VALUES (@employee, @managed, 'Управляющий', 'Управляющий', 'управляющий', 'active'),
                   (gen_random_uuid(), @child, 'Оператор', 'Оператор', 'оператор', 'active'),
                   (gen_random_uuid(), @child, 'Архив', 'Архив', 'архив', 'archived'),
                   (gen_random_uuid(), @sibling, 'Техник', 'Техник', 'техник', 'active');
            UPDATE ktm.departments SET manager_employee_id = @employee WHERE id = @managed;
            INSERT INTO ktm.department_skud_links(skud_department_id, skud_name, department_id, status)
            VALUES (42, 'Цех СКУД', @managed, 'mapped');
            INSERT INTO ktm.job_roles(id, code, name, category, is_active)
            VALUES (gen_random_uuid(), 'operator-a', 'Оператор A', 'production', true),
                   (gen_random_uuid(), 'operator-b', 'Оператор B', 'production', false),
                   (gen_random_uuid(), 'warehouse-a', 'Оператор склада', 'warehouse', true);
            INSERT INTO ktm.work_schedules(id, code, name, kind, start_time, end_time, workdays, is_active)
            VALUES (gen_random_uuid(), 'day', 'Дневной', 'fixed', '09:00', '18:00', ARRAY[1,2,3,4,5]::smallint[], true),
                   (gen_random_uuid(), 'old', 'Старый', 'shift', NULL, NULL, NULL, false);
            INSERT INTO ktm.users(id, provider, external_id, login, display_name, employee_id)
            SELECT item.id, 'local', item.id::text, item.id::text, item.role_id::text, item.employee_id
            FROM unnest(@users::uuid[], @roles::uuid[], @employees::uuid[]) AS item(id, role_id, employee_id);
            INSERT INTO ktm.user_role_assignments(id, user_id, role_id, scope_kind, is_primary)
            SELECT gen_random_uuid(), item.id, item.role_id, 'global', true
            FROM unnest(@users::uuid[], @roles::uuid[]) AS item(id, role_id);
            """, connection);
        command.Parameters.AddWithValue("root", Root);
        command.Parameters.AddWithValue("managed", Managed);
        command.Parameters.AddWithValue("child", Child);
        command.Parameters.AddWithValue("grandchild", Grandchild);
        command.Parameters.AddWithValue("sibling", Sibling);
        command.Parameters.AddWithValue("inactive", Inactive);
        command.Parameters.AddWithValue("employee", ManagerEmployee);
        command.Parameters.AddWithValue("users", Enumerable.Range(1, 6).Select(UserId).ToArray());
        command.Parameters.AddWithValue("roles", new[]
        {
            IdentityRoles.EmployeeId, IdentityRoles.ManagerId, IdentityRoles.ManagerId,
            IdentityRoles.HrId, IdentityRoles.ExecutiveId, IdentityRoles.AdminId
        });
        command.Parameters.AddWithValue("employees", NpgsqlTypes.NpgsqlDbType.Array | NpgsqlTypes.NpgsqlDbType.Uuid,
            new Guid?[] { null, ManagerEmployee, null, null, null, null });
        await command.ExecuteNonQueryAsync();
    }

    private static async Task<JsonElement> GetAsync(HttpClient client, string path)
    {
        using var response = await client.GetAsync(path);
        response.EnsureSuccessStatusCode();
        return await ReadAsync(response);
    }

    private static async Task AssertProblemAsync(HttpClient client, string path, HttpStatusCode status)
    {
        using var response = await client.GetAsync(path);
        Assert.Equal(status, response.StatusCode);
        Assert.Equal("application/problem+json", response.Content.Headers.ContentType?.MediaType);
        var problem = await ReadAsync(response);
        Assert.Equal((int)status, problem.GetProperty("status").GetInt32());
        Assert.False(string.IsNullOrWhiteSpace(problem.GetProperty("traceId").GetString()));
    }

    private static async Task<JsonElement> ReadAsync(HttpResponseMessage response)
    {
        using var document = JsonDocument.Parse(await response.Content.ReadAsStringAsync());
        return document.RootElement.Clone();
    }
}
