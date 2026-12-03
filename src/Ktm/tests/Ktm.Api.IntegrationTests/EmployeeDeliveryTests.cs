using System.Net;
using System.Net.Http.Headers;
using System.Net.Http.Json;
using System.Text.Json;
using Ktm.Directory.Application;
using Ktm.Directory.Infrastructure;
using Ktm.Directory.Infrastructure.Import;
using Ktm.Identity.Application;
using Microsoft.AspNetCore.Hosting;
using Microsoft.AspNetCore.TestHost;
using Microsoft.EntityFrameworkCore;
using Microsoft.Extensions.Configuration;
using Microsoft.Extensions.DependencyInjection;
using Xunit;

namespace Ktm.Api.IntegrationTests;

public sealed class EmployeeDeliveryTests(IdentityFixture fixture) : IClassFixture<IdentityFixture>
{
    private const string AdminLogin = "delivery.admin";
    private const string TestPassword = "Synthetic-Delivery-Password-2026!";
    private const string EmployeeNumber = "BE03-DELIVERY-003";
    private const string PersonId = "999990013";

    [Fact]
    public async Task ImportedOrganizationSupportsAuthenticatedProfileCreationAndScopedAccess()
    {
        using var importFiles = new SyntheticImportFiles();
        using var factory = fixture.Factory.WithWebHostBuilder(builder =>
        {
            var configuration = new Dictionary<string, string?>
            {
                ["Identity:Providers:0"] = "local",
                ["Identity:Local:AdminLogin"] = AdminLogin,
                ["Identity:Local:AdminPassword"] = TestPassword
            };
            builder.ConfigureAppConfiguration(settings => settings.AddInMemoryCollection(configuration));
            foreach (var (key, value) in configuration)
                builder.UseSetting(key, value);
            builder.ConfigureTestServices(services => services.AddSingleton<ICameraDirectory, NoCameras>());
        });

        Guid managedDepartment;
        Guid childDepartment;
        Guid importedManager;
        Guid importedNeighbor;
        await using (var scope = factory.Services.CreateAsyncScope())
        {
            var importer = scope.ServiceProvider.GetRequiredService<DirectoryImportService>();
            var report = await importer.ImportAsync(importFiles.Path, null, false, TimeSpan.Zero,
                new Dictionary<string, string>(), default);
            Assert.Equal(4, report.Stats["departmentsCreated"]);
            Assert.Equal(2, report.Stats["employeesCreated"]);

            var directory = scope.ServiceProvider.GetRequiredService<DirectoryDbContext>();
            var managed = await directory.Departments.AsNoTracking().SingleAsync(department => department.Num == 902);
            managedDepartment = managed.Id;
            childDepartment = await directory.Departments.AsNoTracking().Where(department => department.Num == 903)
                .Select(department => department.Id).SingleAsync();
            importedManager = await EmployeeIdAsync(directory, "BE03-DELIVERY-001");
            importedNeighbor = await EmployeeIdAsync(directory, "BE03-DELIVERY-002");
            Assert.Equal(importedManager, managed.ManagerEmployeeId);
        }

        using var admin = factory.CreateClient();
        using var hr = factory.CreateClient();
        using var manager = factory.CreateClient();
        using var self = factory.CreateClient();
        await LoginAsync(admin, AdminLogin);
        await CreateAccountAsync(admin, "delivery.hr", IdentityRoles.Hr);
        await CreateAccountAsync(admin, "delivery.manager", IdentityRoles.Manager, importedManager);
        await LoginAsync(hr, "delivery.hr");
        await LoginAsync(manager, "delivery.manager");

        using var created = await hr.PostAsJsonAsync("/api/v1/employees", new
        {
            lastName = "Поставочный",
            firstName = "Проверочный",
            tabNumber = EmployeeNumber,
            departmentId = childDepartment,
            profile = new { workplace = "Испытательный пост" },
            identifiers = new[] { new { source = "skud", externalId = PersonId } }
        });
        Assert.Equal(HttpStatusCode.Created, created.StatusCode);
        var employee = await ReadAsync(created);
        var employeeId = employee.GetProperty("id").GetGuid();
        var employeePath = $"/api/v1/employees/{employeeId}";
        Assert.Equal(employeePath, created.Headers.Location?.OriginalString);
        Assert.False(employee.GetProperty("isPilot").GetBoolean());

        await using (var scope = factory.Services.CreateAsyncScope())
        {
            var directory = scope.ServiceProvider.GetRequiredService<IEmployeeDirectory>();
            var resolved = await directory.FindByIdentifierAsync("skud", PersonId, DateTimeOffset.UtcNow, default);
            Assert.NotNull(resolved);
            Assert.Equal(employeeId, resolved.Id);
            Assert.Equal(childDepartment, resolved.DepartmentId);
        }

        var managerProfile = await GetAsync(manager, "/api/v1/auth/me");
        var managerScope = managerProfile.GetProperty("scope");
        Assert.Equal("departments", managerScope.GetProperty("kind").GetString());
        Assert.Equal(managedDepartment, Assert.Single(managerScope.GetProperty("departmentIds").EnumerateArray()).GetGuid());
        Assert.Equal(new[] { "view", "history" }, managerProfile.GetProperty("rulesCapabilities")
            .EnumerateArray().Select(value => value.GetString()).ToArray());
        var rulesScope = managerProfile.GetProperty("rulesScope");
        Assert.Equal(managedDepartment, Assert.Single(rulesScope.GetProperty("departmentIds").EnumerateArray()).GetGuid());
        Assert.Equal("*", Assert.Single(rulesScope.GetProperty("roleIds").EnumerateArray()).GetString());
        var manageSearch = await GetAsync(manager, "/api/v1/employees/search");
        Assert.Equal(2, manageSearch.GetProperty("total").GetInt32());
        var visible = manageSearch.GetProperty("items").EnumerateArray().Select(item => item.GetProperty("id").GetGuid()).ToArray();
        Assert.Contains(employeeId, visible);
        Assert.DoesNotContain(importedNeighbor, visible);
        using var managerOutside = await manager.GetAsync($"/api/v1/employees/{importedNeighbor}");
        Assert.Equal(HttpStatusCode.NotFound, managerOutside.StatusCode);

        var selfAccountId = await CreateAccountAsync(admin, "delivery.employee", IdentityRoles.Employee, employeeId);
        await LoginAsync(self, "delivery.employee");
        var selfState = await GetAsync(self, "/api/v1/auth/me");
        Assert.Equal(employeeId, selfState.GetProperty("employeeId").GetGuid());
        Assert.Equal("self", selfState.GetProperty("scope").GetProperty("kind").GetString());
        Assert.Equal(employeeId, (await GetAsync(self, employeePath)).GetProperty("id").GetGuid());
        using var selfOutside = await self.GetAsync($"/api/v1/employees/{importedNeighbor}");
        Assert.Equal(HttpStatusCode.NotFound, selfOutside.StatusCode);

        var legacyUser = await GetAsync(admin, $"/api/v1/admin/users/{selfAccountId}");
        Assert.Equal(employeeId, legacyUser.GetProperty("employeeId").GetGuid());
        var legacy = await GetAsync(admin, "/api/v1/directory/employees");
        var legacyEmployee = Assert.Single(legacy.GetProperty("items").EnumerateArray(),
            item => item.GetProperty("id").GetGuid() == employeeId);
        Assert.Equal(childDepartment, legacyEmployee.GetProperty("departmentId").GetGuid());
        Assert.Equal("Поставочный Проверочный", legacyEmployee.GetProperty("displayName").GetString());
    }

    private static Task<Guid> EmployeeIdAsync(DirectoryDbContext directory, string tabNumber) =>
        directory.Employees.AsNoTracking().Where(employee => employee.TabNumber == tabNumber)
            .Select(employee => employee.Id).SingleAsync();

    private static async Task<Guid> CreateAccountAsync(HttpClient admin, string login, string role, Guid? employeeId = null)
    {
        using var response = await admin.PostAsJsonAsync("/api/v1/users", new
        {
            login, name = login, role, employeeId, password = TestPassword
        });
        Assert.Equal(HttpStatusCode.Created, response.StatusCode);
        return (await ReadAsync(response)).GetProperty("id").GetGuid();
    }

    private static async Task LoginAsync(HttpClient client, string login)
    {
        using var response = await client.PostAsJsonAsync("/api/v1/auth/login", new { login, secret = TestPassword });
        Assert.Equal(HttpStatusCode.OK, response.StatusCode);
        var token = (await ReadAsync(response)).GetProperty("accessToken").GetString();
        client.DefaultRequestHeaders.Authorization = new AuthenticationHeaderValue("Bearer", token);
    }

    private static async Task<JsonElement> GetAsync(HttpClient client, string uri)
    {
        using var response = await client.GetAsync(uri);
        Assert.Equal(HttpStatusCode.OK, response.StatusCode);
        return await ReadAsync(response);
    }

    private static async Task<JsonElement> ReadAsync(HttpResponseMessage response)
    {
        using var json = JsonDocument.Parse(await response.Content.ReadAsByteArrayAsync());
        return json.RootElement.Clone();
    }

    private sealed class NoCameras : ICameraDirectory
    {
        public Task<EmployeeCamera> GetAsync(Guid employeeId, CancellationToken cancellationToken) =>
            Task.FromResult(new EmployeeCamera(false, null, false));
    }

    private sealed class SyntheticImportFiles : IDisposable
    {
        internal SyntheticImportFiles()
        {
            Path = System.IO.Directory.CreateTempSubdirectory("ktm-delivery-").FullName;
            File.WriteAllText(System.IO.Path.Combine(Path, "departments.csv"), """
                ID;ID родителя;Наименование подразделения;Руководитель
                901;;Центр поставочного теста;
                902;901;Испытательное подразделение;Проверяющий И. М.
                903;902;Дочерний испытательный участок;
                920;901;Соседнее испытательное подразделение;
                """);
            File.WriteAllText(System.IO.Path.Combine(Path, "skud_links.csv"), """
                ID СКУД;Наименование (как в СКУД);Признак;Распределено в (КТМ)
                901;СКУД синтетического участка;Сопоставлено;Дочерний испытательный участок
                """);
            File.WriteAllText(System.IO.Path.Combine(Path, "employees.csv"), """
                Табельный номер;Сотрудник;Должность;ID КТМ;График работы;Состояние
                BE03-DELIVERY-001;Проверяющий Импортный Модельный;Руководитель теста;902;Обычный график работы;Работа
                BE03-DELIVERY-002;Смежный Импортный Модельный;Участник теста;920;Обычный график работы;Работа
                """);
        }

        internal string Path { get; }

        public void Dispose()
        {
            foreach (var name in new[] { "departments.csv", "skud_links.csv", "employees.csv" })
            {
                File.Delete(System.IO.Path.Combine(Path, name));
            }
            System.IO.Directory.Delete(Path);
        }
    }
}
