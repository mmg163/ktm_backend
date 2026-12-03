using System.Net;
using System.Net.Http.Headers;
using System.Text.Json;
using Ktm.Directory.Infrastructure;
using Ktm.Identity.Application;
using Ktm.Identity.Infrastructure;
using Microsoft.AspNetCore.Hosting;
using Microsoft.Extensions.DependencyInjection;
using Xunit;

namespace Ktm.Api.IntegrationTests;

public sealed class EmployeeReadApiTests(IdentityFixture fixture) : IClassFixture<IdentityFixture>
{
    [Fact]
    public async Task RuntimeOpenApiDeclaresTheEmployeeOperationsAndProblemResponses()
    {
        await using var application = fixture.Factory.WithWebHostBuilder(builder => builder.UseEnvironment("Development"));
        using var client = application.CreateClient();
        await using var di = application.Services.CreateAsyncScope();
        var identity = di.ServiceProvider.GetRequiredService<IdentityDbContext>();
        var issuer = di.ServiceProvider.GetRequiredService<IAccessTokenIssuer>();
        var user = Guid.NewGuid();
        var login = user.ToString();
        identity.Users.Add(new UserEntity { Id = user, Login = login, Provider = "local", ExternalId = login, DisplayName = login, Active = true });
        await identity.SaveChangesAsync();
        var token = issuer.Issue(new IdentityUser(user, login, "local", login, login, [], null, true, null), DateTimeOffset.UtcNow);
        client.DefaultRequestHeaders.Authorization = new AuthenticationHeaderValue("Bearer", token.Value);
        using var document = JsonDocument.Parse(await client.GetStringAsync("/openapi/v1.json"));
        var actualPaths = document.RootElement.GetProperty("paths");
        var contractPath = Path.Combine(Ktm.DataSaver.IntegrationTests.Postgres.DatabaseProvisioner.RepositoryRoot(),
            "docs", "api", "employees.openapi.json");
        using var expected = JsonDocument.Parse(await File.ReadAllTextAsync(contractPath));

        foreach (var route in expected.RootElement.GetProperty("paths").EnumerateObject())
        {
            var actualRoute = actualPaths.GetProperty(route.Name);
            foreach (var operation in route.Value.EnumerateObject().Where(item => item.Value.ValueKind == JsonValueKind.Object))
            {
                var actualOperation = actualRoute.GetProperty(operation.Name);
                Assert.True(actualOperation.TryGetProperty("security", out var security));
                Assert.NotEmpty(security.EnumerateArray());
                var responses = actualOperation.GetProperty("responses");
                foreach (var status in operation.Value.GetProperty("responses").EnumerateObject())
                    Assert.True(responses.TryGetProperty(status.Name, out _), $"{operation.Name} {route.Name} lacks {status.Name}");
            }
        }
        var patch = actualPaths.GetProperty("/api/v1/employees/{employee_id}").GetProperty("patch");
        Assert.True(patch.GetProperty("requestBody").GetProperty("content").TryGetProperty("application/merge-patch+json", out _));
    }

    [Fact]
    public async Task EmployeeSearchAndCardApplyRoleAndScopeInPostgres()
    {
        await using var di = fixture.Factory.Services.CreateAsyncScope();
        var directory = di.ServiceProvider.GetRequiredService<DirectoryDbContext>();
        var identity = di.ServiceProvider.GetRequiredService<IdentityDbContext>();
        var tokenIssuer = di.ServiceProvider.GetRequiredService<IAccessTokenIssuer>();
        var timestamp = DateTime.SpecifyKind(DateTime.UtcNow, DateTimeKind.Unspecified);
        var managerEmployee = Employee("Manager", "One", null);
        var root = Department(1, null, "/1/", 0, "Production", managerEmployee.Id);
        var child = Department(2, root.Id, "/1/2/", 1, "Paint");
        var other = Department(12, null, "/12/", 0, "Outside");
        var own = Employee("Ёлкин", "Иван", child.Id);
        var outside = Employee("Ёлкин", "Иван", other.Id);
        directory.Employees.Add(managerEmployee);
        await directory.SaveChangesAsync();
        directory.Departments.AddRange(root, child, other);
        await directory.SaveChangesAsync();
        directory.Employees.AddRange(own, outside);
        directory.EmployeeProfiles.Add(new EmployeeProfileEntity
        {
            EmployeeId = own.Id, Note = "restricted", Workplace = "test", UpdatedAt = timestamp
        });
        directory.EmployeeIdentifiers.Add(new EmployeeIdentifierEntity
        {
            Id = Guid.NewGuid(), EmployeeId = own.Id, Source = "skud", ExternalId = "007",
            ValidFrom = timestamp, CreatedAt = timestamp
        });
        await directory.SaveChangesAsync();

        using var manager = await Client(IdentityRoles.ManagerId, managerEmployee.Id);
        using var employee = await Client(IdentityRoles.EmployeeId, own.Id);
        using var hr = await Client(IdentityRoles.HrId, null);
        using var managerSearch = await manager.GetAsync("/api/v1/employees/search?q=%D0%98%D0%B2%D0%B0%D0%BD%20%D0%95%D0%BB%D0%BA%D0%B8%D0%BD");
        Assert.Equal(HttpStatusCode.OK, managerSearch.StatusCode);
        using var scoped = JsonDocument.Parse(await managerSearch.Content.ReadAsStringAsync());
        Assert.Equal(1, scoped.RootElement.GetProperty("total").GetInt32());
        var result = Assert.Single(scoped.RootElement.GetProperty("items").EnumerateArray());
        Assert.Equal(own.Id, result.GetProperty("id").GetGuid());
        Assert.Equal(@"Production\Paint", result.GetProperty("department").GetProperty("pathText").GetString());
        Assert.Equal("no_data", result.GetProperty("rating").GetProperty("dataStatus").GetString());

        using var filtered = await hr.GetAsync($"/api/v1/employees/search?departmentIds={root.Id}&q=Production");
        Assert.Equal(HttpStatusCode.OK, filtered.StatusCode);
        using var byAncestor = JsonDocument.Parse(await filtered.Content.ReadAsStringAsync());
        Assert.Equal(own.Id, Assert.Single(byAncestor.RootElement.GetProperty("items").EnumerateArray()).GetProperty("id").GetGuid());

        using var descendants = await hr.GetAsync($"/api/v1/employees/search?departmentIds={root.Id}&departmentIds={other.Id}&sort=department&pageSize=1");
        Assert.Equal(HttpStatusCode.OK, descendants.StatusCode);
        using var page = JsonDocument.Parse(await descendants.Content.ReadAsStringAsync());
        Assert.Equal(2, page.RootElement.GetProperty("totalPages").GetInt32());
        Assert.Single(page.RootElement.GetProperty("items").EnumerateArray());

        using var badQuery = await hr.GetAsync("/api/v1/employees/search?q=x&page=0");
        Assert.Equal(HttpStatusCode.BadRequest, badQuery.StatusCode);
        Assert.Equal("application/problem+json", badQuery.Content.Headers.ContentType?.MediaType);
        using var problem = JsonDocument.Parse(await badQuery.Content.ReadAsStringAsync());
        Assert.True(problem.RootElement.GetProperty("errors").TryGetProperty("q", out _));
        Assert.True(problem.RootElement.TryGetProperty("traceId", out _));

        using var employeeSearch = await employee.GetAsync("/api/v1/employees/search");
        using var hidden = await employee.GetAsync($"/api/v1/employees/{outside.Id}");
        using var outsideManager = await manager.GetAsync($"/api/v1/employees/{outside.Id}");
        Assert.Equal(HttpStatusCode.Forbidden, employeeSearch.StatusCode);
        Assert.Equal(HttpStatusCode.NotFound, hidden.StatusCode);
        Assert.Equal(HttpStatusCode.NotFound, outsideManager.StatusCode);

        using var ownResponse = await employee.GetAsync($"/api/v1/employees/{own.Id}");
        Assert.Equal(HttpStatusCode.OK, ownResponse.StatusCode);
        using var ownCard = JsonDocument.Parse(await ownResponse.Content.ReadAsStringAsync());
        Assert.Equal(own.Id, ownCard.RootElement.GetProperty("id").GetGuid());
        Assert.False(ownCard.RootElement.GetProperty("profile").TryGetProperty("note", out _));
        Assert.False(ownCard.RootElement.TryGetProperty("identifiers", out _));
        Assert.False(ownCard.RootElement.TryGetProperty("linkedUser", out _));

        using var hrResponse = await hr.GetAsync($"/api/v1/employees/{own.Id}");
        Assert.Equal(HttpStatusCode.OK, hrResponse.StatusCode);
        using var hrCard = JsonDocument.Parse(await hrResponse.Content.ReadAsStringAsync());
        Assert.Equal("restricted", hrCard.RootElement.GetProperty("profile").GetProperty("note").GetString());
        Assert.Equal("007", Assert.Single(hrCard.RootElement.GetProperty("identifiers").EnumerateArray()).GetProperty("externalId").GetString());

        EmployeeEntity Employee(string last, string first, Guid? departmentId) => new()
        {
            Id = Guid.NewGuid(), DepartmentId = departmentId, LastName = last, FirstName = first,
            FullName = last + " " + first, FullNameNorm = Ktm.Directory.Application.DirectoryNormalization.FullName(last + " " + first),
            CreatedAt = timestamp, UpdatedAt = timestamp
        };

        DepartmentEntity Department(int num, Guid? parent, string path, short depth, string name, Guid? managerId = null) => new()
        {
            Id = Guid.NewGuid(), Num = num, ParentId = parent, Path = path, Depth = depth, Name = name,
            ManagerEmployeeId = managerId, CreatedAt = timestamp, UpdatedAt = timestamp
        };

        async Task<HttpClient> Client(Guid roleId, Guid? employeeId)
        {
            var id = Guid.NewGuid();
            var login = id.ToString();
            identity.Users.Add(new UserEntity
            {
                Id = id, Login = login, Provider = "local", ExternalId = login, DisplayName = login, Active = true, EmployeeId = employeeId
            });
            await identity.SaveChangesAsync();
            identity.UserRoleAssignments.Add(new UserRoleAssignmentEntity
            {
                Id = Guid.NewGuid(), UserId = id, RoleId = roleId, ScopeKind = "global", IsPrimary = true
            });
            await identity.SaveChangesAsync();
            var access = tokenIssuer.Issue(
                new IdentityUser(id, login, "local", login, login, [], employeeId, true, null,
                    Role: IdentityRoles.FromPrimaryAssignment(roleId)), DateTimeOffset.UtcNow);
            var client = fixture.Factory.CreateClient();
            client.DefaultRequestHeaders.Authorization = new AuthenticationHeaderValue("Bearer", access.Value);
            return client;
        }
    }
}
