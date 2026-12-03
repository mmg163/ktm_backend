using System.Net;
using System.Net.Http.Headers;
using System.Net.Http.Json;
using System.Text;
using System.Text.Json;
using Ktm.Api.Access;
using Ktm.Directory.Infrastructure;
using Ktm.Identity.Application;
using Ktm.Identity.Infrastructure;
using Microsoft.EntityFrameworkCore;
using Microsoft.Extensions.DependencyInjection;
using Xunit;

namespace Ktm.Api.IntegrationTests;

public sealed class EmployeeWriteApiTests(IdentityFixture fixture) : IClassFixture<IdentityFixture>
{
    [Fact]
    public async Task HrAndAdminManageProfilesDuplicatesAndArchiveWithTransactionalAudit()
    {
        await using var di = fixture.Factory.Services.CreateAsyncScope();
        var directory = di.ServiceProvider.GetRequiredService<DirectoryDbContext>();
        var identity = di.ServiceProvider.GetRequiredService<IdentityDbContext>();
        var issuer = di.ServiceProvider.GetRequiredService<IAccessTokenIssuer>();
        var now = DateTime.SpecifyKind(DateTime.UtcNow, DateTimeKind.Unspecified);
        var department = new DepartmentEntity { Id = Guid.NewGuid(), Num = 41, Path = "/41/", Name = "Production", CreatedAt = now, UpdatedAt = now };
        directory.Departments.Add(department);
        await directory.SaveChangesAsync();

        using var hr = await Client(IdentityRoles.HrId);
        using var admin = await Client(IdentityRoles.AdminId);
        var request = new CreateEmployeeRequest
        {
            LastName = "Example",
            FirstName = "Technical",
            TabNumber = "0007",
            DepartmentId = department.Id,
            Profile = new EmployeeProfileInput { Workplace = "Workshop", Note = "internal-note-unchanged" },
            Identifiers = [new("skud", "00311")]
        };
        using var created = await hr.PostAsJsonAsync("/api/v1/employees", request);
        Assert.Equal(HttpStatusCode.Created, created.StatusCode);
        var employee = (await Read(created)).GetProperty("id").GetGuid();
        var path = $"/api/v1/employees/{employee:D}";
        Assert.Equal(path, created.Headers.Location?.OriginalString);

        using var badTab = await hr.PostAsJsonAsync("/api/v1/employees", request with { ConfirmDuplicate = true });
        await AssertProblem(badTab, "duplicate-tab-number");
        using var duplicate = await hr.PostAsJsonAsync("/api/v1/employees", request with { TabNumber = "0008", Identifiers = null });
        var conflict = await AssertProblem(duplicate, "possible-duplicate");
        Assert.Equal(employee, Assert.Single(conflict.GetProperty("candidates").EnumerateArray()).GetProperty("id").GetGuid());

        using var accepted = await hr.PostAsJsonAsync("/api/v1/employees",
            request with { TabNumber = "0008", Identifiers = [new("skud", "00312")], ConfirmDuplicate = true });
        Assert.Equal(HttpStatusCode.Created, accepted.StatusCode);
        var confirmed = await Read(accepted);
        var duplicateId = confirmed.GetProperty("id").GetGuid();
        var duplicatePath = $"/api/v1/employees/{duplicateId:D}";

        await directory.Database.ExecuteSqlRawAsync("""
            INSERT INTO ktm.events(event_id, source, source_event_id, occurred_at, received_at, event_type,
                                   external_person_id, trust, payload, schema_version)
            VALUES (gen_random_uuid(), 'skud', 'employee-duplicate-earlier', statement_timestamp() AT TIME ZONE 'UTC',
                    statement_timestamp() AT TIME ZONE 'UTC', 'skud.test', '00311', 100, jsonb_build_object(), 1),
                   (gen_random_uuid(), 'skud', 'employee-duplicate-later',
                    (statement_timestamp() AT TIME ZONE 'UTC') + interval '1 second',
                    statement_timestamp() AT TIME ZONE 'UTC', 'skud.test', '00312', 100, jsonb_build_object(), 1)
            """);
        using var byLatestEvent = await hr.GetAsync("/api/v1/employees/duplicates");
        Assert.Equal(HttpStatusCode.OK, byLatestEvent.StatusCode);
        var recentGroup = Assert.Single((await Read(byLatestEvent)).GetProperty("groups").EnumerateArray());
        var recentEntries = recentGroup.GetProperty("employees").EnumerateArray().ToArray();
        Assert.Equal(2, recentEntries.Length);
        Assert.All(recentEntries, item => Assert.True(item.GetProperty("hasSkudIdentifier").GetBoolean()));
        var recent = Assert.Single(recentEntries, item => item.GetProperty("suggestedPrimary").GetBoolean());
        var earlier = Assert.Single(recentEntries, item => !item.GetProperty("suggestedPrimary").GetBoolean());
        Assert.Equal(duplicateId, recent.GetProperty("id").GetGuid());
        Assert.True(recent.GetProperty("lastSkudEventAt").GetDateTimeOffset() >
                    earlier.GetProperty("lastSkudEventAt").GetDateTimeOffset());

        using var markBlocked = await admin.PostAsJsonAsync(duplicatePath + "/mark-duplicate", new { duplicateOfId = employee });
        await AssertProblem(markBlocked, "identifier-taken");
        var identifierId = Assert.Single(confirmed.GetProperty("identifiers").EnumerateArray()).GetProperty("id").GetGuid();
        using var closed = await hr.DeleteAsync(duplicatePath + "/identifiers/" + identifierId);
        Assert.Equal(HttpStatusCode.OK, closed.StatusCode);
        Assert.NotEqual(JsonValueKind.Null, Assert.Single((await Read(closed)).GetProperty("identifiers").EnumerateArray()).GetProperty("validTo").ValueKind);

        using var assigned = await hr.PostAsJsonAsync(duplicatePath + "/identifiers", new { source = "isecure", externalId = "test-thin-client" });
        Assert.Equal(HttpStatusCode.OK, assigned.StatusCode);
        using var duplicates = await hr.GetAsync("/api/v1/employees/duplicates");
        Assert.Equal(HttpStatusCode.OK, duplicates.StatusCode);
        var group = Assert.Single((await Read(duplicates)).GetProperty("groups").EnumerateArray());
        var suggested = Assert.Single(group.GetProperty("employees").EnumerateArray(), item => item.GetProperty("suggestedPrimary").GetBoolean());
        Assert.Equal(employee, suggested.GetProperty("id").GetGuid());

        using var marked = await admin.PostAsJsonAsync(duplicatePath + "/mark-duplicate", new { duplicateOfId = employee });
        Assert.Equal(HttpStatusCode.OK, marked.StatusCode);
        using var original = await hr.GetAsync(path);
        var originalIdentifiers = (await Read(original)).GetProperty("identifiers").EnumerateArray();
        Assert.Contains(originalIdentifiers, item => item.GetProperty("source").GetString() == "isecure" &&
            item.GetProperty("validTo").ValueKind == JsonValueKind.Null);

        using var pilotBlocked = await Patch(hr, path, """{"isPilot":true}""");
        Assert.Equal(HttpStatusCode.Forbidden, pilotBlocked.StatusCode);
        using var pilot = await Patch(admin, path, """{"isPilot":true}""");
        Assert.Equal(HttpStatusCode.OK, pilot.StatusCode);
        Assert.True((await Read(pilot)).GetProperty("isPilot").GetBoolean());

        using var outdated = await Patch(hr, path, """{"expectedUpdatedAt":"2020-01-01T00:00:00Z","positionTitle":"New"}""");
        await AssertProblem(outdated, "concurrent-update");
        using var changed = await Patch(hr, path, """{"profile":{"workplace":null,"note":"private-new-note"}}""");
        Assert.Equal(HttpStatusCode.OK, changed.StatusCode);
        var changedCard = await Read(changed);
        Assert.Equal("private-new-note", changedCard.GetProperty("profile").GetProperty("note").GetString());
        Assert.Equal(JsonValueKind.Null, changedCard.GetProperty("profile").GetProperty("workplace").ValueKind);

        using var linked = await Client(IdentityRoles.EmployeeId, employee);
        using var archived = await hr.PostAsJsonAsync(path + "/archive",
            new ArchiveEmployeeRequest(DateOnly.FromDateTime(DateTime.UtcNow), "test archive"));
        Assert.Equal(HttpStatusCode.OK, archived.StatusCode);
        var archiveCard = await Read(archived);
        Assert.Equal("dismissed", archiveCard.GetProperty("status").GetProperty("code").GetString());
        Assert.Equal("linked_user_active", Assert.Single(archiveCard.GetProperty("warnings").EnumerateArray()).GetString());
        using var self = await linked.GetAsync(path);
        Assert.Equal(HttpStatusCode.OK, self.StatusCode);
        using var restoreDenied = await hr.PostAsync(path + "/restore", null);
        Assert.Equal(HttpStatusCode.Forbidden, restoreDenied.StatusCode);
        using var restored = await admin.PostAsync(path + "/restore", null);
        Assert.Equal(HttpStatusCode.OK, restored.StatusCode);
        Assert.Equal("active", (await Read(restored)).GetProperty("employmentStatus").GetString());

        using var search = await hr.GetAsync("/api/v1/employees/search?q=Example");
        Assert.Equal(HttpStatusCode.OK, search.StatusCode);
        Assert.Equal(employee, Assert.Single((await Read(search)).GetProperty("items").EnumerateArray()).GetProperty("id").GetGuid());

        var auditRows = await identity.Database.SqlQuery<string>($"""
            SELECT event.action || ':' || COALESCE(event.after::text, '') AS "Value"
            FROM ktm.audit_events event
            WHERE event.target_id = {employee.ToString()}
            """).ToListAsync();
        Assert.Contains(auditRows, value => value.StartsWith("employee.create:"));
        Assert.Contains(auditRows, value => value.StartsWith("employee.update:") && value.Contains("noteChanged"));
        Assert.Contains(auditRows, value => value.StartsWith("employee.archive:"));
        Assert.Contains(auditRows, value => value.StartsWith("employee.restore:"));
        Assert.DoesNotContain(auditRows, value => value.Contains("private-new-note") || value.Contains("internal-note-unchanged"));

        async Task<HttpClient> Client(Guid roleId, Guid? employeeId = null)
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
            var access = issuer.Issue(new IdentityUser(id, login, "local", login, login, [], employeeId, true, null,
                Role: IdentityRoles.FromPrimaryAssignment(roleId)), DateTimeOffset.UtcNow);
            var client = fixture.Factory.CreateClient();
            client.DefaultRequestHeaders.Authorization = new AuthenticationHeaderValue("Bearer", access.Value);
            return client;
        }
    }

    private static async Task<HttpResponseMessage> Patch(HttpClient client, string path, string json)
    {
        using var body = new StringContent(json, Encoding.UTF8, "application/merge-patch+json");
        return await client.PatchAsync(path, body);
    }

    private static async Task<JsonElement> AssertProblem(HttpResponseMessage response, string code)
    {
        Assert.Equal(HttpStatusCode.Conflict, response.StatusCode);
        Assert.Equal("application/problem+json", response.Content.Headers.ContentType?.MediaType);
        var json = await Read(response);
        Assert.Equal("/problems/" + code, json.GetProperty("type").GetString());
        return json;
    }

    private static async Task<JsonElement> Read(HttpResponseMessage response)
    {
        using var json = JsonDocument.Parse(await response.Content.ReadAsStringAsync());
        return json.RootElement.Clone();
    }
}
