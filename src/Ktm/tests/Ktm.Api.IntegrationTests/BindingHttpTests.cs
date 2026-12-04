using System.Net;
using System.Net.Http.Headers;
using System.Net.Http.Json;
using System.Text.Json;
using Ktm.Api.Access;
using Ktm.Binding.Infrastructure;
using Ktm.Directory.Infrastructure;
using Ktm.Identity.Application;
using Ktm.Identity.Infrastructure;
using Microsoft.EntityFrameworkCore;
using Microsoft.Extensions.DependencyInjection;
using Npgsql;
using Xunit;

namespace Ktm.Api.IntegrationTests;

public sealed class BindingSummaryTests(IdentityFixture fixture) : IClassFixture<IdentityFixture>
{
    [Fact]
    public async Task SummaryUsesCurrentVersionsAndTwentyFourHourWindowRegardlessOfPageFilter()
    {
        var now = new DateTimeOffset(2030, 1, 3, 0, 0, 0, TimeSpan.Zero);
        await using var scope = fixture.Factory.Services.CreateAsyncScope();
        var binding = scope.ServiceProvider.GetRequiredService<BindingAdminDbContext>();
        var directory = scope.ServiceProvider.GetRequiredService<DirectoryDbContext>();
        var service = new BindingQueueService(binding, directory, new FixedClock(now));
        var from = now.AddDays(-7);
        var empty = await service.ListAsync("1c-do", null, from, now, 1, 20, CancellationToken.None);
        Assert.Equal(new BindingSummary(0, 0, 0), empty.Summary);

        var since = BindingApiService.DatabaseTime(now.AddHours(-24));
        var until = BindingApiService.DatabaseTime(now);
        var sql = binding.CurrentBindings.Where(item => item.OccurredAt >= since && item.OccurredAt < until)
            .GroupBy(item => item.Status).Select(group => new { group.Key, Count = group.LongCount() }).ToQueryString();
        Assert.Contains("GROUP BY", sql, StringComparison.OrdinalIgnoreCase);
        Assert.Contains("count(", sql, StringComparison.OrdinalIgnoreCase);

        await using var connection = new NpgsqlConnection(fixture.AdminConnectionString);
        await connection.OpenAsync();
        await using var seed = new NpgsqlCommand("""
            INSERT INTO ktm.employees(id, last_name, full_name, full_name_norm, status)
            VALUES ('aaaaaaaa-0000-0000-0000-000000000001', 'Тест', 'Тест', 'тест', 'active');
            INSERT INTO ktm.events(event_id, source, source_event_id, occurred_at, received_at, event_type,
                                   external_person_id, trust, payload, schema_version)
            VALUES ('bbbbbbbb-0000-0000-0000-000000000001', 'skud', 'summary-bound', timestamp '2030-01-02 12:00',
                    timestamp '2030-01-02 12:00', 'skud.test', 'p1', 100, '{}', 1),
                   ('bbbbbbbb-0000-0000-0000-000000000002', 'cv', 'summary-ambiguous', timestamp '2030-01-02 00:00',
                    timestamp '2030-01-02 00:00', 'cv.test', 'p2', 100, '{}', 1),
                   ('bbbbbbbb-0000-0000-0000-000000000003', 'skud', 'summary-unmatched', timestamp '2030-01-02 14:00',
                    timestamp '2030-01-02 14:00', 'skud.test', 'p3', 100, '{}', 1),
                   ('bbbbbbbb-0000-0000-0000-000000000004', 'skud', 'summary-old', timestamp '2030-01-01 23:59',
                    timestamp '2030-01-01 23:59', 'skud.test', 'p4', 100, '{}', 1),
                   ('bbbbbbbb-0000-0000-0000-000000000005', 'skud', 'summary-upper-bound', timestamp '2030-01-03 00:00',
                    timestamp '2030-01-03 00:00', 'skud.test', 'p5', 100, '{}', 1);
            INSERT INTO ktm.event_bindings(event_id, occurred_at, version, status, employee_id, rule_kind, reason, bound_at)
            VALUES ('bbbbbbbb-0000-0000-0000-000000000001', timestamp '2030-01-02 12:00', 1, 'unmatched', NULL, 'none', 'identifier_not_found', timestamp '2030-01-02 12:00'),
                   ('bbbbbbbb-0000-0000-0000-000000000001', timestamp '2030-01-02 12:00', 2, 'bound', 'aaaaaaaa-0000-0000-0000-000000000001', 'identifier', 'ok', timestamp '2030-01-02 12:00'),
                   ('bbbbbbbb-0000-0000-0000-000000000002', timestamp '2030-01-02 00:00', 1, 'ambiguous', NULL, 'identifier', 'identifier_conflict', timestamp '2030-01-02 00:00'),
                   ('bbbbbbbb-0000-0000-0000-000000000003', timestamp '2030-01-02 14:00', 1, 'unmatched', NULL, 'none', 'identifier_not_found', timestamp '2030-01-02 14:00'),
                   ('bbbbbbbb-0000-0000-0000-000000000004', timestamp '2030-01-01 23:59', 1, 'unmatched', NULL, 'none', 'identifier_not_found', timestamp '2030-01-01 23:59'),
                   ('bbbbbbbb-0000-0000-0000-000000000005', timestamp '2030-01-03 00:00', 1, 'unmatched', NULL, 'none', 'identifier_not_found', timestamp '2030-01-03 00:00');
            """, connection);
        await seed.ExecuteNonQueryAsync();

        var filtered = await service.ListAsync("1c-do", "unmatched", from, now, 1, 20, CancellationToken.None);
        Assert.Empty(filtered.Items);
        Assert.Equal(new BindingSummary(1, 1, 1), filtered.Summary);
    }

    private sealed class FixedClock(DateTimeOffset now) : TimeProvider
    {
        public override DateTimeOffset GetUtcNow() => now;
    }
}

public sealed class BindingHttpTests(IdentityFixture fixture) : IClassFixture<IdentityFixture>
{
    [Fact]
    public async Task GeneratedOpenApiMatchesBindingErrorAndFilterContract()
    {
        using var factory = fixture.Factory.WithWebHostBuilder(builder => builder.UseSetting("OpenApi:Enabled", "true"));
        using var client = factory.CreateClient();
        using var actual = JsonDocument.Parse(await client.GetStringAsync("/openapi/v1.json"));
        var contractPath = Path.Combine(Ktm.DataSaver.IntegrationTests.Postgres.DatabaseProvisioner.RepositoryRoot(),
            "docs", "api", "binding.openapi.json");
        using var expected = JsonDocument.Parse(await File.ReadAllTextAsync(contractPath));

        var operations = new[]
        {
            (Path: "/api/v1/binding-rules", Method: "get"),
            (Path: "/api/v1/binding-rules", Method: "post"),
            (Path: "/api/v1/binding-rules/{id}", Method: "put"),
            (Path: "/api/v1/binding-rules/{id}", Method: "delete"),
            (Path: "/api/v1/bindings/unmatched", Method: "get"),
            (Path: "/api/v1/bindings/resolve", Method: "post")
        };
        foreach (var (path, method) in operations)
        {
            var response = actual.RootElement.GetProperty("paths").GetProperty(path).GetProperty(method)
                .GetProperty("responses").GetProperty("503");
            var resolved = Dereference(actual.RootElement, response);
            Assert.True(resolved.GetProperty("content").TryGetProperty("application/problem+json", out _),
                $"{method.ToUpperInvariant()} {path} must declare 503 application/problem+json");
        }

        foreach (var path in new[] { "/api/v1/binding-rules", "/api/v1/bindings/unmatched" })
        {
            var expectedParameters = expected.RootElement.GetProperty("paths").GetProperty(path).GetProperty("get")
                .GetProperty("parameters").EnumerateArray()
                .Select(parameter => Dereference(expected.RootElement, parameter))
                .ToDictionary(parameter => parameter.GetProperty("name").GetString()!, StringComparer.Ordinal);
            var actualParameters = actual.RootElement.GetProperty("paths").GetProperty(path).GetProperty("get")
                .GetProperty("parameters").EnumerateArray()
                .Select(parameter => Dereference(actual.RootElement, parameter))
                .Where(parameter => parameter.GetProperty("in").GetString() == "query")
                .ToDictionary(parameter => parameter.GetProperty("name").GetString()!, StringComparer.Ordinal);
            Assert.Equal(expectedParameters.Keys.Order(StringComparer.Ordinal), actualParameters.Keys.Order(StringComparer.Ordinal));
            foreach (var (name, expectedParameter) in expectedParameters)
            {
                var expectedSchema = Dereference(expected.RootElement, expectedParameter.GetProperty("schema"));
                var actualSchema = Dereference(actual.RootElement, actualParameters[name].GetProperty("schema"));
                foreach (var property in new[] { "type", "format", "default", "minimum", "maximum", "minLength", "maxLength", "pattern" })
                {
                    var hasExpected = expectedSchema.TryGetProperty(property, out var expectedValue);
                    var hasActual = actualSchema.TryGetProperty(property, out var actualValue);
                    Assert.True(hasExpected == hasActual, $"{path} {name} schema differs for {property}");
                    if (hasExpected)
                        Assert.Equal(expectedValue.ToString(), actualValue.ToString());
                }
                var expectedHasEnum = expectedSchema.TryGetProperty("enum", out var expectedEnum);
                var actualHasEnum = actualSchema.TryGetProperty("enum", out var actualEnum);
                Assert.True(expectedHasEnum == actualHasEnum, $"{path} {name} enum differs");
                if (expectedHasEnum)
                    Assert.Equal(expectedEnum.EnumerateArray().Select(value => value.GetString()).Order(StringComparer.Ordinal),
                        actualEnum.EnumerateArray().Select(value => value.GetString()).Order(StringComparer.Ordinal));
            }
        }

        static JsonElement Dereference(JsonElement root, JsonElement value)
        {
            while (value.TryGetProperty("$ref", out var reference))
            {
                var path = reference.GetString()!;
                Assert.StartsWith("#/", path, StringComparison.Ordinal);
                value = root;
                foreach (var segment in path[2..].Split('/'))
                    value = value.GetProperty(segment.Replace("~1", "/").Replace("~0", "~"));
            }
            return value;
        }
    }

    [Fact]
    public async Task RulesEnforceRolesValidationOverlapAndTransactionalAudit()
    {
        var employee = await EmployeeAsync("Binding rule employee");
        using var admin = await ClientAsync(IdentityRoles.AdminId);
        using var hr = await ClientAsync(IdentityRoles.HrId);
        using var manager = await ClientAsync(IdentityRoles.ManagerId);
        using var employeeClient = await ClientAsync(IdentityRoles.EmployeeId);
        using var executive = await ClientAsync(IdentityRoles.ExecutiveId);
        using var anonymous = fixture.Factory.CreateClient();
        var source = new { name = "Camera", source = "cv", deviceId = "binding-camera", validFrom = "2026-01-01T00:00:00Z", employeeIds = new[] { employee } };
        Assert.Equal(HttpStatusCode.Unauthorized, (await anonymous.GetAsync("/api/v1/binding-rules")).StatusCode);
        Assert.Equal(HttpStatusCode.Forbidden, (await manager.GetAsync("/api/v1/binding-rules")).StatusCode);
        Assert.Equal(HttpStatusCode.Forbidden, (await employeeClient.GetAsync("/api/v1/bindings/unmatched")).StatusCode);
        Assert.Equal(HttpStatusCode.Forbidden, (await executive.GetAsync("/api/v1/binding-rules")).StatusCode);
        Assert.Equal(HttpStatusCode.Forbidden, (await hr.PostAsJsonAsync("/api/v1/binding-rules", source)).StatusCode);
        using var invalid = await admin.PostAsJsonAsync("/api/v1/binding-rules", source with { employeeIds = Array.Empty<Guid>() });
        Assert.Equal(HttpStatusCode.BadRequest, invalid.StatusCode);
        using var invalidTime = await admin.PostAsJsonAsync("/api/v1/binding-rules", source with { validFrom = "2026-01-01T00:00:00+00:00" });
        Assert.Equal(HttpStatusCode.BadRequest, invalidTime.StatusCode);
        using var created = await admin.PostAsJsonAsync("/api/v1/binding-rules", source);
        Assert.Equal(HttpStatusCode.Created, created.StatusCode);
        var rule = (await ReadAsync(created)).GetProperty("ruleId").GetGuid();
        Assert.Equal($"/api/v1/binding-rules/{rule}", created.Headers.Location?.OriginalString);
        using var conflict = await admin.PostAsJsonAsync("/api/v1/binding-rules", source);
        Assert.Equal(HttpStatusCode.Conflict, conflict.StatusCode);
        using var list = await hr.GetAsync("/api/v1/binding-rules?source=cv&deviceId=binding-camera&active=true");
        Assert.Equal(HttpStatusCode.OK, list.StatusCode);
        var item = Assert.Single((await ReadAsync(list)).GetProperty("items").EnumerateArray());
        Assert.Equal(employee, Assert.Single(item.GetProperty("employees").EnumerateArray()).GetProperty("employeeId").GetGuid());
        using var replaced = await admin.PutAsJsonAsync($"/api/v1/binding-rules/{rule}",
            new { name = "Changed", source = "cv", deviceId = "binding-camera", validFrom = "2026-01-01T00:00:00Z", employeeIds = new[] { employee }, isActive = true });
        Assert.Equal(HttpStatusCode.OK, replaced.StatusCode);
        Assert.Equal(HttpStatusCode.NoContent, (await admin.DeleteAsync($"/api/v1/binding-rules/{rule}")).StatusCode);
        Assert.Equal(HttpStatusCode.NoContent, (await admin.DeleteAsync($"/api/v1/binding-rules/{rule}")).StatusCode);
        await using var connection = new NpgsqlConnection(fixture.AdminConnectionString);
        await connection.OpenAsync();
        await using var audit = new NpgsqlCommand("SELECT count(*) FROM ktm.audit_events WHERE target_id=@id AND action='binding-rule.delete'", connection);
        audit.Parameters.AddWithValue("id", rule.ToString());
        Assert.Equal(1L, (long)(await audit.ExecuteScalarAsync())!);
    }

    [Fact]
    public async Task QueueGroupsCurrentBindingsAndResolvePersistsIdentifierSignalAndAudit()
    {
        var employee = await EmployeeAsync("Binding queue employee");
        using var admin = await ClientAsync(IdentityRoles.AdminId);
        using var hr = await ClientAsync(IdentityRoles.HrId);
        await using var connection = new NpgsqlConnection(fixture.AdminConnectionString);
        await connection.OpenAsync();
        await using (var seed = new NpgsqlCommand("""
            WITH inserted AS (
              INSERT INTO ktm.events(event_id, source, source_event_id, occurred_at, received_at, event_type, external_person_id, trust, payload, schema_version)
              SELECT gen_random_uuid(), 'skud', 'binding-queue-' || n, (now() AT TIME ZONE 'utc') - interval '1 minute',
                     now() AT TIME ZONE 'utc', 'skud.test', 'binding-queue-person', 100, '{}'::jsonb, 1
              FROM generate_series(1,120) n RETURNING event_id, occurred_at
            )
            INSERT INTO ktm.event_bindings(event_id, occurred_at, version, status, employee_id, rule_kind, reason, bound_at, binder_version)
            SELECT event_id, occurred_at, 1, 'unmatched', NULL, 'none', 'identifier_not_found', now() AT TIME ZONE 'utc', 1 FROM inserted
            """, connection)) await seed.ExecuteNonQueryAsync();
        using var response = await hr.GetAsync("/api/v1/bindings/unmatched?source=skud&status=unmatched");
        Assert.Equal(HttpStatusCode.OK, response.StatusCode);
        var group = Assert.Single((await ReadAsync(response)).GetProperty("items").EnumerateArray(),
            item => item.GetProperty("externalPersonId").GetString() == "binding-queue-person");
        Assert.Equal(120, group.GetProperty("eventsCount").GetInt64());
        var request = new { source = "skud", externalPersonId = "binding-queue-person", employeeId = employee,
            validFrom = "2020-01-01T00:00:00Z" };
        Assert.Equal(HttpStatusCode.Forbidden, (await hr.PostAsJsonAsync("/api/v1/bindings/resolve", request)).StatusCode);
        using var accepted = await admin.PostAsJsonAsync("/api/v1/bindings/resolve", request);
        Assert.Equal(HttpStatusCode.Accepted, accepted.StatusCode);
        Assert.Equal(DateTimeOffset.Parse("2020-01-01T00:00:00Z"), (await ReadAsync(accepted)).GetProperty("rebindFrom").GetDateTimeOffset());
        await using var check = new NpgsqlCommand("""
            SELECT (SELECT count(*) FROM ktm.employee_identifiers WHERE source='skud' AND external_id='binding-queue-person' AND employee_id=@employee),
                   (SELECT count(*) FROM ktm.audit_events WHERE action='binding.resolve' AND target_id=@target),
                   (SELECT count(*) FROM ktm.binding_state WHERE worker='binding' AND rebind_from <= timestamp '2020-01-01')
            """, connection);
        check.Parameters.AddWithValue("employee", employee);
        check.Parameters.AddWithValue("target", employee.ToString());
        await using var reader = await check.ExecuteReaderAsync();
        Assert.True(await reader.ReadAsync());
        Assert.Equal(1L, reader.GetInt64(0)); Assert.Equal(1L, reader.GetInt64(1)); Assert.Equal(1L, reader.GetInt64(2));
        await reader.DisposeAsync();
        await using var generation = new NpgsqlCommand("SELECT rebind_generation FROM ktm.binding_state WHERE worker='binding'", connection);
        var beforeRepeat = (long)(await generation.ExecuteScalarAsync())!;
        using var repeat = await admin.PostAsJsonAsync("/api/v1/bindings/resolve", request);
        Assert.True(repeat.StatusCode == HttpStatusCode.Accepted, fixture.Logs.Text);
        Assert.Equal(beforeRepeat + 1, (long)(await generation.ExecuteScalarAsync())!);
        var other = await EmployeeAsync("Binding conflicting employee");
        using var conflict = await admin.PostAsJsonAsync("/api/v1/bindings/resolve", new
        {
            source = "skud", externalPersonId = "binding-queue-person", employeeId = other,
            validFrom = "2021-01-01T00:00:00Z"
        });
        Assert.Equal(HttpStatusCode.Conflict, conflict.StatusCode);
        using var missing = await admin.PostAsJsonAsync("/api/v1/bindings/resolve", new
        {
            source = "skud", externalPersonId = "binding-queue-other", employeeId = Guid.NewGuid(),
            validFrom = "2021-01-01T00:00:00Z"
        });
        Assert.Equal(HttpStatusCode.BadRequest, missing.StatusCode);
    }

    [Fact]
    public async Task ConcurrentRuleCreationAllowsOnlyOneOverlappingPeriod()
    {
        var employee = await EmployeeAsync("Binding concurrency employee");
        using var first = await ClientAsync(IdentityRoles.AdminId);
        using var second = await ClientAsync(IdentityRoles.AdminId);
        var body = new { name = "Concurrent", source = "cv", deviceId = "binding-concurrent",
            validFrom = "2025-01-01T00:00:00Z", employeeIds = new[] { employee } };
        var responses = await Task.WhenAll(first.PostAsJsonAsync("/api/v1/binding-rules", body),
            second.PostAsJsonAsync("/api/v1/binding-rules", body));
        Assert.Equal(1, responses.Count(x => x.StatusCode == HttpStatusCode.Created));
        Assert.Equal(1, responses.Count(x => x.StatusCode == HttpStatusCode.Conflict));
        foreach (var response in responses) response.Dispose();
    }

    [Fact]
    public async Task ResolveRollsBackIdentifierAndSignalWhenAuditFails()
    {
        var employee = await EmployeeAsync("Binding rollback employee");
        using var admin = await ClientAsync(IdentityRoles.AdminId);
        await using var connection = new NpgsqlConnection(fixture.AdminConnectionString);
        await connection.OpenAsync();
        await using (var install = new NpgsqlCommand("""
            CREATE OR REPLACE FUNCTION ktm.test_reject_binding_audit() RETURNS trigger LANGUAGE plpgsql AS $$
            BEGIN IF NEW.action = 'binding.resolve' THEN RAISE EXCEPTION 'test audit failure'; END IF; RETURN NEW; END $$;
            CREATE TRIGGER test_reject_binding_audit BEFORE INSERT ON ktm.audit_events
            FOR EACH ROW EXECUTE FUNCTION ktm.test_reject_binding_audit();
            """, connection)) await install.ExecuteNonQueryAsync();
        try
        {
            using var request = await admin.PostAsJsonAsync("/api/v1/bindings/resolve", new
            {
                source = "skud", externalPersonId = "binding-rollback-person", employeeId = employee,
                validFrom = "2001-01-01T00:00:00Z"
            });
            Assert.Equal(HttpStatusCode.InternalServerError, request.StatusCode);
            await using var check = new NpgsqlCommand("""
                SELECT count(*) FROM ktm.employee_identifiers WHERE external_id = 'binding-rollback-person'
                """, connection);
            Assert.Equal(0L, (long)(await check.ExecuteScalarAsync())!);
            await using var state = new NpgsqlCommand("SELECT rebind_from FROM ktm.binding_state WHERE worker='binding'", connection);
            var value = await state.ExecuteScalarAsync();
            Assert.True(value is DBNull || (DateTime)value! > new DateTime(2001, 1, 1));
        }
        finally
        {
            await using var cleanup = new NpgsqlCommand("DROP TRIGGER test_reject_binding_audit ON ktm.audit_events; DROP FUNCTION ktm.test_reject_binding_audit()", connection);
            await cleanup.ExecuteNonQueryAsync();
        }
    }

    private async Task<Guid> EmployeeAsync(string name)
    {
        await using var scope = fixture.Factory.Services.CreateAsyncScope();
        var directory = scope.ServiceProvider.GetRequiredService<DirectoryDbContext>();
        var now = DateTime.SpecifyKind(DateTime.UtcNow, DateTimeKind.Unspecified);
        var employee = new EmployeeEntity { Id = Guid.NewGuid(), LastName = name, FullName = name,
            FullNameNorm = name.ToLowerInvariant(), Status = "active", CreatedAt = now, UpdatedAt = now };
        directory.Employees.Add(employee);
        await directory.SaveChangesAsync();
        return employee.Id;
    }

    private async Task<HttpClient> ClientAsync(Guid role)
    {
        await using var scope = fixture.Factory.Services.CreateAsyncScope();
        var identity = scope.ServiceProvider.GetRequiredService<IdentityDbContext>();
        var issuer = scope.ServiceProvider.GetRequiredService<IAccessTokenIssuer>();
        var id = Guid.NewGuid();
        var login = id.ToString();
        identity.Users.Add(new UserEntity { Id = id, Login = login, Provider = "local", ExternalId = login, DisplayName = login, Active = true });
        await identity.SaveChangesAsync();
        identity.UserRoleAssignments.Add(new UserRoleAssignmentEntity { Id = Guid.NewGuid(), UserId = id, RoleId = role, ScopeKind = "global", IsPrimary = true });
        await identity.SaveChangesAsync();
        var token = issuer.Issue(new IdentityUser(id, login, "local", login, login, [], null, true, null,
            Role: IdentityRoles.FromPrimaryAssignment(role)), DateTimeOffset.UtcNow);
        var client = fixture.Factory.CreateClient();
        client.DefaultRequestHeaders.Authorization = new AuthenticationHeaderValue("Bearer", token.Value);
        return client;
    }

    private static async Task<JsonElement> ReadAsync(HttpResponseMessage response)
    {
        using var json = JsonDocument.Parse(await response.Content.ReadAsStringAsync());
        return json.RootElement.Clone();
    }
}
