extern alias BindingHost;

using System.Diagnostics;
using System.Net;
using System.Net.Http.Headers;
using System.Text.Json;
using BindingHost::Ktm.HostedServices;
using Ktm.Identity.Application;
using Microsoft.Extensions.Configuration;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using Microsoft.IdentityModel.JsonWebTokens;
using Microsoft.IdentityModel.Tokens;
using Npgsql;
using Xunit;

namespace Ktm.Api.IntegrationTests;

public sealed class BindingPipelineAcceptanceTests(IdentityFixture fixture) : IClassFixture<IdentityFixture>
{
    [Fact]
    public async Task Nonpilot_skud_and_cv_events_bind_and_unknown_person_appears_in_clarification_queue()
    {
        var employeeId = Guid.NewGuid();
        var adminId = Guid.NewGuid();
        var ruleId = Guid.NewGuid();
        await SeedAsync(employeeId, adminId, ruleId);

        var connection = new NpgsqlConnectionStringBuilder(fixture.AppConnectionString);
        var settings = new Dictionary<string, string?>
        {
            ["Ktm:Binding:Postgres:Host"] = connection.Host,
            ["Ktm:Binding:Postgres:Port"] = connection.Port.ToString(System.Globalization.CultureInfo.InvariantCulture),
            ["Ktm:Binding:Postgres:Database"] = connection.Database,
            ["Ktm:Binding:Postgres:Username"] = connection.Username,
            ["Ktm:Binding:Postgres:Password"] = connection.Password
        };
        using var host = Host.CreateDefaultBuilder()
            .ConfigureAppConfiguration((_, builder) => builder.AddInMemoryCollection(settings))
            .ConfigureServices((context, services) =>
            {
                services.AddSingleton(TimeProvider.System);
                services.AddBindingWorker(context.Configuration);
            })
            .Build();
        await host.StartAsync();
        try
        {
            await InsertEventsAsync();
            var bindings = await WaitForBindingsAsync();
            Assert.Equal(("bound", (Guid?)employeeId, "identifier"), bindings["acceptance-skud"]);
            Assert.Equal(("bound", (Guid?)employeeId, "device_rule"), bindings["acceptance-cv"]);
            Assert.Equal(("unmatched", (Guid?)null, "none"), bindings["acceptance-unknown"]);

            using var client = AdminClient(adminId);
            using var response = await client.GetAsync("/api/v1/bindings/unmatched?source=skud&status=unmatched");
            Assert.Equal(HttpStatusCode.OK, response.StatusCode);
            using var json = JsonDocument.Parse(await response.Content.ReadAsStringAsync());
            var group = Assert.Single(json.RootElement.GetProperty("items").EnumerateArray(),
                item => item.GetProperty("externalPersonId").GetString() == "acceptance-unknown-person");
            Assert.Equal("identifier_not_found", group.GetProperty("reason").GetString());
            Assert.Equal("unmatched", group.GetProperty("status").GetString());
            Assert.Equal(1, group.GetProperty("eventsCount").GetInt32());
        }
        finally
        {
            await host.StopAsync();
        }
    }

    private async Task SeedAsync(Guid employeeId, Guid adminId, Guid ruleId)
    {
        await using var connection = new NpgsqlConnection(fixture.AdminConnectionString);
        await connection.OpenAsync();
        await using var command = new NpgsqlCommand("""
            INSERT INTO ktm.employees(id, last_name, full_name, full_name_norm, status, is_pilot)
            VALUES (@employee, 'Acceptance', 'Acceptance', 'acceptance', 'active', false);
            INSERT INTO ktm.employee_identifiers(id, employee_id, source, external_id, valid_from, created_at)
            VALUES (gen_random_uuid(), @employee, 'skud', 'acceptance-person', '2000-01-01', now() AT TIME ZONE 'UTC');
            INSERT INTO ktm.binding_rules(rule_id, name, source, device_id, valid_from, is_active)
            VALUES (@rule, 'Acceptance camera', 'cv', 'acceptance-camera', '2000-01-01', true);
            INSERT INTO ktm.binding_rule_employees(rule_id, employee_id) VALUES (@rule, @employee);
            INSERT INTO ktm.users(id, provider, external_id, login, display_name)
            VALUES (@admin, 'local', @login, @login, 'Acceptance admin');
            INSERT INTO ktm.user_role_assignments(id, user_id, role_id, scope_kind, is_primary)
            VALUES (gen_random_uuid(), @admin, @admin_role, 'global', true);
            """, connection);
        command.Parameters.AddWithValue("employee", employeeId);
        command.Parameters.AddWithValue("rule", ruleId);
        command.Parameters.AddWithValue("admin", adminId);
        command.Parameters.AddWithValue("login", adminId.ToString());
        command.Parameters.AddWithValue("admin_role", IdentityRoles.AdminId);
        await command.ExecuteNonQueryAsync();
    }

    private async Task InsertEventsAsync()
    {
        await using var connection = new NpgsqlConnection(fixture.AdminConnectionString);
        await connection.OpenAsync();
        await using var command = new NpgsqlCommand("""
            INSERT INTO ktm.events(event_id, source, source_event_id, occurred_at, received_at, event_type,
                                   device_id, external_person_id, trust, payload, schema_version)
            VALUES (gen_random_uuid(), 'skud', 'acceptance-skud', now() AT TIME ZONE 'UTC', now() AT TIME ZONE 'UTC',
                    'access_granted', 'acceptance-gate', 'acceptance-person', 100, '{}'::jsonb, 1),
                   (gen_random_uuid(), 'cv', 'acceptance-cv', now() AT TIME ZONE 'UTC', now() AT TIME ZONE 'UTC',
                    'presence_detected', 'acceptance-camera', 'camera:acceptance-camera', 100, '{}'::jsonb, 1),
                   (gen_random_uuid(), 'skud', 'acceptance-unknown', now() AT TIME ZONE 'UTC', now() AT TIME ZONE 'UTC',
                    'access_granted', 'acceptance-gate', 'acceptance-unknown-person', 100, '{}'::jsonb, 1);
            """, connection);
        await command.ExecuteNonQueryAsync();
    }

    private async Task<Dictionary<string, (string Status, Guid? EmployeeId, string RuleKind)>> WaitForBindingsAsync()
    {
        var watch = Stopwatch.StartNew();
        while (watch.Elapsed < TimeSpan.FromSeconds(30))
        {
            await using var connection = new NpgsqlConnection(fixture.AdminConnectionString);
            await connection.OpenAsync();
            await using var command = new NpgsqlCommand("""
                SELECT e.source_event_id, b.status, b.employee_id, b.rule_kind
                FROM ktm.events e JOIN ktm.event_bindings_current b
                ON b.event_id=e.event_id AND b.occurred_at=e.occurred_at
                WHERE e.source_event_id IN ('acceptance-skud', 'acceptance-cv', 'acceptance-unknown')
                """, connection);
            await using var reader = await command.ExecuteReaderAsync();
            var bindings = new Dictionary<string, (string, Guid?, string)>();
            while (await reader.ReadAsync())
                bindings.Add(reader.GetString(0), (reader.GetString(1), reader.IsDBNull(2) ? null : reader.GetGuid(2), reader.GetString(3)));
            if (bindings.Count == 3) return bindings;
            await Task.Delay(100);
        }
        throw new TimeoutException("The Binding worker did not process all three acceptance events.");
    }

    private HttpClient AdminClient(Guid userId)
    {
        var client = fixture.Factory.CreateClient();
        var key = new SymmetricSecurityKey(Enumerable.Range(1, 32).Select(value => (byte)value).ToArray()) { KeyId = "test-key" };
        var token = new JsonWebTokenHandler().CreateToken(new SecurityTokenDescriptor
        {
            Issuer = "ktm-integration-tests",
            Audience = "ktm-api-tests",
            Expires = DateTime.UtcNow.AddMinutes(15),
            SigningCredentials = new SigningCredentials(key, SecurityAlgorithms.HmacSha256),
            Claims = new Dictionary<string, object> { ["sub"] = userId.ToString(), ["role"] = IdentityRoles.Admin }
        });
        client.DefaultRequestHeaders.Authorization = new AuthenticationHeaderValue("Bearer", token);
        return client;
    }
}
