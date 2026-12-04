using System.Net;
using System.Net.Http.Headers;
using System.Net.Http.Json;
using System.Text.Json;
using Microsoft.AspNetCore.Hosting;
using Microsoft.Extensions.Configuration;
using Npgsql;
using Xunit;

namespace Ktm.Api.IntegrationTests;

public sealed class BE07RulesScenarioTests(IdentityFixture fixture) : IClassFixture<IdentityFixture>
{
    private const string AdminLogin = "be07.scenario.admin";
    private const string Password = "Synthetic-BE07-Scenario-2026!";

    [Fact]
    public async Task Admin_ChangesPilotRule_PersistsVersionsHistoryAndAudit()
    {
        var roleId = Guid.Parse("de070000-0000-4000-8000-000000000001");
        var immediateRoleId = Guid.Parse("de070000-0000-4000-8000-000000000002");
        await using (var connection = new NpgsqlConnection(fixture.AdminConnectionString))
        {
            await connection.OpenAsync();
            await using var command = new NpgsqlCommand("""
                INSERT INTO ktm.job_roles (id, code, name, category, is_active)
                VALUES (@id, 'BE07-SCENARIO-PILOT', 'Пилотная должность', 'production', true), (@secondId, 'BE07-SCENARIO-SECOND', 'Вторая пилотная должность', 'production', true)
                ON CONFLICT (id) DO NOTHING
                """, connection);
            command.Parameters.AddWithValue("id", roleId);
            command.Parameters.AddWithValue("secondId", immediateRoleId);
            await command.ExecuteNonQueryAsync();
        }

        using var factory = fixture.Factory.WithWebHostBuilder(builder =>
        {
            var settings = new Dictionary<string, string?>
            {
                ["Identity:Providers:0"] = "local",
                ["Identity:Local:AdminLogin"] = AdminLogin,
                ["Identity:Local:AdminPassword"] = Password
            };
            builder.ConfigureAppConfiguration(configuration => configuration.AddInMemoryCollection(settings));
            foreach (var (key, value) in settings) builder.UseSetting(key, value);
        });
        using var client = factory.CreateClient();
        using var login = await client.PostAsJsonAsync("/api/v1/auth/login", new { login = AdminLogin, secret = Password });
        Assert.Equal(HttpStatusCode.OK, login.StatusCode);
        var loginJson = await ReadAsync(login);
        client.DefaultRequestHeaders.Authorization = new AuthenticationHeaderValue("Bearer", loginJson.GetProperty("accessToken").GetString());

        using var seedResponse = await client.GetAsync("/api/v1/rules?page=1&pageSize=50");
        Assert.Equal(HttpStatusCode.OK, seedResponse.StatusCode);
        var seed = (await ReadAsync(seedResponse)).GetProperty("items").EnumerateArray().ToArray();
        Assert.Contains(seed, item => item.GetProperty("code").GetString() == "ALL-05" && item.GetProperty("status").GetString() == "active");
        Assert.Contains(seed, item => item.GetProperty("code").GetString() == "ALL-01");
        Assert.Contains(seed, item => item.GetProperty("code").GetString() == "CV-01" && item.GetProperty("status").GetString() == "disabled");
        Assert.Contains(seed, item => item.GetProperty("code").GetString() == "SYS-01" && item.GetProperty("readOnly").GetBoolean());

        using var createResponse = await client.PostAsJsonAsync("/api/v1/rules", Payload(roleId, 5));
        Assert.Equal(HttpStatusCode.Created, createResponse.StatusCode);
        var created = await ReadAsync(createResponse);
        var id = created.GetProperty("id").GetGuid();
        var code = created.GetProperty("code").GetString();
        Assert.StartsWith("USR-", code);
        Assert.Equal(1, created.GetProperty("revision").GetInt32());
        Assert.Equal("disabled", created.GetProperty("status").GetString());
        Assert.EndsWith($"/api/v1/rules/{id}", createResponse.Headers.Location!.OriginalString);

        using var toggleResponse = await client.PostAsJsonAsync($"/api/v1/rules/{id}/toggle?waitRecalc=true", new { enabled = true, expectedRevision = 1 });
        Assert.Equal(HttpStatusCode.OK, toggleResponse.StatusCode);
        var toggled = await ReadAsync(toggleResponse);
        Assert.Equal(2, toggled.GetProperty("revision").GetInt32());
        Assert.Equal("active", toggled.GetProperty("status").GetString());
        Assert.Equal("unavailable", toggled.GetProperty("recalc").GetProperty("status").GetString());
        Assert.False(toggleResponse.Headers.Contains("X-Recalc-Job-Id"));

        using var updateRequest = new HttpRequestMessage(HttpMethod.Put, $"/api/v1/rules/{id}") { Content = JsonContent.Create(Payload(roleId, 0)) };
        updateRequest.Headers.TryAddWithoutValidation("If-Match", "\"2\"");
        using var updateResponse = await client.SendAsync(updateRequest);
        Assert.Equal(HttpStatusCode.OK, updateResponse.StatusCode);
        var updated = await ReadAsync(updateResponse);
        Assert.Equal(3, updated.GetProperty("revision").GetInt32());
        Assert.Equal("active", updated.GetProperty("status").GetString());
        Assert.Equal(0, updated.GetProperty("condition").GetProperty("threshold").GetInt32());

        using var staleRequest = new HttpRequestMessage(HttpMethod.Put, $"/api/v1/rules/{id}") { Content = JsonContent.Create(Payload(roleId, 5)) };
        staleRequest.Headers.TryAddWithoutValidation("If-Match", "\"2\"");
        using var staleResponse = await client.SendAsync(staleRequest);
        Assert.Equal(HttpStatusCode.Conflict, staleResponse.StatusCode);
        var conflict = await ReadAsync(staleResponse);
        Assert.Equal(3, conflict.GetProperty("current").GetProperty("revision").GetInt32());

        using var historyResponse = await client.GetAsync($"/api/v1/rules/{id}/history?page=1&pageSize=20");
        Assert.Equal(HttpStatusCode.OK, historyResponse.StatusCode);
        var history = (await ReadAsync(historyResponse)).GetProperty("items").EnumerateArray().ToArray();
        Assert.Equal(new[] { 3, 2, 1 }, history.Select(item => item.GetProperty("revision").GetInt32()));
        Assert.Equal(new[] { "update", "toggle", "create" }, history.Select(item => item.GetProperty("action").GetString()));
        var thresholdChange = Assert.Single(history[0].GetProperty("changes").EnumerateArray(), item => item.GetProperty("field").GetString() == "condition.threshold");
        Assert.Equal(5, thresholdChange.GetProperty("before").GetInt32());
        Assert.Equal(0, thresholdChange.GetProperty("after").GetInt32());

        using var immediateResponse = await client.PostAsJsonAsync("/api/v1/rules?enable=true&waitRecalc=true", Payload(immediateRoleId, 5));
        Assert.Equal(HttpStatusCode.Created, immediateResponse.StatusCode);
        var immediate = await ReadAsync(immediateResponse);
        var immediateId = immediate.GetProperty("id").GetGuid();
        var immediateCode = immediate.GetProperty("code").GetString();
        Assert.Equal(2, immediate.GetProperty("revision").GetInt32());
        Assert.Equal("active", immediate.GetProperty("status").GetString());
        Assert.Equal("unavailable", immediate.GetProperty("recalc").GetProperty("status").GetString());
        Assert.False(immediateResponse.Headers.Contains("X-Recalc-Job-Id"));
        using var immediateHistoryResponse = await client.GetAsync($"/api/v1/rules/{immediateId}/history?page=1&pageSize=20");
        Assert.Equal(HttpStatusCode.OK, immediateHistoryResponse.StatusCode);
        var immediateHistory = (await ReadAsync(immediateHistoryResponse)).GetProperty("items").EnumerateArray().ToArray();
        Assert.Equal(new[] { "toggle", "create" }, immediateHistory.Select(item => item.GetProperty("action").GetString()));
        await using var auditConnection = new NpgsqlConnection(fixture.AdminConnectionString);
        await auditConnection.OpenAsync();
        await using var auditQuery = new NpgsqlCommand("""
            SELECT action FROM ktm.audit_events
            WHERE target_type = 'rule' AND target_id = @code AND outcome = 'succeeded'
            ORDER BY occurred_at, action
            """, auditConnection);
        auditQuery.Parameters.AddWithValue("code", code!);
        var actions = new List<string>();
        await using var reader = await auditQuery.ExecuteReaderAsync();
        while (await reader.ReadAsync()) actions.Add(reader.GetString(0));
        Assert.Equal(3, actions.Count);
        Assert.Contains("rule.create", actions);
        Assert.Contains("rule.toggle", actions);
        Assert.Contains("rule.update", actions);
        await reader.DisposeAsync();
        auditQuery.Parameters["code"].Value = immediateCode!;
        await using var immediateAuditReader = await auditQuery.ExecuteReaderAsync();
        var immediateActions = new List<string>();
        while (await immediateAuditReader.ReadAsync()) immediateActions.Add(immediateAuditReader.GetString(0));
        Assert.Equal(2, immediateActions.Count);
        Assert.Contains("rule.create", immediateActions);
        Assert.Contains("rule.toggle", immediateActions);
    }

    private static object Payload(Guid roleId, int threshold) => new
    {
        name = "Опоздание для пилотной роли", typeId = "presence", sourceId = "skud", conditionType = "late_arrival",
        condition = new { fieldId = "lateMinutes", @operator = "gt", threshold, unit = "мин" },
        @params = new { shift = new { mode = "schedule" }, category = "auto" },
        action = new { kind = "score", weightPoints = 2 }, severity = "low", autoConfirm = false,
        scope = new { departmentIds = new[] { "*" }, roleIds = new[] { roleId.ToString() } }, retroactive = false
    };

    private static async Task<JsonElement> ReadAsync(HttpResponseMessage response)
    {
        using var document = JsonDocument.Parse(await response.Content.ReadAsStringAsync());
        return document.RootElement.Clone();
    }
}
