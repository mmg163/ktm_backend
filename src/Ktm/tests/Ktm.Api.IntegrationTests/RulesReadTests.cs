using System.Text.Json;
using Ktm.Api.Authentication;
using Ktm.Api.Rules;
using Ktm.DataSaver.IntegrationTests.Postgres;
using Ktm.Identity.Application;
using Ktm.Shared;
using Microsoft.Extensions.DependencyInjection;
using Npgsql;
using Xunit;

namespace Ktm.Api.IntegrationTests;

public sealed class RulesReadTests(IdentityFixture fixture) : IClassFixture<IdentityFixture>
{
    [Fact]
    public async Task SeedRulesExposeEditorFieldsAndReadOnlySystemRecords()
    {
        using var services = fixture.Factory.Services.CreateScope();
        var read = services.ServiceProvider.GetRequiredService<RuleReadService>();
        var admin = new RequestAccessScope.AccessScope(Guid.NewGuid(), IdentityRoles.Admin, null, ScopeKind.All, []);
        var rule = await read.GetAsync(admin, "ALL-05", null, default);
        Assert.NotNull(rule);
        var json = JsonSerializer.SerializeToElement(rule, JsonSerializerOptions.Web);
        var fixturePath = Path.Combine(DatabaseProvisioner.RepositoryRoot(), "src", "Ktm", "tests",
            "Ktm.Api.IntegrationTests", "Fixtures", "rules-contract.json");
        using var contract = JsonDocument.Parse(await File.ReadAllTextAsync(fixturePath));
        foreach (var field in contract.RootElement.GetProperty("requiredRuleFields").EnumerateArray())
            Assert.True(json.TryGetProperty(field.GetString()!, out _), $"Missing rule field {field}");
        foreach (var property in contract.RootElement.GetProperty("editableExample").EnumerateObject())
            Assert.True(JsonElement.DeepEquals(property.Value, json.GetProperty(property.Name)), $"Different field {property.Name}");
        Assert.EndsWith("Z", json.GetProperty("updatedAt").GetString());
        foreach (var code in contract.RootElement.GetProperty("readOnlyCodes").EnumerateArray())
        {
            var system = await read.GetAsync(admin, code.GetString()!, null, default);
            Assert.NotNull(system);
            Assert.True(system.ReadOnly);
            Assert.Null(system.Condition);
        }
    }

    [Fact]
    public async Task CurrentAndHistoryApplyScopeBeforePaginationAndHideOtherDepartments()
    {
        var root = Guid.NewGuid();
        var child = Guid.NewGuid();
        var outside = Guid.NewGuid();
        var rule = Guid.NewGuid();
        var hidden = Guid.NewGuid();
        await using (var connection = new NpgsqlConnection(fixture.AdminConnectionString))
        {
            await connection.OpenAsync();
            await using var command = new NpgsqlCommand("""
                INSERT INTO ktm.departments (id, name, num, path, depth)
                VALUES (@root, @rootName, 170001, '/170001/', 0), (@outside, @outsideName, 170003, '/170003/', 0);
                INSERT INTO ktm.departments (id, name, num, path, depth, parent_id)
                VALUES (@child, @childName, 170002, '/170001/170002/', 1, @root);
                INSERT INTO ktm.interpretation_rules (id, code, kind, current_version, enabled)
                VALUES (@rule, @code, 'scoring', 3, false), (@hidden, @hiddenCode, 'scoring', 1, false);
                INSERT INTO ktm.interpretation_rule_versions
                    (rule_id, version, name, category, source, condition_type, condition, params, action_kind,
                     weight_points, severity, scope_department_ids, scope_role_ids, enabled, change_action, changes)
                VALUES
                    (@rule, 1, 'Visible test', 'presence', 'skud', 'late_arrival',
                     '{"fieldId":"lateMinutes","operator":"gt","threshold":5,"unit":"мин"}', '{}', 'score',
                     2, 'low', jsonb_build_array(@outside::text), '["*"]', false, 'create', '[]'),
                    (@rule, 2, 'Visible test', 'presence', 'skud', 'late_arrival',
                     '{"fieldId":"lateMinutes","operator":"gt","threshold":5,"unit":"мин"}', '{}', 'score',
                     2, 'low', jsonb_build_array(@child::text), '["*"]', false, 'update',
                     jsonb_build_array(jsonb_build_object('field','scope.departmentIds','before',jsonb_build_array(@outside::text),'after',jsonb_build_array(@child::text)))),
                    (@rule, 3, 'Visible test', 'presence', 'skud', 'late_arrival',
                     '{"fieldId":"lateMinutes","operator":"gt","threshold":6,"unit":"мин"}', '{}', 'score',
                     2, 'low', jsonb_build_array(@child::text), '["*"]', false, 'update',
                     '[{"field":"condition.threshold","before":5,"after":6}]'),
                    (@hidden, 1, 'Hidden test', 'presence', 'skud', 'late_arrival',
                     '{"fieldId":"lateMinutes","operator":"gt","threshold":5,"unit":"мин"}', '{}', 'score',
                     2, 'low', jsonb_build_array(@outside::text), '["*"]', false, 'create', '[]');
                """, connection);
            command.Parameters.AddWithValue("root", root);
            command.Parameters.AddWithValue("child", child);
            command.Parameters.AddWithValue("outside", outside);
            command.Parameters.AddWithValue("rootName", "Rules root " + root);
            command.Parameters.AddWithValue("childName", "Rules child " + child);
            command.Parameters.AddWithValue("outsideName", "Rules outside " + outside);
            command.Parameters.AddWithValue("rule", rule);
            command.Parameters.AddWithValue("hidden", hidden);
            command.Parameters.AddWithValue("code", "USR-TEST-" + rule);
            command.Parameters.AddWithValue("hiddenCode", "USR-TEST-" + hidden);
            await command.ExecuteNonQueryAsync();
        }

        using var services = fixture.Factory.Services.CreateScope();
        var read = services.ServiceProvider.GetRequiredService<RuleReadService>();
        var manager = new RequestAccessScope.AccessScope(Guid.NewGuid(), IdentityRoles.Manager, null,
            ScopeKind.Departments, [new(root, "/170001/", root), new(root, "/170001/", child)]);
        var page = await read.ListAsync(manager, null, null, null, "test", 1, 1, default);
        Assert.Equal(1, page.Total);
        Assert.Equal(rule, Assert.Single(page.Items).Id);
        Assert.Equal(child.ToString(), Assert.Single(page.Items[0].Scope.DepartmentIds!));
        Assert.Null(await read.GetAsync(manager, hidden.ToString(), null, default));
        Assert.Null(await read.GetAsync(manager, rule.ToString(), 1, default));
        Assert.Null(await read.GetAsync(manager, rule.ToString(), 2, default));
        var visibleVersion = await read.GetAsync(manager, rule.ToString(), 3, default);
        Assert.NotNull(visibleVersion);
        Assert.Equal(3, visibleVersion.Revision);
        Assert.Equal(child.ToString(), Assert.Single(visibleVersion.Scope.DepartmentIds!));
        var history = await read.HistoryAsync(manager, rule.ToString(), 1, 20, default);
        Assert.NotNull(history);
        Assert.Equal(3, Assert.Single(history.Items).Revision);
        Assert.Equal(1, history.Total);

        var catalog = JsonSerializer.SerializeToElement(await read.CatalogAsync(manager, default), JsonSerializerOptions.Web);
        var departments = catalog.GetProperty("departments").EnumerateArray().ToArray();
        var rootRow = Assert.Single(departments, item => item.GetProperty("id").GetGuid() == root);
        Assert.Equal(JsonValueKind.Null, rootRow.GetProperty("parentId").ValueKind);
        Assert.DoesNotContain(departments, item => item.GetProperty("id").GetGuid() == outside);
        var wildcard = await read.GetAsync(manager, "ALL-05", null, default);
        Assert.NotNull(wildcard);
        Assert.Equal(root.ToString(), Assert.Single(wildcard.Scope.DepartmentIds!));
    }
}
