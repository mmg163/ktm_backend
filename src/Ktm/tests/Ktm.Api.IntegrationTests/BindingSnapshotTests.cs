using Ktm.Binding.Infrastructure;
using Ktm.DataSaver.IntegrationTests.Postgres;
using Npgsql;
using Xunit;

namespace Ktm.Api.IntegrationTests;

public sealed class BindingSnapshotTests
{
    [Fact]
    public async Task Snapshot_PreservesEmptyRulesAndPostgresUuidOrder()
    {
        await using var container = DatabaseProvisioner.NewBuilder().Build();
        await container.StartAsync();
        await DatabaseProvisioner.ProvisionAsync(container.GetConnectionString());
        var app = DatabaseProvisioner.ConnectionFor(container.GetConnectionString(), "ktm_app", DatabaseProvisioner.AppPassword);
        await using var source = NpgsqlDataSource.Create(app);
        await using var connection = await source.OpenConnectionAsync();
        await using (var setup = new NpgsqlCommand("""
            INSERT INTO ktm.employees(id, display_name, last_name, full_name, full_name_norm)
            VALUES ('00000100-0000-0000-0000-000000000000', 'First', 'First', 'First', 'first'),
                   ('00000001-0000-0000-0000-000000000000', 'Second', 'Second', 'Second', 'second');
            INSERT INTO ktm.binding_rules(rule_id, name, source, device_id, valid_from, valid_to)
            VALUES ('10000000-0000-0000-0000-000000000000', 'Empty', 'cv', 'empty', '2025-01-01 10:00:00', NULL),
                   ('20000000-0000-0000-0000-000000000000', 'Multiple', 'cv', 'multiple', '2025-01-01 10:00:00', '2026-01-01 10:00:00');
            INSERT INTO ktm.binding_rule_employees(rule_id, employee_id)
            VALUES ('20000000-0000-0000-0000-000000000000', '00000100-0000-0000-0000-000000000000'),
                   ('20000000-0000-0000-0000-000000000000', '00000001-0000-0000-0000-000000000000');
            """, connection))
        {
            await setup.ExecuteNonQueryAsync();
        }
        var provider = new BindingSnapshotProvider(source, TimeProvider.System, TimeSpan.FromSeconds(30));
        var snapshot = await provider.GetSnapshotAsync(false, CancellationToken.None);
        var empty = Assert.Single(snapshot.DeviceRules, rule => rule.DeviceId == "empty");
        Assert.Empty(empty.EmployeeIds);
        Assert.Null(empty.ValidTo);
        var multiple = Assert.Single(snapshot.DeviceRules, rule => rule.DeviceId == "multiple");
        Assert.Equal(new[]
        {
            Guid.Parse("00000001-0000-0000-0000-000000000000"),
            Guid.Parse("00000100-0000-0000-0000-000000000000")
        }, multiple.EmployeeIds);
        Assert.Equal(new DateTimeOffset(2025, 1, 1, 10, 0, 0, TimeSpan.Zero), multiple.ValidFrom);
        Assert.Equal(new DateTimeOffset(2026, 1, 1, 10, 0, 0, TimeSpan.Zero), multiple.ValidTo);
    }
}
