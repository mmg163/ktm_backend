using Ktm.DataSaver.IntegrationTests.Postgres;
using Npgsql;
using Xunit;

namespace Ktm.Api.IntegrationTests;

public sealed class IdentityMigrationTests(IdentityFixture fixture) : IClassFixture<IdentityFixture>
{
    [Fact]
    public async Task Migration_can_be_reapplied_and_preserves_schema_and_app_privileges()
    {
        var before = await SchemaAsync();
        await DatabaseProvisioner.ApplyMigrationsAsync(fixture.MigratorConnectionString);
        var after = await SchemaAsync();
        Assert.Equal(before, after);
        Assert.Contains(before, column => column.Contains("users.display_name:text", StringComparison.Ordinal));
        Assert.Contains(before, column => column.Contains("users.groups:ARRAY", StringComparison.Ordinal));
        Assert.Contains(before, column => column.Contains("users.last_login_at:timestamp without time zone", StringComparison.Ordinal));
        Assert.Contains(before, column => column.Contains("refresh_tokens.created_at:timestamp without time zone", StringComparison.Ordinal));
        Assert.Contains(before, column => column.Contains("refresh_tokens.expires_at:timestamp without time zone", StringComparison.Ordinal));
        Assert.Contains(before, column => column.Contains("refresh_tokens.revoked_at:timestamp without time zone", StringComparison.Ordinal));

        await using var connection = new NpgsqlConnection(fixture.AppConnectionString);
        await connection.OpenAsync();
        foreach (var table in new[] { "ktm.users", "ktm.refresh_tokens" })
        {
            await using var command = new NpgsqlCommand("SELECT has_table_privilege(current_user, @table, 'SELECT'), has_table_privilege(current_user, @table, 'INSERT'), has_table_privilege(current_user, @table, 'UPDATE'), has_table_privilege(current_user, @table, 'DELETE')", connection);
            command.Parameters.AddWithValue("table", table);
            await using var reader = await command.ExecuteReaderAsync();
            Assert.True(await reader.ReadAsync());
            Assert.True(reader.GetBoolean(0));
            Assert.True(reader.GetBoolean(1));
            Assert.True(reader.GetBoolean(2));
            Assert.False(reader.GetBoolean(3));
        }
    }

    private async Task<string[]> SchemaAsync()
    {
        await using var connection = new NpgsqlConnection(fixture.AppConnectionString);
        await connection.OpenAsync();
        await using var command = new NpgsqlCommand("SELECT table_name || '.' || column_name || ':' || data_type || ':' || is_nullable || ':' || coalesce(column_default, '') FROM information_schema.columns WHERE table_schema = 'ktm' AND table_name IN ('users', 'refresh_tokens') ORDER BY table_name, ordinal_position", connection);
        await using var reader = await command.ExecuteReaderAsync();
        var columns = new List<string>();
        while (await reader.ReadAsync()) columns.Add(reader.GetString(0));
        return columns.ToArray();
    }
}
