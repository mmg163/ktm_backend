using System.Net;
using System.Net.Http.Headers;
using System.Net.Http.Json;
using Ktm.Binding.Application;
using Ktm.Binding.Infrastructure;
using Ktm.Directory.Infrastructure;
using Ktm.Directory.Infrastructure.Import;
using Ktm.Identity.Application;
using Ktm.Identity.Infrastructure;
using Microsoft.EntityFrameworkCore;
using Microsoft.Extensions.DependencyInjection;
using Npgsql;
using Xunit;

namespace Ktm.Api.IntegrationTests;

public sealed class BindingDirectorySignalTests(IdentityFixture fixture) : IClassFixture<IdentityFixture>
{
    [Fact]
    public async Task ImportAndEmployeeIdentifierApi_PublishTransactionalRebindSignals()
    {
        var folder = System.IO.Directory.CreateTempSubdirectory("ktm-binding-import-").FullName;
        try
        {
            await File.WriteAllTextAsync(Path.Combine(folder, "departments.csv"), "ID;ID родителя;Наименование подразделения;Руководитель\n1;;Workshop;\n");
            await File.WriteAllTextAsync(Path.Combine(folder, "skud_links.csv"), "ID СКУД\tНаименование (как в СКУД)\tПризнак\tРаспределено в (КТМ)\n");
            await File.WriteAllTextAsync(Path.Combine(folder, "employees.csv"), "Табельный номер;Сотрудник;Должность;ID КТМ;График работы;Состояние\n00058;Тестов Егор Иванович;Оператор;1;;Работа\n");
            var pilot = Path.Combine(folder, "pilot.csv");
            await File.WriteAllTextAsync(pilot, "Сотрудник;Клиент;skud_person_id;schedule\nТестов Егор Иванович;Да;123;8:00–17:00 5/2\n");

            await using var scope = fixture.Factory.Services.CreateAsyncScope();
            var services = scope.ServiceProvider;
            var importer = services.GetRequiredService<DirectoryImportService>();
            var directory = services.GetRequiredService<DirectoryDbContext>();
            await using var connection = new NpgsqlConnection(fixture.AppConnectionString);
            await connection.OpenAsync();
            Assert.Equal(0, await Generation(connection));
            await importer.ImportAsync(folder, pilot, true, TimeSpan.Zero, new Dictionary<string, string>(), default);
            Assert.Equal(0, await Generation(connection));
            await importer.ImportAsync(folder, pilot, false, TimeSpan.Zero, new Dictionary<string, string>(), default);
            var employee = await directory.Employees.AsNoTracking().SingleAsync(item => item.TabNumber == "00058");
            var importedId = await directory.EmployeeIdentifiers.AsNoTracking().SingleAsync(item => item.EmployeeId == employee.Id && item.Source == "skud");
            var afterImport = await State(connection);
            Assert.True(afterImport.Generation > 0);
            Assert.Equal(importedId.ValidFrom, afterImport.From);

            var unresolvedEvent = Guid.NewGuid();
            var alreadyBoundEvent = Guid.NewGuid();
            await using (var insert = new NpgsqlCommand("""
                INSERT INTO ktm.events(event_id, source, source_event_id, occurred_at, received_at, event_type,
                                       external_person_id, trust, payload, schema_version)
                VALUES (@unresolved, '1c-do', 'unresolved-before-hr',
                        (now() AT TIME ZONE 'utc') + interval '1 minute', (now() AT TIME ZONE 'utc') - interval '1 minute',
                        'test', 'terminal-42', 100, '{}', 1),
                       (@bound, 'skud', 'already-bound-before-hr',
                        (now() AT TIME ZONE 'utc') + interval '1 minute', (now() AT TIME ZONE 'utc') - interval '1 minute',
                        'test', '123', 100, '{}', 1)
                """, connection))
            {
                insert.Parameters.AddWithValue("unresolved", unresolvedEvent);
                insert.Parameters.AddWithValue("bound", alreadyBoundEvent);
                await insert.ExecuteNonQueryAsync();
            }
            await using var dataSource = NpgsqlDataSource.Create(fixture.AppConnectionString);
            using var metrics = new BindingMetrics();
            var processor = new BindingProcessor(new PersonResolver(),
                new BindingSnapshotProvider(dataSource, TimeProvider.System, TimeSpan.FromSeconds(30)), TimeProvider.System, metrics);
            Assert.Equal(2, await processor.ProcessPrimaryAsync(connection, 100, TimeSpan.Zero, CancellationToken.None));
            while (await processor.ProcessRebindAsync(connection, 100, CancellationToken.None) > 0) { }
            Assert.Equal(("unmatched", 1, (Guid?)null), await Current(connection, unresolvedEvent));
            Assert.Equal(("bound", 1, (Guid?)employee.Id), await Current(connection, alreadyBoundEvent));

            var identity = services.GetRequiredService<IdentityDbContext>();
            var id = Guid.NewGuid();
            var login = id.ToString();
            identity.Users.Add(new UserEntity { Id = id, Login = login, Provider = "local", ExternalId = login, DisplayName = login, Active = true });
            await identity.SaveChangesAsync();
            identity.UserRoleAssignments.Add(new UserRoleAssignmentEntity { Id = Guid.NewGuid(), UserId = id, RoleId = IdentityRoles.HrId, ScopeKind = "global", IsPrimary = true });
            await identity.SaveChangesAsync();
            var issuer = services.GetRequiredService<IAccessTokenIssuer>();
            var access = issuer.Issue(new IdentityUser(id, login, "local", login, login, [], null, true, null,
                Role: IdentityRoles.FromPrimaryAssignment(IdentityRoles.HrId)), DateTimeOffset.UtcNow);
            using var client = fixture.Factory.CreateClient();
            client.DefaultRequestHeaders.Authorization = new AuthenticationHeaderValue("Bearer", access.Value);
            using var response = await client.PostAsJsonAsync($"/api/v1/employees/{employee.Id:D}/identifiers", new { source = "1c-do", externalId = "terminal-42" });
            Assert.Equal(HttpStatusCode.OK, response.StatusCode);
            var afterApi = await State(connection);
            Assert.True(afterApi.Generation > afterImport.Generation);
            Assert.True(afterApi.From.HasValue);
            Assert.True(await directory.EmployeeIdentifiers.AsNoTracking().AnyAsync(item => item.EmployeeId == employee.Id && item.Source == "1c-do" && item.ExternalId == "terminal-42"));
            using var invalid = await client.PostAsJsonAsync($"/api/v1/employees/{employee.Id:D}/identifiers", new { source = "unsupported", externalId = "terminal-43" });
            Assert.Equal(HttpStatusCode.BadRequest, invalid.StatusCode);
            Assert.Equal(afterApi, await State(connection));
            while (await processor.ProcessRebindAsync(connection, 100, CancellationToken.None) > 0) { }
            Assert.Equal(("bound", 2, (Guid?)employee.Id), await Current(connection, unresolvedEvent));
            Assert.Equal(("bound", 1, (Guid?)employee.Id), await Current(connection, alreadyBoundEvent));
            await using (var count = new NpgsqlCommand("SELECT count(*) FROM ktm.event_bindings WHERE event_id=@id", connection))
            {
                count.Parameters.AddWithValue("id", unresolvedEvent);
                Assert.Equal(2L, (long)(await count.ExecuteScalarAsync())!);
            }
        }
        finally
        {
            foreach (var file in System.IO.Directory.EnumerateFiles(folder)) File.Delete(file);
            System.IO.Directory.Delete(folder);
        }
    }

    private static async Task<long> Generation(NpgsqlConnection connection) => (await State(connection)).Generation;

    private static async Task<(string Status, int Version, Guid? EmployeeId)> Current(NpgsqlConnection connection, Guid id)
    {
        await using var command = new NpgsqlCommand("SELECT status, version, employee_id FROM ktm.event_bindings_current WHERE event_id=@id", connection);
        command.Parameters.AddWithValue("id", id);
        await using var reader = await command.ExecuteReaderAsync();
        Assert.True(await reader.ReadAsync());
        return (reader.GetString(0), reader.GetInt32(1), reader.IsDBNull(2) ? null : reader.GetGuid(2));
    }

    private static async Task<(long Generation, DateTime? From)> State(NpgsqlConnection connection)
    {
        await using var command = new NpgsqlCommand("SELECT rebind_generation, rebind_from FROM ktm.binding_state WHERE worker='binding'", connection);
        await using var reader = await command.ExecuteReaderAsync();
        Assert.True(await reader.ReadAsync());
        return (reader.GetInt64(0), reader.IsDBNull(1) ? null : reader.GetDateTime(1));
    }
}
