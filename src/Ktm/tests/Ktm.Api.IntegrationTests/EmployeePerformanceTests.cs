using System.Diagnostics;
using System.Net;
using System.Net.Http.Headers;
using System.Text.Json;
using Ktm.Identity.Application;
using Ktm.Identity.Infrastructure;
using Microsoft.AspNetCore.Hosting;
using Microsoft.Extensions.Configuration;
using Microsoft.Extensions.DependencyInjection;
using Npgsql;
using Xunit;
using Xunit.Abstractions;

namespace Ktm.Api.IntegrationTests;

[CollectionDefinition("Employee search performance", DisableParallelization = true)]
public sealed class EmployeeSearchPerformanceCollection;

[Collection("Employee search performance")]
public sealed class EmployeePerformanceTests(IdentityFixture fixture, ITestOutputHelper output) : IClassFixture<IdentityFixture>
{
    private const int EmployeeCount = 1000;
    private const int WarmupRequests = 4;
    private const int Measurements = 25;
    private const double MaxP95Milliseconds = 300;
    private const string Search = "/api/v1/employees/search";

    [Fact]
    public async Task EmployeeSearchP95IsUnder300MillisecondsOnOneThousandEmployees()
    {
        var root = await SeedAsync();
        using var factory = fixture.Factory.WithWebHostBuilder(builder => builder.ConfigureAppConfiguration(configuration =>
            configuration.AddInMemoryCollection(new Dictionary<string, string?>
            {
                ["Employees:Rating:Stub"] = "deterministic"
            })));
        await using var di = factory.Services.CreateAsyncScope();
        var identity = di.ServiceProvider.GetRequiredService<IdentityDbContext>();
        var id = Guid.NewGuid();
        var login = "performance-" + id.ToString("N");
        identity.Users.Add(new UserEntity
        {
            Id = id, Login = login, Provider = "local", ExternalId = login, DisplayName = login, Active = true
        });
        await identity.SaveChangesAsync();
        identity.UserRoleAssignments.Add(new UserRoleAssignmentEntity
        {
            Id = Guid.NewGuid(), UserId = id, RoleId = IdentityRoles.HrId, ScopeKind = "global", IsPrimary = true
        });
        await identity.SaveChangesAsync();

        var tokenIssuer = di.ServiceProvider.GetRequiredService<IAccessTokenIssuer>();
        var token = tokenIssuer.Issue(new IdentityUser(id, login, "local", login, login, [], null, true, null,
            Role: IdentityRoles.Hr), DateTimeOffset.UtcNow);
        using var client = factory.CreateClient();
        client.DefaultRequestHeaders.Authorization = new AuthenticationHeaderValue("Bearer", token.Value);

        var cases = new[]
        {
            new SearchCase("first active page", "", 950, 20),
            new SearchCase("rating sort with ancestor filter", $"?sort=rating&order=desc&departmentIds={root}&q=Производство&pageSize=50", 950, 50),
            new SearchCase("full export", "?category=all&all=true", EmployeeCount, EmployeeCount)
        };

        foreach (var workload in cases)
        {
            for (var warmup = 0; warmup < WarmupRequests; warmup++)
            {
                await SearchAsync(workload);
            }

            var milliseconds = new double[Measurements];
            for (var sample = 0; sample < milliseconds.Length; sample++)
            {
                milliseconds[sample] = await SearchAsync(workload);
            }

            Array.Sort(milliseconds);
            var p95 = milliseconds[(int)Math.Ceiling(milliseconds.Length * 0.95) - 1];
            output.WriteLine($"{workload.Label}: p95={p95:F2} ms, max={milliseconds[^1]:F2} ms; " +
                $"{Measurements} serialized HTTP responses after {WarmupRequests} warmups; {EmployeeCount} employees.");
            Assert.True(p95 < MaxP95Milliseconds,
                $"{workload.Label} p95 was {p95:F2} ms, expected below {MaxP95Milliseconds:F0} ms.");
        }

        async Task<double> SearchAsync(SearchCase workload)
        {
            var started = Stopwatch.GetTimestamp();
            using var response = await client.GetAsync(Search + workload.Query);
            var body = await response.Content.ReadAsByteArrayAsync();
            var elapsed = Stopwatch.GetElapsedTime(started).TotalMilliseconds;

            Assert.Equal(HttpStatusCode.OK, response.StatusCode);
            using var json = JsonDocument.Parse(body);
            var result = json.RootElement;
            Assert.Equal(workload.Total, result.GetProperty("total").GetInt32());
            var items = result.GetProperty("items");
            Assert.Equal(workload.Items, items.GetArrayLength());
            var firstRating = items[0].GetProperty("rating");
            Assert.Equal(JsonValueKind.Number, firstRating.GetProperty("value").ValueKind);
            return elapsed;
        }
    }

    private async Task<Guid> SeedAsync()
    {
        var root = Guid.NewGuid();
        await using var connection = new NpgsqlConnection(fixture.AdminConnectionString);
        await connection.OpenAsync();
        await using var command = new NpgsqlCommand("""
            INSERT INTO ktm.departments(id, num, name, path, depth)
            VALUES (@root, 801, 'Производство', '/801/', 0);
            INSERT INTO ktm.departments(id, num, parent_id, name, path, depth)
            SELECT gen_random_uuid(), n, @root, 'Подразделение ' || n, '/801/' || n || '/', 1
            FROM generate_series(810, 819) AS n;
            INSERT INTO ktm.job_roles (id, code, name, category)
            SELECT gen_random_uuid(), 'perf-role-' || n, 'Должностная роль ' || n, 'production'
            FROM generate_series(0, 3) AS n;
            INSERT INTO ktm.employees(id, tab_number, last_name, first_name, full_name, full_name_norm,
                department_id, job_role_id, position_title, status, is_pilot, has_thin_client)
            SELECT gen_random_uuid(), 'PERF-' || n, 'Сотрудник' || n, 'Алексей',
                   'Сотрудник' || n || ' Алексей', 'сотрудник' || n || ' алексей',
                   department.id, job.id, 'Оператор',
                   CASE WHEN n % 20 = 0 THEN 'archived' ELSE 'active' END, n % 8 = 0, n % 5 = 0
            FROM generate_series(1, @count) AS n
            JOIN ktm.departments department ON department.num = 810 + n % 10
            JOIN ktm.job_roles job ON job.code = 'perf-role-' || (n % 4);
            """, connection);
        command.Parameters.AddWithValue("root", root);
        command.Parameters.AddWithValue("count", EmployeeCount);
        await command.ExecuteNonQueryAsync();
        return root;
    }

    private sealed record SearchCase(string Label, string Query, int Total, int Items);
}
