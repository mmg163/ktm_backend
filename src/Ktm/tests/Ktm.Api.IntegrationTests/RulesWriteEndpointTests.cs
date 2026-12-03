using System.Text.Json;
using System.Text.Json.Nodes;
using System.Net;
using System.Net.Http.Headers;
using System.Net.Http.Json;
using Ktm.Api.Rules;
using Ktm.Interpretation.Application.Rules;
using Microsoft.AspNetCore.Http;
using Microsoft.Extensions.Configuration;
using Microsoft.Extensions.Primitives;
using Microsoft.AspNetCore.Hosting;
using Microsoft.AspNetCore.TestHost;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.DependencyInjection.Extensions;
using Npgsql;
using Xunit;

namespace Ktm.Api.IntegrationTests;

public sealed class RulesWriteEndpointTests
{
    [Theory]
    [InlineData(2, null, true, 2)]
    [InlineData(null, "\"2\"", true, 2)]
    [InlineData(2, "\"2\"", true, 2)]
    [InlineData(1, "\"2\"", false, 0)]
    [InlineData(null, null, false, 0)]
    [InlineData(null, "2", false, 0)]
    [InlineData(0, null, false, 0)]
    [InlineData(null, "W/\"2\"", false, 0)]
    public void Revision_accepts_matching_body_and_strong_header(int? body, string? header, bool expected, int revision)
    {
        Assert.Equal(expected, RulesWriteEndpoints.TryRevision(body, new StringValues(header), out var actual));
        Assert.Equal(revision, actual);
    }

    [Fact]
    public async Task Created_result_without_scheduler_reports_unavailable_without_job_header()
    {
        var http = new DefaultHttpContext();
        var result = Success(null);
        var response = await RulesWriteEndpoints.CompleteAsync(result, true, true, new FakeWaiter(), Configuration(), http, default);
        Assert.Equal(201, ((IStatusCodeHttpResult)response).StatusCode);
        Assert.Equal($"/api/v1/rules/{result.Rule!.Id}",
            response.GetType().GetProperty("Location")?.GetValue(response));
        var body = Assert.IsType<JsonObject>(((IValueHttpResult)response).Value);
        Assert.Equal("unavailable", body["recalc"]!["status"]!.GetValue<string>());
        Assert.False(http.Response.Headers.ContainsKey("X-Recalc-Job-Id"));
    }

    [Fact]
    public async Task Tracked_job_returns_done_and_final_job_header()
    {
        var http = new DefaultHttpContext();
        var jobId = Guid.NewGuid();
        var waiter = new FakeWaiter { Result = new RuleRecalcResult("done", 9, 3) };
        var response = await RulesWriteEndpoints.CompleteAsync(Success(jobId), false, true, waiter, Configuration(), http, default);
        Assert.Equal(200, ((IStatusCodeHttpResult)response).StatusCode);
        Assert.Equal(jobId, waiter.ReceivedJob);
        Assert.Equal(jobId.ToString(), http.Response.Headers["X-Recalc-Job-Id"].ToString());
        var body = Assert.IsType<JsonObject>(((IValueHttpResult)response).Value);
        Assert.Equal("done", body["recalc"]!["status"]!.GetValue<string>());
        Assert.Equal(9, body["recalc"]!["violationsCreated"]!.GetValue<int>());
        Assert.Equal(3, body["recalc"]!["affectedEmployees"]!.GetValue<int>());
    }

    [Fact]
    public async Task Timeout_keeps_committed_result_and_reports_pending()
    {
        var http = new DefaultHttpContext();
        var jobId = Guid.NewGuid();
        var waiter = new FakeWaiter { WaitForCancellation = true };
        var response = await RulesWriteEndpoints.CompleteAsync(Success(jobId), false, true, waiter, Configuration(1), http, default);
        Assert.Equal(200, ((IStatusCodeHttpResult)response).StatusCode);
        Assert.Equal(jobId.ToString(), http.Response.Headers["X-Recalc-Job-Id"].ToString());
        var body = Assert.IsType<JsonObject>(((IValueHttpResult)response).Value);
        Assert.Equal("pending", body["recalc"]!["status"]!.GetValue<string>());
    }

    [Fact]
    public async Task Conflicts_are_problem_details_with_current_or_conflicting_id()
    {
        var current = Success(null).Rule!;
        var conflict = new RuleMutationResult(null, "conflict", current, new Dictionary<string, string[]>(), [], null);
        var overlap = conflict with { Error = "rule_overlap" };
        foreach (var result in new[] { conflict, overlap })
        {
            var response = await RulesWriteEndpoints.CompleteAsync(result, false, false, new FakeWaiter(), Configuration(), new DefaultHttpContext(), default);
            Assert.Equal(409, ((IStatusCodeHttpResult)response).StatusCode);
            var problem = Assert.IsType<Microsoft.AspNetCore.Mvc.ProblemDetails>(((IValueHttpResult)response).Value);
            Assert.Equal("/problems/" + result.Error, problem.Type);
            if (result.Error == "conflict") Assert.NotNull(problem.Extensions["current"]);
            else Assert.Equal(current.Id, problem.Extensions["conflictingRuleId"]);
        }
    }

    private static RuleMutationResult Success(Guid? jobId)
    {
        var draft = new RuleDraft("test", "presence", "skud", "late_arrival",
            new RuleCondition("lateMinutes", "gt", 5, "мин"), JsonSerializer.SerializeToElement(new { }),
            new RuleAction("score", 2), false, "low", new RuleScope(["*"], ["*"]), null, null, false);
        var snapshot = new RuleSnapshot(Guid.NewGuid(), "USR-0001", "scoring", 2, true, draft,
            JsonSerializer.SerializeToElement(new { }), DateTimeOffset.UtcNow, null, "toggle", []);
        return new RuleMutationResult(snapshot, null, null, new Dictionary<string, string[]>(), [], jobId);
    }

    private static IConfiguration Configuration(int timeout = 10) => new ConfigurationBuilder()
        .AddInMemoryCollection(new Dictionary<string, string?> { ["Rules:WaitRecalcTimeoutSec"] = timeout.ToString() }).Build();

    private sealed class FakeWaiter : IRuleRecalcWaiter
    {
        public RuleRecalcResult Result { get; init; } = new("unavailable");
        public bool WaitForCancellation { get; init; }
        public Guid ReceivedJob { get; private set; }

        public async Task<RuleRecalcResult> WaitAsync(Guid jobId, CancellationToken cancellationToken)
        {
            ReceivedJob = jobId;
            if (WaitForCancellation) await Task.Delay(Timeout.InfiniteTimeSpan, cancellationToken);
            return Result;
        }
    }
}

public sealed class RulesEnableRecalcTests(IdentityFixture fixture) : IClassFixture<IdentityFixture>
{
    [Fact]
    public async Task Create_and_enable_returns_job_for_second_revision_after_two_scheduled_revisions()
    {
        const string login = "rules.enable.admin";
        const string password = "Synthetic-Rules-Password-2026!";
        var roleId = Guid.NewGuid();
        await using (var connection = new NpgsqlConnection(fixture.AppConnectionString))
        {
            await connection.OpenAsync();
            await using var command = new NpgsqlCommand("INSERT INTO ktm.job_roles (id, code, name) VALUES (@id, @code, 'Pilot')", connection);
            command.Parameters.AddWithValue("id", roleId);
            command.Parameters.AddWithValue("code", "RULES-" + roleId.ToString("N"));
            await command.ExecuteNonQueryAsync();
        }

        var scheduler = new RecordingScheduler();
        using var factory = fixture.Factory.WithWebHostBuilder(builder =>
        {
            var settings = new Dictionary<string, string?>
            {
                ["Identity:Providers:0"] = "local",
                ["Identity:Local:AdminLogin"] = login,
                ["Identity:Local:AdminPassword"] = password
            };
            builder.ConfigureAppConfiguration(configuration => configuration.AddInMemoryCollection(settings));
            foreach (var (key, value) in settings) builder.UseSetting(key, value);
            builder.ConfigureTestServices(services =>
            {
                services.RemoveAll<IRuleRecalcScheduler>();
                services.AddSingleton<IRuleRecalcScheduler>(scheduler);
            });
        });
        using var client = factory.CreateClient();
        using var loginResponse = await client.PostAsJsonAsync("/api/v1/auth/login", new { login, secret = password });
        Assert.Equal(HttpStatusCode.OK, loginResponse.StatusCode);
        var token = (await loginResponse.Content.ReadFromJsonAsync<JsonElement>()).GetProperty("accessToken").GetString();
        client.DefaultRequestHeaders.Authorization = new AuthenticationHeaderValue("Bearer", token);

        using var response = await client.PostAsJsonAsync("/api/v1/rules?enable=true", new
        {
            name = "Pilot lateness", typeId = "presence", sourceId = "skud", conditionType = "late_arrival",
            condition = new { fieldId = "lateMinutes", @operator = "gt", threshold = 5, unit = "мин" },
            @params = new { shift = new { mode = "schedule" }, category = "auto" },
            action = new { kind = "score", weightPoints = 2 }, severity = "low", autoConfirm = false,
            scope = new { departmentIds = new[] { "*" }, roleIds = new[] { roleId.ToString() } }, retroactive = false
        });
        Assert.Equal(HttpStatusCode.Created, response.StatusCode);
        var rule = await response.Content.ReadFromJsonAsync<JsonElement>();
        var ruleId = rule.GetProperty("id").GetGuid();
        Assert.Equal(2, rule.GetProperty("revision").GetInt32());
        Assert.Equal("active", rule.GetProperty("status").GetString());
        Assert.Equal(new[] { 1, 2 }, scheduler.Calls.Select(call => call.Revision));
        Assert.All(scheduler.Calls, call => Assert.Equal(ruleId, call.RuleId));
        Assert.NotEqual(scheduler.Calls[0].JobId, scheduler.Calls[1].JobId);
        Assert.Equal(scheduler.Calls[1].JobId.ToString(), response.Headers.GetValues("X-Recalc-Job-Id").Single());

        await using var verify = new NpgsqlConnection(fixture.AppConnectionString);
        await verify.OpenAsync();
        await using var versions = new NpgsqlCommand("SELECT version, enabled FROM ktm.interpretation_rule_versions WHERE rule_id = @id ORDER BY version", verify);
        versions.Parameters.AddWithValue("id", ruleId);
        await using var reader = await versions.ExecuteReaderAsync();
        Assert.True(await reader.ReadAsync());
        Assert.Equal(1, reader.GetInt32(0));
        Assert.False(reader.GetBoolean(1));
        Assert.True(await reader.ReadAsync());
        Assert.Equal(2, reader.GetInt32(0));
        Assert.True(reader.GetBoolean(1));
        Assert.False(await reader.ReadAsync());
    }

    private sealed class RecordingScheduler : IRuleRecalcScheduler
    {
        public List<(Guid RuleId, int Revision, Guid JobId)> Calls { get; } = [];

        public Task<Guid?> EnqueueAsync(IRuleWriteSession session, Guid ruleId, int revision, CancellationToken cancellationToken)
        {
            var job = Guid.NewGuid();
            Calls.Add((ruleId, revision, job));
            return Task.FromResult<Guid?>(job);
        }
    }
}
