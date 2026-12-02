using System.Net;
using System.Net.Http.Headers;
using Ktm.Identity.Application;

namespace Ktm.DataSaver.Tests.Admin;

public sealed class ReprocessingAuthorizationTests
{
    private const string Jobs = "/admin/v1/reprocessing/jobs";

    [Theory]
    [InlineData("GET", "")]
    [InlineData("POST", "")]
    [InlineData("GET", "/cd95ce24-48c6-4791-9c52-72b8d502fb34")]
    [InlineData("GET", "/cd95ce24-48c6-4791-9c52-72b8d502fb34/report")]
    [InlineData("POST", "/cd95ce24-48c6-4791-9c52-72b8d502fb34/cancel")]
    public async Task EveryJobOperationRequiresBearer(string method, string suffix)
    {
        await using var host = await AdminTestHost.StartAsync(AdminTestHost.Messages(), authenticate: false);
        using var request = new HttpRequestMessage(new HttpMethod(method), Jobs + suffix);
        using var response = await host.Client.SendAsync(request);
        await AssertProblemAsync(response, HttpStatusCode.Unauthorized);
        Assert.Equal("Bearer", Assert.Single(response.Headers.WwwAuthenticate).Scheme);
        Assert.Equal(0, host.Source.Opened);
    }

    [Fact]
    public async Task AdminAccessIsRevokedWhenPrimaryRoleChanges()
    {
        await using var host = await AdminTestHost.StartAsync(AdminTestHost.Messages());
        using var allowed = await host.Client.GetAsync(Jobs);
        Assert.Equal(HttpStatusCode.OK, allowed.StatusCode);

        host.Sessions.Snapshot = new IdentitySessionState(true, 0, false, "executive");
        using var revoked = await host.Client.GetAsync(Jobs);
        await AssertProblemAsync(revoked, HttpStatusCode.Forbidden);
    }

    [Fact]
    public async Task ExecutiveBearerCannotAccessJobs()
    {
        await using var host = await AdminTestHost.StartAsync(AdminTestHost.Messages());
        host.Sessions.Snapshot = new IdentitySessionState(true, 0, false, "executive");
        host.Client.DefaultRequestHeaders.Authorization = new AuthenticationHeaderValue("Bearer", AdminTestHost.CreateToken("executive"));
        using var response = await host.Client.GetAsync(Jobs);
        await AssertProblemAsync(response, HttpStatusCode.Forbidden);
    }

    [Fact]
    public async Task PasswordChangeRequiredReturnsTypedForbidden()
    {
        await using var host = await AdminTestHost.StartAsync(AdminTestHost.Messages());
        host.Sessions.Snapshot = new IdentitySessionState(true, 0, true, IdentityRoles.Admin);
        using var response = await host.Client.GetAsync(Jobs);
        var body = await AssertProblemAsync(response, HttpStatusCode.Forbidden);
        Assert.Equal("/problems/password-change-required", body.GetProperty("type").GetString());
    }

    [Theory]
    [InlineData(false, 0)]
    [InlineData(true, 1)]
    public async Task InactiveAccountOrNewCredentialVersionInvalidatesBearer(bool active, long currentVersion)
    {
        await using var host = await AdminTestHost.StartAsync(AdminTestHost.Messages());
        host.Sessions.Snapshot = new IdentitySessionState(active, currentVersion, false, IdentityRoles.Admin);
        using var response = await host.Client.GetAsync(Jobs);
        await AssertProblemAsync(response, HttpStatusCode.Unauthorized);
    }

    [Theory]
    [InlineData("/health/live")]
    [InlineData("/admin/v1/sections")]
    public async Task HealthAndDiscoveryRemainPublic(string route)
    {
        await using var host = await AdminTestHost.StartAsync(AdminTestHost.Messages(), authenticate: false);
        using var response = await host.Client.GetAsync(route);
        Assert.Equal(HttpStatusCode.OK, response.StatusCode);
    }

    private static async Task<System.Text.Json.JsonElement> AssertProblemAsync(HttpResponseMessage response, HttpStatusCode status)
    {
        Assert.Equal(status, response.StatusCode);
        Assert.Equal("application/problem+json", response.Content.Headers.ContentType?.MediaType);
        var body = await Json.OfAsync(response);
        Assert.Equal((int)status, body.GetProperty("status").GetInt32());
        Assert.False(string.IsNullOrWhiteSpace(body.GetProperty("traceId").GetString()));
        return body;
    }
}
