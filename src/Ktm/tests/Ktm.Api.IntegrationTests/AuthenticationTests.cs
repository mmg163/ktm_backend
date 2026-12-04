using System.Net;
using System.Net.Http.Headers;
using System.Net.Http.Json;
using System.Security.Cryptography;
using System.Text;
using System.Text.Json;
using Npgsql;
using Microsoft.AspNetCore.Hosting;
using Microsoft.Extensions.Configuration;
using Microsoft.IdentityModel.JsonWebTokens;
using Microsoft.IdentityModel.Tokens;
using Xunit;

namespace Ktm.Api.IntegrationTests;

public sealed class AuthenticationTests(IdentityFixture fixture) : IClassFixture<IdentityFixture>
{
    [Fact]
    public async Task Login_refresh_and_reuse_revoke_the_family_and_preserve_profile()
    {
        using var client = fixture.Factory.CreateClient();
        var first = await LoginAsync(client);
        var profile = await MeAsync(client, first.AccessToken);
        Assert.Equal("ivanov", profile.GetProperty("login").GetString());
        Assert.Empty(profile.GetProperty("rulesCapabilities").EnumerateArray());
        Assert.Equal(JsonValueKind.Null, profile.GetProperty("rulesScope").ValueKind);
        Assert.Equal(JsonValueKind.Null, profile.GetProperty("employeeId").ValueKind);
        Assert.EndsWith("Z", profile.GetProperty("lastLoginAt").GetString());

        var rotated = await RefreshAsync(client, first.RefreshToken);
        Assert.Equal(HttpStatusCode.OK, rotated.StatusCode);
        var second = (await rotated.Content.ReadFromJsonAsync<Tokens>())!;
        Assert.NotEqual(first.RefreshToken, second.RefreshToken);
        var refreshedProfile = await MeAsync(client, second.AccessToken);
        Assert.Equal(profile.GetProperty("name").GetString(), refreshedProfile.GetProperty("name").GetString());
        Assert.Equal(profile.GetProperty("groups").GetRawText(), refreshedProfile.GetProperty("groups").GetRawText());

        var reuse = await RefreshAsync(client, first.RefreshToken);
        Assert.Equal(HttpStatusCode.Unauthorized, reuse.StatusCode);
        Assert.Equal(HttpStatusCode.Unauthorized, (await RefreshAsync(client, second.RefreshToken)).StatusCode);
        await AssertFamilyRevokedAsync(first.RefreshToken);
        Assert.DoesNotContain(first.AccessToken, fixture.Logs.Text);
        Assert.DoesNotContain(first.RefreshToken, fixture.Logs.Text);
        Assert.DoesNotContain(second.RefreshToken, fixture.Logs.Text);
        Assert.DoesNotContain("correct-secret", fixture.Logs.Text);
        Assert.DoesNotContain(Convert.ToHexString(SHA256.HashData(Encoding.UTF8.GetBytes(first.RefreshToken))), fixture.Logs.Text, StringComparison.OrdinalIgnoreCase);
    }

    [Fact]
    public async Task Unknown_login_and_wrong_secret_have_same_public_error()
    {
        using var client = fixture.Factory.CreateClient();
        var missing = await client.PostAsJsonAsync("/api/v1/auth/login", new { login = "unknown-user", secret = "sensitive-test-secret" });
        var wrong = await client.PostAsJsonAsync("/api/v1/auth/login", new { login = "ivanov", secret = "sensitive-test-secret" });
        Assert.Equal(HttpStatusCode.Unauthorized, missing.StatusCode);
        Assert.Equal(HttpStatusCode.Unauthorized, wrong.StatusCode);
        Assert.Equal("application/problem+json", missing.Content.Headers.ContentType?.MediaType);
        var missingJson = JsonDocument.Parse(await missing.Content.ReadAsStringAsync()).RootElement;
        var wrongJson = JsonDocument.Parse(await wrong.Content.ReadAsStringAsync()).RootElement;
        foreach (var property in new[] { "type", "title", "status", "detail" })
        {
            Assert.Equal(missingJson.GetProperty(property).GetRawText(), wrongJson.GetProperty(property).GetRawText());
        }
        Assert.False(string.IsNullOrWhiteSpace(missingJson.GetProperty("traceId").GetString()));
        Assert.DoesNotContain("sensitive-test-secret", fixture.Logs.Text);
        Assert.DoesNotContain("sensitive-test-secret", missingJson.GetRawText());
        Assert.DoesNotContain("sensitive-test-secret", wrongJson.GetRawText());
    }

    [Fact]
    public async Task Logout_is_idempotent_and_rejects_further_refresh()
    {
        using var client = fixture.Factory.CreateClient();
        var tokens = await LoginAsync(client);
        Assert.Equal(HttpStatusCode.NoContent, (await client.PostAsJsonAsync("/api/v1/auth/logout", new { refreshToken = tokens.RefreshToken })).StatusCode);
        Assert.Equal(HttpStatusCode.NoContent, (await client.PostAsJsonAsync("/api/v1/auth/logout", new { refreshToken = tokens.RefreshToken })).StatusCode);
        Assert.Equal(HttpStatusCode.NoContent, (await client.PostAsJsonAsync("/api/v1/auth/logout", new { refreshToken = "unknown-token" })).StatusCode);
        Assert.Equal(HttpStatusCode.Unauthorized, (await RefreshAsync(client, tokens.RefreshToken)).StatusCode);
    }

    [Fact]
    public async Task Bad_input_and_missing_or_invalid_bearer_return_problem_details()
    {
        using var client = fixture.Factory.CreateClient();
        var bad = await client.PostAsJsonAsync("/api/v1/auth/login", new { login = "", secret = "x" });
        Assert.Equal(HttpStatusCode.BadRequest, bad.StatusCode);
        Assert.Equal("application/problem+json", bad.Content.Headers.ContentType?.MediaType);
        var errors = JsonDocument.Parse(await bad.Content.ReadAsStringAsync()).RootElement.GetProperty("errors");
        Assert.True(errors.TryGetProperty("login", out _));
        var empty = await client.PostAsJsonAsync("/api/v1/auth/login", new { });
        Assert.Equal(HttpStatusCode.BadRequest, empty.StatusCode);
        Assert.Equal("application/problem+json", empty.Content.Headers.ContentType?.MediaType);
        var missing = await client.GetAsync("/api/v1/auth/me");
        Assert.Equal(HttpStatusCode.Unauthorized, missing.StatusCode);
        Assert.Equal("application/problem+json", missing.Content.Headers.ContentType?.MediaType);
        Assert.Contains(missing.Headers.WwwAuthenticate, header => header.Scheme == "Bearer");
        client.DefaultRequestHeaders.Authorization = new AuthenticationHeaderValue("Bearer", "invalid");
        var invalid = await client.GetAsync("/api/v1/auth/me");
        Assert.Equal(HttpStatusCode.Unauthorized, invalid.StatusCode);
        Assert.Equal("application/problem+json", invalid.Content.Headers.ContentType?.MediaType);
        Assert.Contains(invalid.Headers.WwwAuthenticate, header => header.Scheme == "Bearer");
    }

    [Fact]
    public async Task Bearer_validation_rejects_expired_and_unknown_key_tokens()
    {
        using var client = fixture.Factory.CreateClient();
        foreach (var token in new[] { CreateJwt("test-key", DateTime.UtcNow.AddMinutes(-2)), CreateJwt("unknown", DateTime.UtcNow.AddMinutes(5)) })
        {
            using var request = new HttpRequestMessage(HttpMethod.Get, "/api/v1/auth/me");
            request.Headers.Authorization = new AuthenticationHeaderValue("Bearer", token);
            var response = await client.SendAsync(request);
            Assert.Equal(HttpStatusCode.Unauthorized, response.StatusCode);
            Assert.Equal("application/problem+json", response.Content.Headers.ContentType?.MediaType);
        }
    }

    [Fact]
    public async Task Old_signing_key_is_accepted_during_rotation_and_rejected_after_removal()
    {
        using var original = fixture.Factory.CreateClient();
        var tokens = await LoginAsync(original);
        var newKey = Convert.ToBase64String(Enumerable.Range(33, 32).Select(i => (byte)i).ToArray());
        var oldKey = Convert.ToBase64String(Enumerable.Range(1, 32).Select(i => (byte)i).ToArray());
        var settings = new Dictionary<string, string?>
        {
            ["Identity:Tokens:SigningKeys:0:Kid"] = "new-key",
            ["Identity:Tokens:SigningKeys:0:Key"] = newKey,
            ["Identity:Tokens:SigningKeys:1:Kid"] = "test-key",
            ["Identity:Tokens:SigningKeys:1:Key"] = oldKey
        };
        using var rotationFactory = fixture.Factory.WithWebHostBuilder(builder =>
            builder.ConfigureAppConfiguration(config => config.AddInMemoryCollection(settings)));
        using var rotationClient = rotationFactory.CreateClient();
        Assert.Equal("ivanov", (await MeAsync(rotationClient, tokens.AccessToken)).GetProperty("login").GetString());

        settings["Identity:Tokens:SigningKeys:1:Kid"] = "retired-key";
        settings["Identity:Tokens:SigningKeys:1:Key"] = newKey;
        using var retiredFactory = fixture.Factory.WithWebHostBuilder(builder =>
            builder.ConfigureAppConfiguration(config => config.AddInMemoryCollection(settings)));
        using var retiredClient = retiredFactory.CreateClient();
        using var request = new HttpRequestMessage(HttpMethod.Get, "/api/v1/auth/me");
        request.Headers.Authorization = new AuthenticationHeaderValue("Bearer", tokens.AccessToken);
        Assert.Equal(HttpStatusCode.Unauthorized, (await retiredClient.SendAsync(request)).StatusCode);
    }

    [Fact]
    public async Task Concurrent_refresh_of_the_same_token_revokes_the_winning_successor()
    {
        using var client = fixture.Factory.CreateClient();
        var first = await LoginAsync(client);
        await using var familyLock = await LockFamilyAsync(first.RefreshToken);
        var firstRefresh = RefreshAsync(client, first.RefreshToken);
        var secondRefresh = RefreshAsync(client, first.RefreshToken);
        await WaitForFamilyWaitersAsync(familyLock.FamilyId);
        await familyLock.ReleaseAsync();
        var responses = await Task.WhenAll(firstRefresh, secondRefresh);
        Assert.Single(responses, response => response.StatusCode == HttpStatusCode.OK);
        Assert.Single(responses, response => response.StatusCode == HttpStatusCode.Unauthorized);
        var success = responses.Single(response => response.StatusCode == HttpStatusCode.OK);
        var next = (await success.Content.ReadFromJsonAsync<Tokens>())!;
        Assert.Equal(HttpStatusCode.Unauthorized, (await RefreshAsync(client, next.RefreshToken)).StatusCode);
        await AssertFamilyRevokedAsync(first.RefreshToken);
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task Refresh_racing_logout_or_reuse_of_ancestor_cannot_leave_live_successor(bool reuse)
    {
        using var client = fixture.Factory.CreateClient();
        var first = await LoginAsync(client);
        var secondResponse = await RefreshAsync(client, first.RefreshToken);
        var second = (await secondResponse.Content.ReadFromJsonAsync<Tokens>())!;
        await using var familyLock = await LockFamilyAsync(first.RefreshToken);
        var rotate = RefreshAsync(client, second.RefreshToken);
        var revoke = reuse
            ? RefreshAsync(client, first.RefreshToken)
            : client.PostAsJsonAsync("/api/v1/auth/logout", new { refreshToken = first.RefreshToken });
        await WaitForFamilyWaitersAsync(familyLock.FamilyId);
        await familyLock.ReleaseAsync();
        var responses = await Task.WhenAll(rotate, revoke);
        Assert.Equal(reuse ? HttpStatusCode.Unauthorized : HttpStatusCode.NoContent, responses[1].StatusCode);
        if (responses[0].StatusCode == HttpStatusCode.OK)
        {
            var successor = (await responses[0].Content.ReadFromJsonAsync<Tokens>())!;
            Assert.Equal(HttpStatusCode.Unauthorized, (await RefreshAsync(client, successor.RefreshToken)).StatusCode);
        }
        else Assert.Equal(HttpStatusCode.Unauthorized, responses[0].StatusCode);
        await AssertFamilyRevokedAsync(first.RefreshToken);
    }

    private static async Task<Tokens> LoginAsync(HttpClient client)
    {
        var response = await client.PostAsJsonAsync("/api/v1/auth/login", new { login = "ivanov", secret = "correct-secret" });
        Assert.Equal(HttpStatusCode.OK, response.StatusCode);
        return (await response.Content.ReadFromJsonAsync<Tokens>())!;
    }

    private static Task<HttpResponseMessage> RefreshAsync(HttpClient client, string token) =>
        client.PostAsJsonAsync("/api/v1/auth/refresh", new { refreshToken = token });

    private static string CreateJwt(string keyId, DateTime expires)
    {
        var key = new SymmetricSecurityKey(Enumerable.Range(1, 32).Select(i => (byte)i).ToArray()) { KeyId = keyId };
        var descriptor = new SecurityTokenDescriptor
        {
            Issuer = "ktm-integration-tests",
            Audience = "ktm-api-tests",
            IssuedAt = expires.AddMinutes(-15),
            Expires = expires,
            SigningCredentials = new SigningCredentials(key, SecurityAlgorithms.HmacSha256),
            Claims = new Dictionary<string, object> { ["sub"] = Guid.NewGuid().ToString(), ["name"] = "test" }
        };
        return new JsonWebTokenHandler { SetDefaultTimesOnTokenCreation = false }.CreateToken(descriptor);
    }

    private static async Task<JsonElement> MeAsync(HttpClient client, string token)
    {
        using var request = new HttpRequestMessage(HttpMethod.Get, "/api/v1/auth/me");
        request.Headers.Authorization = new AuthenticationHeaderValue("Bearer", token);
        var response = await client.SendAsync(request);
        Assert.Equal(HttpStatusCode.OK, response.StatusCode);
        return (await response.Content.ReadFromJsonAsync<JsonElement>());
    }

    private async Task AssertFamilyRevokedAsync(string token)
    {
        await using var connection = new NpgsqlConnection(fixture.AppConnectionString);
        await connection.OpenAsync();
        await using var command = new NpgsqlCommand("SELECT count(*) FROM ktm.refresh_tokens WHERE family_id = (SELECT family_id FROM ktm.refresh_tokens WHERE token_hash = @hash) AND revoked_at IS NULL", connection);
        command.Parameters.AddWithValue("hash", SHA256.HashData(Encoding.UTF8.GetBytes(token)));
        Assert.Equal(0L, (long)(await command.ExecuteScalarAsync())!);
    }

    private async Task<FamilyLock> LockFamilyAsync(string token)
    {
        var connection = new NpgsqlConnection(fixture.AppConnectionString);
        await connection.OpenAsync();
        var transaction = await connection.BeginTransactionAsync();
        await using var find = new NpgsqlCommand("SELECT family_id FROM ktm.refresh_tokens WHERE token_hash = @hash", connection, transaction);
        find.Parameters.AddWithValue("hash", SHA256.HashData(Encoding.UTF8.GetBytes(token)));
        var familyId = (Guid)(await find.ExecuteScalarAsync())!;
        await using var acquire = new NpgsqlCommand("SELECT pg_advisory_xact_lock(hashtextextended(@family, 0))", connection, transaction);
        acquire.Parameters.AddWithValue("family", familyId.ToString("D"));
        await acquire.ExecuteNonQueryAsync();
        return new FamilyLock(connection, transaction, familyId);
    }

    private async Task WaitForFamilyWaitersAsync(Guid familyId)
    {
        await using var connection = new NpgsqlConnection(fixture.AppConnectionString);
        await connection.OpenAsync();
        await using var command = new NpgsqlCommand("""
            SELECT EXISTS (
                SELECT 1 FROM pg_locks AS family_waiter
                WHERE family_waiter.locktype = 'advisory' AND NOT family_waiter.granted
                  AND family_waiter.objsubid = 1
                  AND family_waiter.database = (SELECT oid FROM pg_database WHERE datname = current_database())
                  AND family_waiter.classid::bigint = ((hashtextextended(@family, 0) >> 32) & 4294967295)
                  AND family_waiter.objid::bigint = (hashtextextended(@family, 0) & 4294967295)
                  AND EXISTS (
                      SELECT 1 FROM pg_stat_activity AS user_waiter
                      WHERE family_waiter.pid = ANY(pg_blocking_pids(user_waiter.pid))
                  )
            )
            """, connection);
        command.Parameters.AddWithValue("family", familyId.ToString("D"));
        using var timeout = new CancellationTokenSource(TimeSpan.FromSeconds(15));
        while (!(bool)(await command.ExecuteScalarAsync(timeout.Token))!)
        {
            await Task.Delay(50, timeout.Token);
        }
    }

    private sealed class FamilyLock(NpgsqlConnection connection, NpgsqlTransaction transaction, Guid familyId) : IAsyncDisposable
    {
        public Guid FamilyId { get; } = familyId;
        public Task ReleaseAsync() => transaction.CommitAsync();
        public async ValueTask DisposeAsync()
        {
            await transaction.DisposeAsync();
            await connection.DisposeAsync();
        }
    }

    private sealed record Tokens(string AccessToken, string TokenType, int ExpiresIn, string RefreshToken);
}
