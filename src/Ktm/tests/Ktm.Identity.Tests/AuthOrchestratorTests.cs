using System.Security.Cryptography;
using System.Text;
using Ktm.Identity.Application;
using Microsoft.Extensions.Time.Testing;
using Xunit;

namespace Ktm.Identity.Tests;

public sealed class AuthOrchestratorTests
{
    [Fact]
    public async Task Login_WhenCredentialsChangeBeforeSessionCreation_DoesNotIssueTokens()
    {
        var harness = new Harness();
        harness.Tokens.RejectCreation = true;
        var auth = harness.Create([new Provider("local", IdentityAuthStatus.Success)], ["local"]);

        var result = await auth.LoginAsync("ivan", "password", "trace", CancellationToken.None);

        Assert.Null(result);
        Assert.Null(harness.Issuer.LastUser);
        Assert.Null(harness.Tokens.Created);
        Assert.Contains(harness.Audit.Events, item => item.Type == "login_failure");
    }

    [Fact]
    public async Task Login_UsesConfiguredOrderAndStopsAtSuccess()
    {
        var harness = new Harness();
        var missing = new Provider("first", IdentityAuthStatus.AccountNotFound);
        var valid = new Provider("second", IdentityAuthStatus.Success);
        var unused = new Provider("third", IdentityAuthStatus.Success);
        var auth = harness.Create([unused, valid, missing], ["first", "second", "third"]);

        var pair = await auth.LoginAsync("ivan", "password", "trace", CancellationToken.None);

        Assert.NotNull(pair);
        Assert.Equal("Bearer", pair.TokenType);
        Assert.Equal(900, pair.ExpiresIn);
        Assert.Equal(1, missing.Calls);
        Assert.Equal(1, valid.Calls);
        Assert.Equal(0, unused.Calls);
        Assert.Equal("second", harness.Users.User!.Provider);
        Assert.Equal("Ivan", harness.Users.User.DisplayName);
        Assert.Equal(["operators"], harness.Users.User.Groups);
        Assert.NotEqual(Encoding.UTF8.GetBytes(pair.RefreshToken), harness.Tokens.Created!.TokenHash);
        Assert.Equal(SHA256.HashData(Encoding.UTF8.GetBytes(pair.RefreshToken)), harness.Tokens.Created.TokenHash);
        Assert.Equal(TimeSpan.FromDays(14), harness.Tokens.Created.ExpiresAt - harness.Tokens.Created.CreatedAt);
        Assert.Contains(harness.Audit.Events, item => item.Type == "login_success" && item.TraceId == "trace");
    }

    [Theory]
    [InlineData(IdentityAuthStatus.InvalidCredentials, "invalid_credentials")]
    [InlineData(IdentityAuthStatus.Locked, "locked")]
    [InlineData(IdentityAuthStatus.ProviderUnavailable, "provider_unavailable")]
    public async Task Login_TerminalFailureStopsFallbackAndWritesAudit(IdentityAuthStatus status, string reason)
    {
        var harness = new Harness();
        var first = new Provider("first", status);
        var second = new Provider("second", IdentityAuthStatus.Success);
        var auth = harness.Create([first, second], ["first", "second"]);

        var pair = await auth.LoginAsync("ivan", "password", "trace", CancellationToken.None);

        Assert.Null(pair);
        Assert.Equal(0, second.Calls);
        Assert.Contains(harness.Audit.Events, item => item.Type == "login_failure" && item.Reason == reason);
        Assert.Equal(status == IdentityAuthStatus.Locked, harness.Audit.Events.Any(item => item.Type == "lockout"));
    }

    [Fact]
    public async Task Login_AllProvidersMissingReturnsSameFailureShape()
    {
        var harness = new Harness();
        var first = new Provider("first", IdentityAuthStatus.AccountNotFound);
        var second = new Provider("second", IdentityAuthStatus.AccountNotFound);
        var auth = harness.Create([first, second], ["first", "second"]);

        Assert.Null(await auth.LoginAsync("missing", "password", "trace", CancellationToken.None));
        Assert.Equal(1, first.Calls);
        Assert.Equal(1, second.Calls);
        Assert.Equal("account_not_found", Assert.Single(harness.Audit.Events).Reason);
    }

    [Fact]
    public async Task Login_ExistingUserRetainsIdAndUpdatesSnapshot()
    {
        var harness = new Harness();
        var provider = new Provider("first", IdentityAuthStatus.Success);
        var auth = harness.Create([provider], ["first"]);
        await auth.LoginAsync("ivan", "password", "trace", CancellationToken.None);
        var id = harness.Users.User!.Id;
        provider.DisplayName = "New name";
        harness.Time.Advance(TimeSpan.FromMinutes(1));

        await auth.LoginAsync("new-login", "password", "trace", CancellationToken.None);

        Assert.Equal(id, harness.Users.User!.Id);
        Assert.Equal("new-login", harness.Users.User.Login);
        Assert.Equal("New name", harness.Users.User.DisplayName);
        Assert.Equal(harness.Time.GetUtcNow(), harness.Users.User.LastLoginAt);
    }

    [Fact]
    public async Task Login_InactiveUserIsRejectedWithoutChangingProfile()
    {
        var harness = new Harness();
        var provider = new Provider("first", IdentityAuthStatus.Success);
        var auth = harness.Create([provider], ["first"]);
        await auth.LoginAsync("ivan", "password", "trace", CancellationToken.None);
        harness.Users.User = harness.Users.User! with { Active = false };
        var original = harness.Users.User;
        provider.DisplayName = "Changed";

        var pair = await auth.LoginAsync("ivan", "password", "trace", CancellationToken.None);

        Assert.Null(pair);
        Assert.Equal(original, harness.Users.User);
        Assert.Contains(harness.Audit.Events, item => item.Reason == "inactive_user");
    }

    [Fact]
    public async Task Login_WaitsUntilMinimumDurationForFailures()
    {
        var harness = new Harness();
        var provider = new Provider("first", IdentityAuthStatus.AccountNotFound);
        var auth = harness.Create([provider], ["first"], TimeSpan.FromMilliseconds(250));

        var pending = auth.LoginAsync("missing", "password", "trace", CancellationToken.None);
        Assert.False(pending.IsCompleted);
        harness.Time.Advance(TimeSpan.FromMilliseconds(249));
        Assert.False(pending.IsCompleted);
        harness.Time.Advance(TimeSpan.FromMilliseconds(1));
        Assert.Null(await pending);
    }

    [Fact]
    public async Task Login_WaitsUntilMinimumDurationOnSuccess()
    {
        var harness = new Harness();
        var provider = new Provider("first", IdentityAuthStatus.Success);
        var auth = harness.Create([provider], ["first"], TimeSpan.FromMilliseconds(250));

        var pending = auth.LoginAsync("ivan", "password", "trace", CancellationToken.None);
        Assert.False(pending.IsCompleted);
        harness.Time.Advance(TimeSpan.FromMilliseconds(250));

        Assert.NotNull(await pending);
    }

    [Theory]
    [InlineData(null, "Valid name")]
    [InlineData("external-id", " ")]
    public async Task Login_InvalidProviderProfileFailsBeforeCreatingUser(string? externalId, string displayName)
    {
        var harness = new Harness();
        var provider = new Provider("first", IdentityAuthStatus.Success)
        {
            ExternalId = externalId,
            DisplayName = displayName
        };
        var auth = harness.Create([provider], ["first"]);

        await Assert.ThrowsAsync<InvalidOperationException>(() =>
            auth.LoginAsync("ivan", "password", "trace", CancellationToken.None));

        Assert.Null(harness.Users.User);
        Assert.Null(harness.Tokens.Created);
    }

    [Fact]
    public async Task Refresh_RotatesAndUsesPersistedProfile()
    {
        var harness = new Harness();
        var auth = harness.Create([new Provider("first", IdentityAuthStatus.Success)], ["first"]);
        var login = await auth.LoginAsync("ivan", "password", "trace", CancellationToken.None);
        harness.Users.User = harness.Users.User! with { DisplayName = "Updated", Groups = ["supervisors"], Role = "manager" };

        var pair = (await auth.RefreshAsync(login!.RefreshToken, "trace", CancellationToken.None)).Tokens;

        Assert.NotNull(pair);
        Assert.NotEqual(login.RefreshToken, pair.RefreshToken);
        Assert.Equal("Updated", harness.Issuer.LastUser!.DisplayName);
        Assert.Equal(["supervisors"], harness.Issuer.LastUser.Groups);
        Assert.Equal("manager", harness.Issuer.LastUser.Role);
        Assert.Equal(harness.Tokens.Created!.FamilyId, harness.Tokens.LastRotated!.FamilyId);
        Assert.Equal(harness.Tokens.Created.ExpiresAt, harness.Tokens.LastRotated.ExpiresAt);
    }

    [Fact]
    public async Task Refresh_ReusedTokenRevokesFamilyAndAuditsLockout()
    {
        var harness = new Harness();
        var auth = harness.Create([new Provider("first", IdentityAuthStatus.Success)], ["first"]);
        var login = await auth.LoginAsync("ivan", "password", "trace", CancellationToken.None);
        var rotated = (await auth.RefreshAsync(login!.RefreshToken, "trace", CancellationToken.None)).Tokens;

        Assert.Null((await auth.RefreshAsync(login.RefreshToken, "trace", CancellationToken.None)).Tokens);
        Assert.Null((await auth.RefreshAsync(rotated!.RefreshToken, "trace", CancellationToken.None)).Tokens);
        Assert.Contains(harness.Audit.Events, item => item.Type == "lockout" && item.Reason == "refresh_reuse");
    }

    [Fact]
    public async Task Refresh_ExpiredFamilyIsRejected()
    {
        var harness = new Harness();
        var auth = harness.Create([new Provider("first", IdentityAuthStatus.Success)], ["first"]);
        var login = await auth.LoginAsync("ivan", "password", "trace", CancellationToken.None);
        harness.Time.Advance(TimeSpan.FromDays(14));

        Assert.Null((await auth.RefreshAsync(login!.RefreshToken, "trace", CancellationToken.None)).Tokens);
    }

    [Fact]
    public async Task Logout_RevokesFamilyAndUnknownLogoutIsSafe()
    {
        var harness = new Harness();
        var auth = harness.Create([new Provider("first", IdentityAuthStatus.Success)], ["first"]);
        var login = await auth.LoginAsync("ivan", "password", "trace", CancellationToken.None);

        await auth.LogoutAsync(login!.RefreshToken, "trace", CancellationToken.None);
        await auth.LogoutAsync("unknown", "trace", CancellationToken.None);

        Assert.Null((await auth.RefreshAsync(login.RefreshToken, "trace", CancellationToken.None)).Tokens);
        Assert.Equal(2, harness.Audit.Events.Count(item => item.Type == "logout"));
    }

    [Fact]
    public async Task RefreshAndLogout_RejectImpossibleTokenFormatsWithoutCallingStore()
    {
        var harness = new Harness();
        var auth = harness.Create([new Provider("first", IdentityAuthStatus.Success)], ["first"]);
        var invalidTokens = new[]
        {
            new string('a', 100_000),
            new string('a', 42),
            new string('a', 44),
            new string('a', 42) + "+",
            new string('a', 42) + "=",
            new string('a', 42) + "я"
        };

        foreach (var token in invalidTokens)
        {
            Assert.Null((await auth.RefreshAsync(token, "trace", CancellationToken.None)).Tokens);
            await auth.LogoutAsync(token, "trace", CancellationToken.None);
        }

        Assert.Equal(0, harness.Tokens.RotateCalls);
        Assert.Equal(0, harness.Tokens.RevokeCalls);
        Assert.Equal(invalidTokens.Length, harness.Audit.Events.Count(item =>
            item.Type == "logout" && item.UserId is null && item.Login is null && item.TraceId == "trace"));
    }

    [Fact]
    public async Task RefreshAndLogout_AcceptGeneratedTokenFormat()
    {
        var harness = new Harness();
        var auth = harness.Create([new Provider("first", IdentityAuthStatus.Success)], ["first"]);
        var login = await auth.LoginAsync("ivan", "password", "trace", CancellationToken.None);

        var rotated = (await auth.RefreshAsync(login!.RefreshToken, "trace", CancellationToken.None)).Tokens;
        Assert.NotNull(rotated);
        await auth.LogoutAsync(rotated.RefreshToken, "trace", CancellationToken.None);

        Assert.Equal(1, harness.Tokens.RotateCalls);
        Assert.Equal(1, harness.Tokens.RevokeCalls);
    }

    [Fact]
    public async Task Refresh_requires_password_change_without_rotating_the_token()
    {
        var harness = new Harness();
        var auth = harness.Create([new Provider("first", IdentityAuthStatus.Success)], ["first"]);
        var login = await auth.LoginAsync("ivan", "password", "trace", CancellationToken.None);
        harness.Users.User = harness.Users.User! with { MustChangePassword = true };

        var result = await auth.RefreshAsync(login!.RefreshToken, "trace", CancellationToken.None);

        Assert.True(result.MustChangePassword);
        Assert.Null(result.Tokens);
        Assert.Null(harness.Tokens.LastRotated);
    }

    [Fact]
    public async Task Me_UsesTokenProfileAndRejectsInactiveUser()
    {
        var harness = new Harness();
        var auth = harness.Create([new Provider("first", IdentityAuthStatus.Success)], ["first"]);
        await auth.LoginAsync("ivan", "password", "trace", CancellationToken.None);
        var user = harness.Users.User!;

        var current = await auth.GetCurrentUserAsync(user.Id, "Name from token", ["token-group"], CancellationToken.None);

        Assert.NotNull(current);
        Assert.Equal("Name from token", current.Name);
        Assert.Equal(["token-group"], current.Groups);
        Assert.Equal(user.Login, current.Login);
        harness.Users.User = user with { Active = false };
        Assert.Null(await auth.GetCurrentUserAsync(user.Id, "Name from token", [], CancellationToken.None));
        Assert.Null(await auth.GetCurrentUserAsync(Guid.NewGuid(), "Name from token", [], CancellationToken.None));
    }

    [Fact]
    public async Task Audit_DoesNotContainPasswordOrTokenMaterial()
    {
        var harness = new Harness();
        var auth = harness.Create([new Provider("first", IdentityAuthStatus.Success)], ["first"]);
        var pair = await auth.LoginAsync("ivan", "sensitive-password", "trace", CancellationToken.None);
        await auth.LogoutAsync(pair!.RefreshToken, "trace", CancellationToken.None);

        var auditText = string.Join(" ", harness.Audit.Events);
        Assert.DoesNotContain("sensitive-password", auditText);
        Assert.DoesNotContain(pair.RefreshToken, auditText);
        Assert.DoesNotContain(pair.AccessToken, auditText);
        Assert.DoesNotContain(Convert.ToHexString(harness.Tokens.Created!.TokenHash), auditText);
    }

    private sealed class Harness
    {
        public FakeTimeProvider Time { get; } = new();
        public UserStore Users { get; } = new();
        public TokenStore Tokens { get; }
        public Issuer Issuer { get; } = new();
        public Audit Audit { get; } = new();
        public PasswordHasher Passwords { get; } = new();

        public Harness() => Tokens = new TokenStore(Users);

        public AuthOrchestrator Create(IEnumerable<IIdentityProvider> providers, string[] order, TimeSpan? delay = null)
        {
            return new AuthOrchestrator(providers, Users, Tokens, Issuer, Audit,
                new AuthOptions { Providers = order, MinLoginDuration = delay ?? TimeSpan.Zero }, Time, Passwords);
        }
    }

    [Fact]
    public async Task Login_with_unknown_account_uses_dummy_password_verification()
    {
        var harness = new Harness();
        var provider = new Provider("local", IdentityAuthStatus.AccountNotFound);
        var auth = harness.Create([provider], ["local"]);

        Assert.Null(await auth.LoginAsync("missing", "example-password", "trace", CancellationToken.None));

        Assert.Equal(1, harness.Passwords.DummyCalls);
        Assert.DoesNotContain("example-password", string.Join(" ", harness.Audit.Events));
    }

    private sealed class PasswordHasher : IPasswordHasher
    {
        public int DummyCalls { get; private set; }
        public string Hash(string password) => throw new NotSupportedException();
        public bool Verify(string password, string passwordHash) => throw new NotSupportedException();
        public void VerifyUnknownPassword(string password) => DummyCalls++;
    }

    private sealed class Provider(string name, IdentityAuthStatus status) : IIdentityProvider
    {
        public string Name => name;
        public bool SupportsPasswordChange => false;
        public int Calls { get; private set; }
        public string? ExternalId { get; set; } = "external-id";
        public string DisplayName { get; set; } = "Ivan";

        public Task<IdentityAuthResult> AuthenticateAsync(string login, string secret, CancellationToken cancellationToken)
        {
            Calls++;
            return Task.FromResult(status == IdentityAuthStatus.Success
                ? new IdentityAuthResult(status, ExternalId, DisplayName, ["operators"])
                : new IdentityAuthResult(status));
        }
    }

    private sealed class UserStore : IUserStore
    {
        public IdentityUser? User { get; set; }

        public Task<IdentityUser?> UpsertOnLoginAsync(string provider, string externalId, string login,
            string displayName, IReadOnlyList<string> groups, DateTimeOffset now, CancellationToken cancellationToken)
        {
            if (User is { Active: false })
            {
                return Task.FromResult<IdentityUser?>(null);
            }

            User = new IdentityUser(User?.Id ?? Guid.NewGuid(), login, provider, externalId, displayName, groups,
                User?.EmployeeId, true, now);
            return Task.FromResult<IdentityUser?>(User);
        }

        public Task<IdentityUser?> FindByIdAsync(Guid id, CancellationToken cancellationToken) =>
            Task.FromResult(User?.Id == id ? User : null);
    }

    private sealed class TokenStore(UserStore users) : IRefreshTokenStore
    {
        private readonly Dictionary<string, (RefreshTokenRecord Token, bool Used, bool Revoked)> _tokens = [];
        public RefreshTokenRecord? Created { get; private set; }
        public RefreshTokenRecord? LastRotated { get; private set; }
        public int RotateCalls { get; private set; }
        public int RevokeCalls { get; private set; }
        public bool RejectCreation { get; set; }

        public Task<IdentityUser?> CreateAsync(RefreshTokenRecord token, long? expectedCredentialVersion, CancellationToken cancellationToken)
        {
            if (RejectCreation) return Task.FromResult<IdentityUser?>(null);
            Created = token;
            _tokens.Add(Convert.ToHexString(token.TokenHash), (token, false, false));
            return Task.FromResult(users.User);
        }

        public Task<RefreshRotationResult> RotateAsync(byte[] tokenHash, Guid nextId, byte[] nextHash,
            DateTimeOffset now, CancellationToken cancellationToken)
        {
            RotateCalls++;
            var key = Convert.ToHexString(tokenHash);
            if (!_tokens.TryGetValue(key, out var entry))
            {
                return Task.FromResult(new RefreshRotationResult(RefreshRotationStatus.Invalid));
            }

            if (entry.Used || entry.Revoked)
            {
                Revoke(entry.Token.FamilyId);
                return Task.FromResult(new RefreshRotationResult(RefreshRotationStatus.Reuse, users.User));
            }

            if (entry.Token.ExpiresAt <= now || users.User is not { Active: true })
            {
                return Task.FromResult(new RefreshRotationResult(RefreshRotationStatus.Invalid));
            }

            if (users.User.MustChangePassword)
            {
                return Task.FromResult(new RefreshRotationResult(RefreshRotationStatus.PasswordChangeRequired));
            }

            _tokens[key] = (entry.Token, true, false);
            LastRotated = entry.Token with { Id = nextId, TokenHash = nextHash, CreatedAt = now };
            _tokens.Add(Convert.ToHexString(nextHash), (LastRotated, false, false));
            return Task.FromResult(new RefreshRotationResult(RefreshRotationStatus.Success, users.User));
        }

        public Task<RefreshLogoutResult> RevokeFamilyAsync(byte[] tokenHash, DateTimeOffset now,
            CancellationToken cancellationToken)
        {
            RevokeCalls++;
            if (!_tokens.TryGetValue(Convert.ToHexString(tokenHash), out var entry))
            {
                return Task.FromResult(new RefreshLogoutResult());
            }

            Revoke(entry.Token.FamilyId);
            return Task.FromResult(new RefreshLogoutResult(users.User));
        }

        private void Revoke(Guid familyId)
        {
            foreach (var key in _tokens.Keys.ToArray())
            {
                var entry = _tokens[key];
                if (entry.Token.FamilyId == familyId)
                {
                    _tokens[key] = (entry.Token, entry.Used, true);
                }
            }
        }
    }

    private sealed class Issuer : IAccessTokenIssuer
    {
        public IdentityUser? LastUser { get; private set; }

        public IssuedAccessToken Issue(IdentityUser user, DateTimeOffset now)
        {
            LastUser = user;
            return new IssuedAccessToken("signed-access-token", 900);
        }
    }

    private sealed class Audit : IAuditSink
    {
        public List<IdentityAuditEvent> Events { get; } = [];

        public Task WriteAsync(IdentityAuditEvent auditEvent, CancellationToken cancellationToken)
        {
            Events.Add(auditEvent);
            return Task.CompletedTask;
        }
    }
}
