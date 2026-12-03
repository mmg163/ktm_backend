using System.Security.Cryptography;
using System.Text;

namespace Ktm.Identity.Application;

public sealed class AuthOrchestrator
{
    private const int RefreshTokenBytes = 32;
    private const int RefreshTokenLength = (RefreshTokenBytes * 8 + 5) / 6;
    private readonly IReadOnlyList<IIdentityProvider> _providers;
    private readonly IUserStore _users;
    private readonly IRefreshTokenStore _refreshTokens;
    private readonly IAccessTokenIssuer _accessTokens;
    private readonly IAuditSink _audit;
    private readonly AuthOptions _options;
    private readonly TimeProvider _time;
    private readonly IPasswordHasher _passwordHasher;

    public AuthOrchestrator(
        IEnumerable<IIdentityProvider> providers,
        IUserStore users,
        IRefreshTokenStore refreshTokens,
        IAccessTokenIssuer accessTokens,
        IAuditSink audit,
        AuthOptions options,
        TimeProvider timeProvider,
        IPasswordHasher passwordHasher)
    {
        var providersByName = providers.ToDictionary(provider => provider.Name, StringComparer.OrdinalIgnoreCase);
        _providers = options.Providers.Select(name => providersByName[name]).ToArray();
        _users = users;
        _refreshTokens = refreshTokens;
        _accessTokens = accessTokens;
        _audit = audit;
        _options = options;
        _time = timeProvider;
        _passwordHasher = passwordHasher;
    }

    public async Task<TokenPair?> LoginAsync(
        string login,
        string secret,
        string? traceId,
        CancellationToken cancellationToken)
    {
        var started = _time.GetTimestamp();
        TokenPair? pair = null;
        string? providerName = null;
        string reason = "account_not_found";
        IdentityUser? user = null;

        foreach (var provider in _providers)
        {
            providerName = provider.Name;
            var result = await provider.AuthenticateAsync(login, secret, cancellationToken);
            if (result.Status == IdentityAuthStatus.AccountNotFound)
            {
                continue;
            }

            if (result.Status != IdentityAuthStatus.Success)
            {
                reason = result.Status switch
                {
                    IdentityAuthStatus.InvalidCredentials => "invalid_credentials",
                    IdentityAuthStatus.Locked => "locked",
                    IdentityAuthStatus.ProviderUnavailable => "provider_unavailable",
                    _ => throw new InvalidOperationException("Invalid identity provider result.")
                };
                break;
            }

            if (string.IsNullOrWhiteSpace(result.ExternalId) || string.IsNullOrWhiteSpace(result.DisplayName)
                || result.Groups is null || result.Groups.Any(string.IsNullOrWhiteSpace))
            {
                throw new InvalidOperationException("Identity provider returned an invalid profile.");
            }

            var now = _time.GetUtcNow();
            user = await _users.UpsertOnLoginAsync(
                provider.Name, result.ExternalId, login, result.DisplayName, result.Groups, now, cancellationToken);
            if (user is null || !user.Active)
            {
                reason = "inactive_user";
                break;
            }

            var refreshToken = GenerateRefreshToken();
            var refresh = new RefreshTokenRecord(
                Guid.NewGuid(), user.Id, Guid.NewGuid(), Hash(refreshToken), now, now + _options.RefreshTokenLifetime);
            var sessionUser = await _refreshTokens.CreateAsync(refresh, result.CredentialVersion, cancellationToken);
            if (sessionUser is null)
            {
                reason = "inactive_user";
                break;
            }
            user = sessionUser;
            var access = _accessTokens.Issue(sessionUser, now);
            pair = new TokenPair(access.Value, "Bearer", access.ExpiresIn, refreshToken);
            break;
        }

        if (pair is null)
        {
            if (reason is "account_not_found" or "locked")
            {
                _passwordHasher.VerifyUnknownPassword(secret);
            }
            await AuditAsync("login_failure", user, login, providerName, reason, traceId, cancellationToken);
            if (reason == "locked" && providerName != "local")
            {
                await AuditAsync("lockout", user, login, providerName, reason, traceId, cancellationToken);
            }
        }
        else
        {
            await AuditAsync("login_success", user, login, providerName, null, traceId, cancellationToken);
        }

        var remaining = _options.MinLoginDuration - _time.GetElapsedTime(started);
        if (remaining > TimeSpan.Zero)
        {
            await Task.Delay(remaining, _time, cancellationToken);
        }

        return pair;
    }

    public async Task<AuthRefreshResult> RefreshAsync(string refreshToken, string? traceId, CancellationToken cancellationToken)
    {
        if (!IsRefreshTokenFormatValid(refreshToken))
        {
            return new();
        }

        var now = _time.GetUtcNow();
        var nextToken = GenerateRefreshToken();
        var result = await _refreshTokens.RotateAsync(
            Hash(refreshToken), Guid.NewGuid(), Hash(nextToken), now, cancellationToken);

        if (result.Status == RefreshRotationStatus.Reuse)
        {
            await AuditAsync("lockout", result.User, result.User?.Login, result.User?.Provider,
                "refresh_reuse", traceId, cancellationToken);
            return new();
        }

        if (result.Status == RefreshRotationStatus.PasswordChangeRequired)
        {
            return new(MustChangePassword: true);
        }

        if (result.Status != RefreshRotationStatus.Success || result.User is not { Active: true } user)
        {
            return new();
        }

        var access = _accessTokens.Issue(user, now);
        return new(new TokenPair(access.Value, "Bearer", access.ExpiresIn, nextToken));
    }

    public async Task LogoutAsync(string refreshToken, string? traceId, CancellationToken cancellationToken)
    {
        var result = IsRefreshTokenFormatValid(refreshToken)
            ? await _refreshTokens.RevokeFamilyAsync(Hash(refreshToken), _time.GetUtcNow(), cancellationToken)
            : new RefreshLogoutResult();
        await AuditAsync("logout", result.User, result.User?.Login, result.User?.Provider, null, traceId, cancellationToken);
    }

    public async Task<CurrentUser?> GetCurrentUserAsync(
        Guid userId,
        string name,
        IReadOnlyList<string> groups,
        CancellationToken cancellationToken)
    {
        var user = await _users.FindByIdAsync(userId, cancellationToken);
        if (user is not { Active: true })
        {
            return null;
        }

        return new CurrentUser(user.Id, user.Login, user.Provider, name, groups, user.EmployeeId,
            user.LastLoginAt, user.Role, user.MustChangePassword);
    }

    private Task AuditAsync(
        string type,
        IdentityUser? user,
        string? login,
        string? provider,
        string? reason,
        string? traceId,
        CancellationToken cancellationToken)
    {
        return _audit.WriteAsync(new IdentityAuditEvent(type, _time.GetUtcNow(), user?.Id, login, provider, reason, traceId),
            cancellationToken);
    }

    private static string GenerateRefreshToken()
    {
        return Convert.ToBase64String(RandomNumberGenerator.GetBytes(RefreshTokenBytes))
            .TrimEnd('=').Replace('+', '-').Replace('/', '_');
    }

    private static bool IsRefreshTokenFormatValid(string token)
    {
        if (token is null || token.Length != RefreshTokenLength)
        {
            return false;
        }

        foreach (var character in token)
        {
            if (character is not (>= 'A' and <= 'Z') and not (>= 'a' and <= 'z')
                and not (>= '0' and <= '9') and not '-' and not '_')
            {
                return false;
            }
        }

        return true;
    }

    private static byte[] Hash(string token) => SHA256.HashData(Encoding.UTF8.GetBytes(token));

}
