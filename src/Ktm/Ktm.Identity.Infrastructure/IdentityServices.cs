using Ktm.Identity.Application;
using Microsoft.Extensions.Logging;
using Microsoft.IdentityModel.JsonWebTokens;
using Microsoft.IdentityModel.Tokens;

namespace Ktm.Identity.Infrastructure;

internal sealed class JwtAccessTokenIssuer(IdentityTokenSettings settings) : IAccessTokenIssuer
{
    public IssuedAccessToken Issue(IdentityUser user, DateTimeOffset now)
    {
        var signingKey = settings.SigningKeys[0];
        var securityKey = new SymmetricSecurityKey(signingKey.Key) { KeyId = signingKey.Kid };
        var descriptor = new SecurityTokenDescriptor
        {
            Issuer = settings.Issuer,
            Audience = settings.Audience,
            IssuedAt = now.UtcDateTime,
            Expires = (now + settings.AccessTokenLifetime).UtcDateTime,
            SigningCredentials = new SigningCredentials(securityKey, SecurityAlgorithms.HmacSha256),
            Claims = new Dictionary<string, object>
            {
                [JwtRegisteredClaimNames.Sub] = user.Id.ToString(),
                [JwtRegisteredClaimNames.Name] = user.DisplayName,
                ["provider"] = user.Provider,
                ["groups"] = user.Groups.ToArray(),
                ["credential_version"] = user.CredentialVersion,
                [JwtRegisteredClaimNames.Jti] = Guid.NewGuid().ToString()
            }
        };
        if (user.Role is not null) descriptor.Claims.Add("role", user.Role);
        var token = new JsonWebTokenHandler { SetDefaultTimesOnTokenCreation = false }.CreateToken(descriptor);
        return new IssuedAccessToken(token, checked((int)settings.AccessTokenLifetime.TotalSeconds));
    }
}

internal sealed class LoggingAuditSink(ILogger<LoggingAuditSink> logger) : IAuditSink
{
    public Task WriteAsync(IdentityAuditEvent auditEvent, CancellationToken cancellationToken)
    {
        logger.LogInformation("Identity audit {EventType} at {OccurredAt}, user {UserId}, login {Login}, provider {Provider}, reason {Reason}, trace {TraceId}",
            auditEvent.Type, auditEvent.OccurredAt, auditEvent.UserId, auditEvent.Login, auditEvent.Provider,
            auditEvent.Reason, auditEvent.TraceId);
        return Task.CompletedTask;
    }
}

internal sealed class FakeIdentityProvider : IIdentityProvider
{
    public string Name => "fake";
    public bool SupportsPasswordChange => false;

    public Task<IdentityAuthResult> AuthenticateAsync(string login, string secret, CancellationToken cancellationToken)
    {
        if (!string.Equals(login, "ivanov", StringComparison.OrdinalIgnoreCase))
        {
            return Task.FromResult(new IdentityAuthResult(IdentityAuthStatus.AccountNotFound));
        }

        if (!string.Equals(secret, "correct-secret", StringComparison.Ordinal))
        {
            return Task.FromResult(new IdentityAuthResult(IdentityAuthStatus.InvalidCredentials));
        }

        return Task.FromResult(new IdentityAuthResult(IdentityAuthStatus.Success, "fake-ivanov", "Иван Иванов", ["operators"]));
    }
}
