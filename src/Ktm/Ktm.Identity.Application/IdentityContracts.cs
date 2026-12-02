namespace Ktm.Identity.Application;

public enum IdentityAuthStatus
{
    Success,
    AccountNotFound,
    InvalidCredentials,
    Locked,
    ProviderUnavailable
}

public sealed record IdentityAuthResult(
    IdentityAuthStatus Status,
    string? ExternalId = null,
    string? DisplayName = null,
    IReadOnlyList<string>? Groups = null,
    long? CredentialVersion = null);

public interface IIdentityProvider
{
    string Name { get; }
    bool SupportsPasswordChange { get; }

    Task<IdentityAuthResult> AuthenticateAsync(string login, string secret, CancellationToken cancellationToken);
}

public sealed record IdentityUser(
    Guid Id,
    string Login,
    string Provider,
    string ExternalId,
    string DisplayName,
    IReadOnlyList<string> Groups,
    Guid? EmployeeId,
    bool Active,
    DateTimeOffset? LastLoginAt,
    long CredentialVersion = 0);

public interface IUserStore
{
    Task<IdentityUser?> UpsertOnLoginAsync(
        string provider,
        string externalId,
        string login,
        string displayName,
        IReadOnlyList<string> groups,
        DateTimeOffset now,
        CancellationToken cancellationToken);

    Task<IdentityUser?> FindByIdAsync(Guid id, CancellationToken cancellationToken);
}

public sealed record RefreshTokenRecord(
    Guid Id,
    Guid UserId,
    Guid FamilyId,
    byte[] TokenHash,
    DateTimeOffset CreatedAt,
    DateTimeOffset ExpiresAt);

public enum RefreshRotationStatus
{
    Success,
    Invalid,
    Reuse
}

public sealed record RefreshRotationResult(RefreshRotationStatus Status, IdentityUser? User = null);

public sealed record RefreshLogoutResult(IdentityUser? User = null);

public interface IRefreshTokenStore
{
    Task<bool> CreateAsync(RefreshTokenRecord token, long? expectedCredentialVersion, CancellationToken cancellationToken);

    Task<RefreshRotationResult> RotateAsync(
        byte[] tokenHash,
        Guid nextId,
        byte[] nextHash,
        DateTimeOffset now,
        CancellationToken cancellationToken);

    Task<RefreshLogoutResult> RevokeFamilyAsync(
        byte[] tokenHash,
        DateTimeOffset now,
        CancellationToken cancellationToken);
}

public sealed record IssuedAccessToken(string Value, int ExpiresIn);

public interface IAccessTokenIssuer
{
    IssuedAccessToken Issue(IdentityUser user, DateTimeOffset now);
}

public sealed record IdentityAuditEvent(
    string Type,
    DateTimeOffset OccurredAt,
    Guid? UserId,
    string? Login,
    string? Provider,
    string? Reason,
    string? TraceId);

public interface IAuditSink
{
    Task WriteAsync(IdentityAuditEvent auditEvent, CancellationToken cancellationToken);
}

public sealed class AuthOptions
{
    public IReadOnlyList<string> Providers { get; init; } = Array.Empty<string>();
    public TimeSpan AccessTokenLifetime { get; init; } = TimeSpan.FromMinutes(15);
    public TimeSpan RefreshTokenLifetime { get; init; } = TimeSpan.FromDays(14);
    public TimeSpan MinLoginDuration { get; init; } = TimeSpan.FromMilliseconds(250);
    public LocalAuthOptions Local { get; init; } = new();
}

public sealed class LocalAuthOptions
{
    public int MinPasswordLength { get; init; } = 8;
    public int MaxFailedAttempts { get; init; } = 5;
    public TimeSpan LockoutDuration { get; init; } = TimeSpan.FromMinutes(15);
    public int Iterations { get; init; } = 2;
    public int MemorySize { get; init; } = 65536; // 64 MB
    public int Parallelism { get; init; } = 4;
}

public sealed record TokenPair(string AccessToken, string TokenType, int ExpiresIn, string RefreshToken);

public sealed record CurrentUser(
    Guid Id,
    string Login,
    string Provider,
    string Name,
    IReadOnlyList<string> Groups,
    Guid? EmployeeId,
    DateTimeOffset? LastLoginAt);
