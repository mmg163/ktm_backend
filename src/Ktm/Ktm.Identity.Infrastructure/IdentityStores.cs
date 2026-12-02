using System.Data;
using Ktm.Identity.Application;
using Microsoft.EntityFrameworkCore;
using Npgsql;
using NpgsqlTypes;

namespace Ktm.Identity.Infrastructure;

internal sealed class UserStore(IdentityDbContext db, IIdentitySessionReader sessions) : IUserStore
{
    public async Task<IdentityUser?> UpsertOnLoginAsync(string provider, string externalId, string login,
        string displayName, IReadOnlyList<string> groups, DateTimeOffset now, CancellationToken cancellationToken)
    {
        var id = Guid.NewGuid();
        var groupArray = groups.ToArray();
        var timestamp = IdentityTime.ToDatabase(now);
        var lastLoginParameter = new NpgsqlParameter("last_login_at", NpgsqlDbType.Timestamp) { Value = timestamp };
        if (provider == "local")
        {
            await db.Database.ExecuteSqlInterpolatedAsync($"""
                UPDATE ktm.users SET last_login_at = {lastLoginParameter}
                WHERE provider = 'local' AND external_id = {externalId} AND active
                """, cancellationToken);

            var localUser = await db.Users.AsNoTracking()
                .SingleOrDefaultAsync(value => value.Provider == "local" && value.ExternalId == externalId,
                    cancellationToken);
            return localUser is { Active: true } ? Map(localUser) : null;
        }

        await db.Database.ExecuteSqlInterpolatedAsync($"""
            INSERT INTO ktm.users (id, provider, external_id, login, display_name, groups, active, last_login_at)
            VALUES ({id}, {provider}, {externalId}, {login}, {displayName}, {groupArray}, true, {lastLoginParameter})
            ON CONFLICT (provider, external_id) DO UPDATE
            SET login = EXCLUDED.login, display_name = EXCLUDED.display_name,
                groups = EXCLUDED.groups, last_login_at = EXCLUDED.last_login_at
            WHERE ktm.users.active
            """, cancellationToken);

        var user = await db.Users.AsNoTracking()
            .SingleAsync(value => value.Provider == provider && value.ExternalId == externalId, cancellationToken);
        return user.Active ? Map(user) : null;
    }

    public async Task<IdentityUser?> FindByIdAsync(Guid id, CancellationToken cancellationToken)
    {
        var user = await db.Users.AsNoTracking().SingleOrDefaultAsync(value => value.Id == id, cancellationToken);
        var session = user is null ? null : await sessions.FindAsync(id, cancellationToken);
        return user is null || session is null ? null : Map(user, session);
    }

    internal static IdentityUser Map(UserEntity user, IdentitySessionState? session = null) =>
        new(user.Id, user.Login, user.Provider, user.ExternalId, user.DisplayName, user.Groups, user.EmployeeId,
            session?.Active ?? user.Active, user.LastLoginAt is { } lastLogin ? IdentityTime.FromDatabase(lastLogin) : null,
            session?.CredentialVersion ?? user.CredentialVersion, session?.Role, session?.MustChangePassword ?? false);
}

internal static class IdentityTime
{
    public static DateTime ToDatabase(DateTimeOffset value) => DateTime.SpecifyKind(value.UtcDateTime, DateTimeKind.Unspecified);
    public static DateTimeOffset FromDatabase(DateTime value) => new(DateTime.SpecifyKind(value, DateTimeKind.Utc));
}

internal sealed class RefreshTokenStore(IdentityDbContext db, IIdentitySessionReader sessions) : IRefreshTokenStore
{
    public async Task<IdentityUser?> CreateAsync(RefreshTokenRecord token, long? expectedCredentialVersion, CancellationToken cancellationToken)
    {
        await using var transaction = await db.Database.BeginTransactionAsync(IsolationLevel.ReadCommitted, cancellationToken);
        var user = await LockUserAsync(token.UserId, cancellationToken);
        if (user is not { Active: true } ||
            (expectedCredentialVersion is not null && user.CredentialVersion != expectedCredentialVersion))
        {
            return null;
        }
        var session = await sessions.FindAsync(user.Id, cancellationToken);
        if (session is not { Active: true }) return null;
        db.RefreshTokens.Add(new RefreshTokenEntity
        {
            Id = token.Id,
            UserId = token.UserId,
            FamilyId = token.FamilyId,
            TokenHash = token.TokenHash,
            CreatedAt = IdentityTime.ToDatabase(token.CreatedAt),
            ExpiresAt = IdentityTime.ToDatabase(token.ExpiresAt)
        });
        await db.SaveChangesAsync(cancellationToken);
        await transaction.CommitAsync(cancellationToken);
        return UserStore.Map(user, session);
    }

    public async Task<RefreshRotationResult> RotateAsync(byte[] tokenHash, Guid nextId, byte[] nextHash,
        DateTimeOffset now, CancellationToken cancellationToken)
    {
        await using var transaction = await db.Database.BeginTransactionAsync(IsolationLevel.ReadCommitted, cancellationToken);
        var (token, user) = await FindAndLockAsync(tokenHash, cancellationToken);
        if (token is null)
        {
            return new RefreshRotationResult(RefreshRotationStatus.Invalid);
        }

        if (user is null) return new RefreshRotationResult(RefreshRotationStatus.Invalid);
        var timestamp = IdentityTime.ToDatabase(now);
        if (token.ReplacedById is not null || token.RevokedAt is not null)
        {
            await RevokeAsync(token.FamilyId, timestamp, cancellationToken);
            await transaction.CommitAsync(cancellationToken);
            return new RefreshRotationResult(RefreshRotationStatus.Reuse, UserStore.Map(user));
        }

        if (token.ExpiresAt <= timestamp || !user.Active)
        {
            return new RefreshRotationResult(RefreshRotationStatus.Invalid);
        }
        var session = await sessions.FindAsync(user.Id, cancellationToken);
        if (session is not { Active: true }) return new(RefreshRotationStatus.Invalid);
        if (session.MustChangePassword) return new(RefreshRotationStatus.PasswordChangeRequired);

        db.RefreshTokens.Add(new RefreshTokenEntity
        {
            Id = nextId,
            UserId = token.UserId,
            FamilyId = token.FamilyId,
            TokenHash = nextHash,
            CreatedAt = timestamp,
            ExpiresAt = token.ExpiresAt
        });
        await db.SaveChangesAsync(cancellationToken);
        await db.RefreshTokens.Where(value => value.Id == token.Id)
            .ExecuteUpdateAsync(update => update.SetProperty(value => value.ReplacedById, nextId), cancellationToken);
        await transaction.CommitAsync(cancellationToken);
        return new RefreshRotationResult(RefreshRotationStatus.Success, UserStore.Map(user, session));
    }

    public async Task<RefreshLogoutResult> RevokeFamilyAsync(byte[] tokenHash, DateTimeOffset now,
        CancellationToken cancellationToken)
    {
        await using var transaction = await db.Database.BeginTransactionAsync(IsolationLevel.ReadCommitted, cancellationToken);
        var (token, user) = await FindAndLockAsync(tokenHash, cancellationToken);
        if (token is null)
        {
            return new RefreshLogoutResult();
        }

        await RevokeAsync(token.FamilyId, IdentityTime.ToDatabase(now), cancellationToken);
        await transaction.CommitAsync(cancellationToken);
        return new RefreshLogoutResult(user is null ? null : UserStore.Map(user));
    }

    private async Task<(RefreshTokenEntity? Token, UserEntity? User)> FindAndLockAsync(byte[] hash, CancellationToken cancellationToken)
    {
        var location = await db.RefreshTokens.AsNoTracking().Where(token => token.TokenHash == hash)
            .Select(token => new { token.UserId, token.FamilyId }).SingleOrDefaultAsync(cancellationToken);
        if (location is null)
        {
            return (null, null);
        }

        var user = await LockUserAsync(location.UserId, cancellationToken);
        var familyKey = location.FamilyId.ToString("D");
        await db.Database.ExecuteSqlInterpolatedAsync($"SELECT pg_advisory_xact_lock(hashtextextended({familyKey}, 0))", cancellationToken);
        var token = await db.RefreshTokens.AsNoTracking().SingleOrDefaultAsync(value => value.TokenHash == hash, cancellationToken);
        return (token, user);
    }

    private async Task<UserEntity?> LockUserAsync(Guid userId, CancellationToken cancellationToken)
    {
        await db.Database.ExecuteSqlInterpolatedAsync($"SELECT id FROM ktm.users WHERE id = {userId} FOR UPDATE", cancellationToken);
        return await db.Users.AsNoTracking().SingleOrDefaultAsync(user => user.Id == userId, cancellationToken);
    }

    private Task<int> RevokeAsync(Guid familyId, DateTime timestamp, CancellationToken cancellationToken) =>
        db.RefreshTokens.Where(token => token.FamilyId == familyId && token.RevokedAt == null)
            .ExecuteUpdateAsync(update => update.SetProperty(token => token.RevokedAt, timestamp), cancellationToken);
}
