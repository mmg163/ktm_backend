using System.Data;
using Ktm.Identity.Application;
using Microsoft.EntityFrameworkCore;
using Npgsql;
using NpgsqlTypes;

namespace Ktm.Identity.Infrastructure;

internal sealed class UserStore(IdentityDbContext db) : IUserStore
{
    public async Task<IdentityUser?> UpsertOnLoginAsync(string provider, string externalId, string login,
        string displayName, IReadOnlyList<string> groups, DateTimeOffset now, CancellationToken cancellationToken)
    {
        var id = Guid.NewGuid();
        var groupArray = groups.ToArray();
        var timestamp = IdentityTime.ToDatabase(now);
        var lastLoginParameter = new NpgsqlParameter("last_login_at", NpgsqlDbType.Timestamp) { Value = timestamp };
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
        return user is null ? null : Map(user);
    }

    internal static IdentityUser Map(UserEntity user) => new(user.Id, user.Login, user.Provider,
        user.ExternalId, user.DisplayName, user.Groups, user.EmployeeId, user.Active,
        user.LastLoginAt is { } lastLogin ? IdentityTime.FromDatabase(lastLogin) : null);
}

internal static class IdentityTime
{
    public static DateTime ToDatabase(DateTimeOffset value) => DateTime.SpecifyKind(value.UtcDateTime, DateTimeKind.Unspecified);
    public static DateTimeOffset FromDatabase(DateTime value) => new(DateTime.SpecifyKind(value, DateTimeKind.Utc));
}

internal sealed class RefreshTokenStore(IdentityDbContext db) : IRefreshTokenStore
{
    public async Task CreateAsync(RefreshTokenRecord token, CancellationToken cancellationToken)
    {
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
    }

    public async Task<RefreshRotationResult> RotateAsync(byte[] tokenHash, Guid nextId, byte[] nextHash,
        DateTimeOffset now, CancellationToken cancellationToken)
    {
        await using var transaction = await db.Database.BeginTransactionAsync(IsolationLevel.ReadCommitted, cancellationToken);
        var token = await FindAndLockAsync(tokenHash, cancellationToken);
        if (token is null)
        {
            return new RefreshRotationResult(RefreshRotationStatus.Invalid);
        }

        var user = await db.Users.AsNoTracking().SingleAsync(value => value.Id == token.UserId, cancellationToken);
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
        return new RefreshRotationResult(RefreshRotationStatus.Success, UserStore.Map(user));
    }

    public async Task<RefreshLogoutResult> RevokeFamilyAsync(byte[] tokenHash, DateTimeOffset now,
        CancellationToken cancellationToken)
    {
        await using var transaction = await db.Database.BeginTransactionAsync(IsolationLevel.ReadCommitted, cancellationToken);
        var token = await FindAndLockAsync(tokenHash, cancellationToken);
        if (token is null)
        {
            return new RefreshLogoutResult();
        }

        var user = await db.Users.AsNoTracking().SingleAsync(value => value.Id == token.UserId, cancellationToken);
        await RevokeAsync(token.FamilyId, IdentityTime.ToDatabase(now), cancellationToken);
        await transaction.CommitAsync(cancellationToken);
        return new RefreshLogoutResult(UserStore.Map(user));
    }

    private async Task<RefreshTokenEntity?> FindAndLockAsync(byte[] hash, CancellationToken cancellationToken)
    {
        var familyId = await db.RefreshTokens.AsNoTracking().Where(token => token.TokenHash == hash)
            .Select(token => (Guid?)token.FamilyId).SingleOrDefaultAsync(cancellationToken);
        if (familyId is null)
        {
            return null;
        }

        var familyKey = familyId.Value.ToString("D");
        await db.Database.ExecuteSqlInterpolatedAsync($"SELECT pg_advisory_xact_lock(hashtextextended({familyKey}, 0))", cancellationToken);
        return await db.RefreshTokens.AsNoTracking().SingleOrDefaultAsync(token => token.TokenHash == hash, cancellationToken);
    }

    private Task<int> RevokeAsync(Guid familyId, DateTime timestamp, CancellationToken cancellationToken) =>
        db.RefreshTokens.Where(token => token.FamilyId == familyId && token.RevokedAt == null)
            .ExecuteUpdateAsync(update => update.SetProperty(token => token.RevokedAt, timestamp), cancellationToken);
}
