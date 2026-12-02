using Ktm.Identity.Application;
using Microsoft.EntityFrameworkCore;
using Microsoft.Extensions.Options;

namespace Ktm.Identity.Infrastructure;

internal sealed class LocalPasswordService(
    IdentityDbContext db,
    IPasswordHasher passwordHasher,
    IOptions<LocalAuthOptions> options,
    TimeProvider timeProvider) : ILocalPasswordService
{
    public async Task<PasswordChangeStatus> ChangeAsync(Guid userId, long credentialVersion, string currentPassword,
        string newPassword, string traceId, CancellationToken cancellationToken)
    {
        await using var transaction = await db.Database.BeginTransactionAsync(cancellationToken);
        await db.Database.ExecuteSqlInterpolatedAsync($"SELECT id FROM ktm.users WHERE id = {userId} FOR UPDATE", cancellationToken);
        var user = await db.Users.SingleOrDefaultAsync(value => value.Id == userId, cancellationToken);
        if (user is not { Active: true } || user.CredentialVersion != credentialVersion)
            return PasswordChangeStatus.InvalidCredentials;
        if (user.Provider != "local") return PasswordChangeStatus.UnsupportedProvider;
        if (!options.Value.IsValidPassword(user.Login, newPassword)) return PasswordChangeStatus.InvalidNewPassword;

        var credentials = await db.LocalCredentials.SingleOrDefaultAsync(value => value.UserId == userId, cancellationToken);
        if (credentials is null || !passwordHasher.Verify(currentPassword, credentials.PasswordHash))
            return PasswordChangeStatus.InvalidCredentials;

        var now = IdentityTime.ToDatabase(timeProvider.GetUtcNow());
        credentials.PasswordHash = passwordHasher.Hash(newPassword);
        credentials.MustChange = false;
        credentials.FailedAttempts = 0;
        credentials.LockedUntil = null;
        credentials.PasswordChangedAt = now;
        user.CredentialVersion++;
        await db.SaveChangesAsync(cancellationToken);
        await db.RefreshTokens.Where(token => token.UserId == userId && token.RevokedAt == null)
            .ExecuteUpdateAsync(update => update.SetProperty(token => token.RevokedAt, now), cancellationToken);
        await AuditWriter.AppendAsync(db,
            AuditWriter.Create(timeProvider, userId, "user.password.change", "user", userId.ToString(), traceId, "succeeded"),
            cancellationToken);
        await transaction.CommitAsync(cancellationToken);
        return PasswordChangeStatus.Success;
    }
}
