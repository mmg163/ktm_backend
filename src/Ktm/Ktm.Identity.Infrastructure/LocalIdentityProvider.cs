using Ktm.Identity.Application;
using Microsoft.EntityFrameworkCore;
using Microsoft.Extensions.Options;

namespace Ktm.Identity.Infrastructure;

public sealed class LocalIdentityProvider(
    IdentityDbContext dbContext,
    IOptions<LocalAuthOptions> options,
    IPasswordHasher passwordHasher,
    TimeProvider timeProvider,
    IAuditSink auditSink) : IIdentityProvider
{
    public string Name => "local";
    public bool SupportsPasswordChange => true;

    public async Task<IdentityAuthResult> AuthenticateAsync(string login, string secret, CancellationToken cancellationToken)
    {
        var userEntity = await LocalUsers.WithLogin(dbContext, login).AsNoTracking()
            .SingleOrDefaultAsync(cancellationToken);

        if (userEntity is null)
        {
            await auditSink.WriteAsync(new IdentityAuditEvent(
                "login_failure", timeProvider.GetUtcNow(), null, login, "local", "account_not_found", null), cancellationToken);
            return new IdentityAuthResult(IdentityAuthStatus.AccountNotFound);
        }

        await using var transaction = dbContext.Database.IsRelational()
            ? await dbContext.Database.BeginTransactionAsync(cancellationToken)
            : null;
        if (transaction is not null)
        {
            await dbContext.Database.ExecuteSqlInterpolatedAsync(
                $"SELECT id FROM ktm.users WHERE id = {userEntity.Id} FOR UPDATE", cancellationToken);
            userEntity = await dbContext.Users.AsNoTracking()
                .SingleAsync(user => user.Id == userEntity.Id, cancellationToken);
        }

        var creds = await dbContext.Set<LocalCredentialEntity>()
            .FirstOrDefaultAsync(c => c.UserId == userEntity.Id, cancellationToken);

        if (creds is null)
        {
            await auditSink.WriteAsync(new IdentityAuditEvent(
                "login_failure", timeProvider.GetUtcNow(), userEntity.Id, login, "local", "account_not_found", null), cancellationToken);
            return new IdentityAuthResult(IdentityAuthStatus.AccountNotFound);
        }

        var now = IdentityTime.ToDatabase(timeProvider.GetUtcNow());
        if (creds.LockedUntil > now)
        {
            return new IdentityAuthResult(IdentityAuthStatus.Locked);
        }

        var lockoutExpired = creds.LockedUntil is not null;
        if (lockoutExpired)
        {
            creds.LockedUntil = null;
            creds.FailedAttempts = 0;
        }

        if (!passwordHasher.Verify(secret, creds.PasswordHash))
        {
            var local = options.Value;
            if (creds.FailedAttempts < int.MaxValue) creds.FailedAttempts++;
            var startsLockout = creds.FailedAttempts >= local.MaxFailedAttempts;
            if (startsLockout)
            {
                creds.LockedUntil = now.AddMinutes(local.LockoutMinutes);
            }

            await dbContext.SaveChangesAsync(cancellationToken);

            if (transaction is not null) await transaction.CommitAsync(cancellationToken);

            if (startsLockout)
            {
                await auditSink.WriteAsync(new IdentityAuditEvent(
                    "lockout", timeProvider.GetUtcNow(), userEntity.Id, login, "local", "locked", null), cancellationToken);
            }
            await auditSink.WriteAsync(new IdentityAuditEvent(
                "login_failure", timeProvider.GetUtcNow(), userEntity.Id, login, "local", "invalid_credentials", null), cancellationToken);
            return new IdentityAuthResult(IdentityAuthStatus.InvalidCredentials);
        }

        if (creds.FailedAttempts > 0 || lockoutExpired)
        {
            creds.FailedAttempts = 0;
            creds.LockedUntil = null;
            await dbContext.SaveChangesAsync(cancellationToken);
        }

        if (transaction is not null) await transaction.CommitAsync(cancellationToken);

        return new IdentityAuthResult(
            IdentityAuthStatus.Success,
            userEntity.ExternalId,
            userEntity.DisplayName,
            userEntity.Groups,
            userEntity.CredentialVersion);
    }

}
