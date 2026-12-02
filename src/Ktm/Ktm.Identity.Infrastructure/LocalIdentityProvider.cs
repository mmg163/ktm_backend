using System.Security.Cryptography;
using System.Text;
using Konscious.Security.Cryptography;
using Ktm.Identity.Application;
using Microsoft.EntityFrameworkCore;
using Microsoft.Extensions.Options;

namespace Ktm.Identity.Infrastructure;

public sealed class LocalIdentityProvider(
    IdentityDbContext dbContext,
    IOptions<AuthOptions> authOptions,
    TimeProvider timeProvider,
    IAuditSink auditSink) : IIdentityProvider
{
    public string Name => "local";
    public bool SupportsPasswordChange => true;

    private readonly LocalAuthOptions _options = authOptions.Value.Local;

    public async Task<IdentityAuthResult> AuthenticateAsync(string login, string secret, CancellationToken cancellationToken)
    {
        var now = IdentityTime.ToDatabase(timeProvider.GetUtcNow());

        var userEntity = await dbContext.Users.AsNoTracking()
            .FirstOrDefaultAsync(u => u.Provider == "local" && u.Login == login, cancellationToken);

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

        // Check if locked
        if (creds.LockedUntil is not null && creds.LockedUntil > now)
        {
            await auditSink.WriteAsync(new IdentityAuditEvent(
                "lockout", timeProvider.GetUtcNow(), userEntity.Id, login, "local", "locked", null), cancellationToken);
            return new IdentityAuthResult(IdentityAuthStatus.Locked);
        }

        // If lockout expired, reset attempts
        if (creds.LockedUntil is not null && creds.LockedUntil <= now)
        {
            creds.LockedUntil = null;
            creds.FailedAttempts = 0;
        }

        // Verify password
        var isValid = VerifyPassword(secret, creds.PasswordHash, creds.Salt, creds.Iterations, creds.MemorySize, creds.Parallelism);

        if (!isValid)
        {
            creds.FailedAttempts++;
            if (creds.FailedAttempts >= _options.MaxFailedAttempts)
            {
                creds.LockedUntil = now.Add(_options.LockoutDuration);
                await auditSink.WriteAsync(new IdentityAuditEvent(
                    "lockout", timeProvider.GetUtcNow(), userEntity.Id, login, "local", "locked", null), cancellationToken);
            }

            await dbContext.SaveChangesAsync(cancellationToken);

            if (transaction is not null) await transaction.CommitAsync(cancellationToken);

            await auditSink.WriteAsync(new IdentityAuditEvent(
                "login_failure", timeProvider.GetUtcNow(), userEntity.Id, login, "local", "invalid_credentials", null), cancellationToken);
            return new IdentityAuthResult(IdentityAuthStatus.InvalidCredentials);
        }

        // Success -> reset failures & lockout
        if (creds.FailedAttempts > 0 || creds.LockedUntil is not null)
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

    public static byte[] GenerateSalt()
    {
        var salt = new byte[16];
        RandomNumberGenerator.Fill(salt);
        return salt;
    }

    public static byte[] HashPassword(string password, byte[] salt, int iterations, int memorySize, int parallelism)
    {
        var passwordBytes = Encoding.UTF8.GetBytes(password);
        using var argon2 = new Argon2id(passwordBytes)
        {
            Salt = salt,
            Iterations = iterations,
            MemorySize = memorySize,
            DegreeOfParallelism = parallelism
        };
        return argon2.GetBytes(32);
    }

    public static bool VerifyPassword(string password, byte[] hash, byte[] salt, int iterations, int memorySize, int parallelism)
    {
        var computedHash = HashPassword(password, salt, iterations, memorySize, parallelism);
        return CryptographicOperations.FixedTimeEquals(computedHash, hash);
    }
}
