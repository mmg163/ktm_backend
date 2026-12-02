using Ktm.Identity.Application;
using Ktm.Identity.Infrastructure;
using Microsoft.EntityFrameworkCore;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Options;
using Microsoft.Extensions.Time.Testing;
using Xunit;

namespace Ktm.Identity.Tests;

public sealed class LocalIdentityProviderTests
{
    private static ServiceProvider BuildInMemoryDb(out IdentityDbContext context, out FakeAuditSink auditSink, out FakeTimeProvider timeProvider)
    {
        var services = new ServiceCollection();
        services.AddDbContext<IdentityDbContext>(options => options.UseInMemoryDatabase(Guid.NewGuid().ToString()));
        services.AddLogging();
        timeProvider = new FakeTimeProvider(DateTimeOffset.UtcNow);
        services.AddSingleton<TimeProvider>(timeProvider);
        auditSink = new FakeAuditSink();
        services.AddSingleton<IAuditSink>(auditSink);
        services.AddSingleton(Options.Create(new LocalAuthOptions
        {
            Argon2 = new Argon2Options { Iterations = 1, MemoryKiB = 1024 }
        }));
        services.AddSingleton<IPasswordHasher, Argon2PasswordHasher>();
        services.AddScoped<LocalIdentityProvider>();

        var sp = services.BuildServiceProvider();
        context = sp.GetRequiredService<IdentityDbContext>();
        return sp;
    }

    [Fact]
    public async Task Authenticate_UnknownLogin_ReturnsAccountNotFoundAndAudits()
    {
        using var sp = BuildInMemoryDb(out var db, out var audit, out var time);
        var provider = sp.GetRequiredService<LocalIdentityProvider>();

        var result = await provider.AuthenticateAsync("unknown", "secret", CancellationToken.None);

        Assert.Equal(IdentityAuthStatus.AccountNotFound, result.Status);
        var auditEvent = Assert.Single(audit.Events);
        Assert.Equal("login_failure", auditEvent.Type);
        Assert.Equal("account_not_found", auditEvent.Reason);
    }

    [Fact]
    public async Task Authenticate_ValidPassword_ReturnsSuccessAndResetsLockout()
    {
        using var sp = BuildInMemoryDb(out var db, out var audit, out var time);
        var provider = sp.GetRequiredService<LocalIdentityProvider>();

        var userId = Guid.NewGuid();
        db.Users.Add(new UserEntity
        {
            Id = userId,
            Login = "admin",
            Provider = "local",
            ExternalId = userId.ToString(),
            DisplayName = "Admin",
            Groups = ["admins"],
            Active = true
        });

        var hash = sp.GetRequiredService<IPasswordHasher>().Hash("Secure123!");
        db.LocalCredentials.Add(new LocalCredentialEntity
        {
            UserId = userId,
            PasswordHash = hash,
            FailedAttempts = 1,
            PasswordChangedAt = DateTime.UtcNow
        });
        await db.SaveChangesAsync();

        var result = await provider.AuthenticateAsync("AdMiN", "Secure123!", CancellationToken.None);

        Assert.Equal(IdentityAuthStatus.Success, result.Status);
        Assert.Equal("Admin", result.DisplayName);
        Assert.Equal(["admins"], result.Groups);
        Assert.Equal("admin", (await db.Users.AsNoTracking().SingleAsync()).Login);

        var creds = await db.LocalCredentials.FirstAsync();
        Assert.Equal(0, creds.FailedAttempts);
        Assert.Null(creds.LockedUntil);
    }

    [Fact]
    public async Task Authenticate_InvalidPassword_IncrementsFailedAttemptsAndLocksOutAfterMax()
    {
        using var sp = BuildInMemoryDb(out var db, out var audit, out var time);
        var provider = sp.GetRequiredService<LocalIdentityProvider>();

        var userId = Guid.NewGuid();
        db.Users.Add(new UserEntity
        {
            Id = userId,
            Login = "admin",
            Provider = "local",
            ExternalId = userId.ToString(),
            DisplayName = "Admin",
            Groups = ["admins"],
            Active = true
        });

        var hash = sp.GetRequiredService<IPasswordHasher>().Hash("Secure123!");
        db.LocalCredentials.Add(new LocalCredentialEntity
        {
            UserId = userId,
            PasswordHash = hash,
            FailedAttempts = 0,
            PasswordChangedAt = DateTime.UtcNow
        });
        await db.SaveChangesAsync();

        for (var attempt = 1; attempt <= 5; attempt++)
        {
            var failure = await provider.AuthenticateAsync("admin", "WrongPass", CancellationToken.None);
            Assert.Equal(IdentityAuthStatus.InvalidCredentials, failure.Status);
            var stored = await db.LocalCredentials.AsNoTracking().SingleAsync();
            Assert.Equal(attempt, stored.FailedAttempts);
            if (attempt < 5) Assert.Null(stored.LockedUntil);
        }

        time.Advance(TimeSpan.FromMinutes(15) - TimeSpan.FromTicks(1));
        var blocked = await provider.AuthenticateAsync("admin", "Secure123!", CancellationToken.None);
        Assert.Equal(IdentityAuthStatus.Locked, blocked.Status);
        Assert.Single(audit.Events, e => e.Type == "lockout");
        Assert.DoesNotContain("WrongPass", string.Join(" ", audit.Events));

        time.Advance(TimeSpan.FromTicks(1));
        var unlocked = await provider.AuthenticateAsync("admin", "Secure123!", CancellationToken.None);
        Assert.Equal(IdentityAuthStatus.Success, unlocked.Status);
        var after = await db.LocalCredentials.AsNoTracking().SingleAsync();
        Assert.Equal(0, after.FailedAttempts);
        Assert.Null(after.LockedUntil);
    }

    private sealed class FakeAuditSink : IAuditSink
    {
        public List<IdentityAuditEvent> Events { get; } = [];
        public Task WriteAsync(IdentityAuditEvent auditEvent, CancellationToken cancellationToken)
        {
            Events.Add(auditEvent);
            return Task.CompletedTask;
        }
    }
}
