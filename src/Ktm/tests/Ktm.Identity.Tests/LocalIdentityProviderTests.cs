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
        services.AddSingleton<IOptions<AuthOptions>>(Options.Create(new AuthOptions
        {
            Local = new LocalAuthOptions
            {
                MaxFailedAttempts = 2,
                LockoutDuration = TimeSpan.FromMinutes(10),
                Iterations = 1,
                MemorySize = 1024,
                Parallelism = 1
            }
        }));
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

        var salt = LocalIdentityProvider.GenerateSalt();
        var hash = LocalIdentityProvider.HashPassword("Secure123!", salt, 1, 1024, 1);
        db.LocalCredentials.Add(new LocalCredentialEntity
        {
            UserId = userId,
            PasswordHash = hash,
            Salt = salt,
            Iterations = 1,
            MemorySize = 1024,
            Parallelism = 1,
            FailedAttempts = 1,
            PasswordChangedAt = DateTime.UtcNow
        });
        await db.SaveChangesAsync();

        var result = await provider.AuthenticateAsync("admin", "Secure123!", CancellationToken.None);

        Assert.Equal(IdentityAuthStatus.Success, result.Status);
        Assert.Equal("Admin", result.DisplayName);
        Assert.Equal(["admins"], result.Groups);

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

        var salt = LocalIdentityProvider.GenerateSalt();
        var hash = LocalIdentityProvider.HashPassword("Secure123!", salt, 1, 1024, 1);
        db.LocalCredentials.Add(new LocalCredentialEntity
        {
            UserId = userId,
            PasswordHash = hash,
            Salt = salt,
            Iterations = 1,
            MemorySize = 1024,
            Parallelism = 1,
            FailedAttempts = 0,
            PasswordChangedAt = DateTime.UtcNow
        });
        await db.SaveChangesAsync();

        // Attempt 1 (Max is 2)
        var res1 = await provider.AuthenticateAsync("admin", "WrongPass", CancellationToken.None);
        Assert.Equal(IdentityAuthStatus.InvalidCredentials, res1.Status);

        var creds = await db.LocalCredentials.FirstAsync();
        Assert.Equal(1, creds.FailedAttempts);
        Assert.Null(creds.LockedUntil);

        // Attempt 2 -> Triggers lockout
        var res2 = await provider.AuthenticateAsync("admin", "WrongPass", CancellationToken.None);
        Assert.Equal(IdentityAuthStatus.InvalidCredentials, res2.Status);

        creds = await db.LocalCredentials.FirstAsync();
        Assert.Equal(2, creds.FailedAttempts);
        Assert.NotNull(creds.LockedUntil);

        // Attempt 3 while locked -> Locked status
        var res3 = await provider.AuthenticateAsync("admin", "Secure123!", CancellationToken.None);
        Assert.Equal(IdentityAuthStatus.Locked, res3.Status);
        Assert.Contains(audit.Events, e => e.Type == "lockout");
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
