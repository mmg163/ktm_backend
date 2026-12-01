using Ktm.Identity.Application;
using Microsoft.EntityFrameworkCore;
using Microsoft.Extensions.Configuration;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Options;

namespace Ktm.Identity.Infrastructure;

public sealed class LocalAdminSeedService(
    IServiceScopeFactory scopeFactory,
    IConfiguration configuration,
    ILogger<LocalAdminSeedService> logger,
    TimeProvider timeProvider,
    IOptions<IdentityConfiguration> identityOptions) : IHostedService
{
    public async Task StartAsync(CancellationToken cancellationToken)
    {
        if (!identityOptions.Value.Providers.Contains("local", StringComparer.OrdinalIgnoreCase))
        {
            return;
        }

        var adminPassword = configuration["Identity:Local:AdminPassword"]
                            ?? Environment.GetEnvironmentVariable("KTM_IDENTITY_LOCAL_ADMIN_PASSWORD");

        if (string.IsNullOrEmpty(adminPassword))
        {
            return;
        }

        var adminLogin = configuration["Identity:Local:AdminLogin"] ?? "admin";

        await using var scope = scopeFactory.CreateAsyncScope();
        var dbContext = scope.ServiceProvider.GetRequiredService<IdentityDbContext>();

        var existingUser = await dbContext.Users
            .FirstOrDefaultAsync(u => u.Provider == "local" && u.Login == adminLogin, cancellationToken);

        var now = IdentityTime.ToDatabase(timeProvider.GetUtcNow());

        if (existingUser is null)
        {
            var userId = Guid.NewGuid();
            var salt = LocalIdentityProvider.GenerateSalt();
            var hash = LocalIdentityProvider.HashPassword(adminPassword, salt, 2, 65536, 4);

            dbContext.Users.Add(new UserEntity
            {
                Id = userId,
                Login = adminLogin,
                Provider = "local",
                ExternalId = userId.ToString(),
                DisplayName = "Administrator",
                Groups = ["admins"],
                Active = true
            });

            dbContext.Set<LocalCredentialEntity>().Add(new LocalCredentialEntity
            {
                UserId = userId,
                PasswordHash = hash,
                Salt = salt,
                Iterations = 2,
                MemorySize = 65536,
                Parallelism = 4,
                MustChange = false,
                FailedAttempts = 0,
                LockedUntil = null,
                PasswordChangedAt = now
            });

            await dbContext.SaveChangesAsync(cancellationToken);
            logger.LogInformation("Initial local administrator '{Login}' successfully seeded.", adminLogin);
        }
    }

    public Task StopAsync(CancellationToken cancellationToken) => Task.CompletedTask;
}
