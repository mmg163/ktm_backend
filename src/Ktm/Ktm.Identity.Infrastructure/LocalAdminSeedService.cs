using Ktm.Identity.Application;
using Microsoft.EntityFrameworkCore;
using Microsoft.Extensions.Configuration;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Options;
using System.Text.Json;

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

        await using var transaction = await dbContext.Database.BeginTransactionAsync(cancellationToken);
        await dbContext.Database.ExecuteSqlRawAsync("SELECT id FROM ktm.access_serialization WHERE id = 1 FOR UPDATE", cancellationToken);
        var completed = await dbContext.Database.SqlQueryRaw<bool>(
            "SELECT bootstrap_completed AS \"Value\" FROM ktm.access_serialization WHERE id = 1").SingleAsync(cancellationToken);
        if (completed)
        {
            await transaction.CommitAsync(cancellationToken);
            return;
        }

        var existingUser = await LocalUsers.WithLogin(dbContext, adminLogin).SingleOrDefaultAsync(cancellationToken);

        var now = IdentityTime.ToDatabase(timeProvider.GetUtcNow());

        if (existingUser is null)
        {
            var userId = Guid.NewGuid();
            var localOptions = scope.ServiceProvider.GetRequiredService<IOptions<LocalAuthOptions>>().Value;
            if (!localOptions.IsValidPassword(adminLogin, adminPassword))
            {
                throw new InvalidOperationException("The initial administrator password does not meet the local password policy.");
            }
            var hash = scope.ServiceProvider.GetRequiredService<IPasswordHasher>().Hash(adminPassword);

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
                MustChange = false,
                FailedAttempts = 0,
                LockedUntil = null,
                PasswordChangedAt = now
            });

            await dbContext.SaveChangesAsync(cancellationToken);
            existingUser = dbContext.Users.Local.Single(user => user.Id == userId);
            logger.LogInformation("Initial local administrator '{Login}' successfully seeded.", adminLogin);
        }

        if (!existingUser.Active || !await dbContext.LocalCredentials.AnyAsync(c => c.UserId == existingUser.Id, cancellationToken)
            && !dbContext.LocalCredentials.Local.Any(c => c.UserId == existingUser.Id))
        {
            throw new InvalidOperationException("The configured initial administrator must be an active local user with credentials.");
        }

        var assignment = new UserRoleAssignmentEntity
        {
            Id = Guid.NewGuid(), UserId = existingUser.Id,
            RoleId = Guid.Parse("1e8533ba-2f4d-40e0-8b47-000000000001"), ScopeKind = "global", IsPrimary = true
        };
        dbContext.UserRoleAssignments.Add(assignment);
        var audit = new AuditEventEntity
        {
            EventId = Guid.NewGuid(), OccurredAt = now, ActorKind = "operator", ActorId = Environment.UserDomainName + "\\" + Environment.UserName, Action = "bootstrap.initialize",
            TargetType = "user", TargetId = existingUser.Id.ToString(), Outcome = "succeeded", TraceId = "bootstrap",
            After = JsonSerializer.Serialize(new { assignments = new[] { new { roleId = assignment.RoleId, scope = new { kind = "global" } } } }, JsonSerializerOptions.Web)
        };
        await dbContext.SaveChangesAsync(cancellationToken);
        await AuditWriter.AppendAsync(dbContext, audit, cancellationToken);
        await dbContext.Database.ExecuteSqlRawAsync("UPDATE ktm.access_serialization SET bootstrap_completed = true WHERE id = 1", cancellationToken);
        await transaction.CommitAsync(cancellationToken);
    }

    public Task StopAsync(CancellationToken cancellationToken) => Task.CompletedTask;
}
