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
    public Task StartAsync(CancellationToken cancellationToken) => RunAsync(explicitCommand: false, cancellationToken);

    public Task SeedIdentityAsync(CancellationToken cancellationToken) => RunAsync(explicitCommand: true, cancellationToken);

    private async Task RunAsync(bool explicitCommand, CancellationToken cancellationToken)
    {
        var identity = identityOptions.Value;
        if (!identity.Providers.Contains("local", StringComparer.OrdinalIgnoreCase))
        {
            if (explicitCommand) throw new InvalidOperationException("The seed-identity command requires Identity:Providers=local.");
            return;
        }

        var adminPassword = explicitCommand || identity.Seed.Enabled
            ? await IdentitySeedSecrets.ReadAsync("AdminPassword", identity.Seed.AdminPassword_FILE, cancellationToken)
            : null;
        adminPassword ??= configuration["Identity:Local:AdminPassword"]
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
            if (string.IsNullOrWhiteSpace(adminLogin) || adminLogin.Length > 200 ||
                !localOptions.IsValidPassword(adminLogin, adminPassword))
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
        }

        if (!existingUser.Active || !await dbContext.LocalCredentials.AnyAsync(c => c.UserId == existingUser.Id, cancellationToken)
            && !dbContext.LocalCredentials.Local.Any(c => c.UserId == existingUser.Id))
        {
            throw new InvalidOperationException("The configured initial administrator must be an active local user with credentials.");
        }

        if (!await dbContext.AccessRoles.AnyAsync(value => value.Id == IdentityRoles.AdminId && value.Active, cancellationToken))
            throw new InvalidOperationException("The canonical administrator role required for seed is unavailable.");
        var existingAssignments = await dbContext.UserRoleAssignments.Where(value => value.UserId == existingUser.Id)
            .ToArrayAsync(cancellationToken);
        if (existingAssignments.Any(value => value.IsPrimary && value.RoleId != IdentityRoles.AdminId))
            throw new InvalidOperationException("The configured initial administrator already has another primary assignment.");
        var assignment = existingAssignments.SingleOrDefault(value =>
            value.RoleId == IdentityRoles.AdminId && value.ScopeKind == "global");
        if (assignment is null)
        {
            assignment = new UserRoleAssignmentEntity
            {
                Id = Guid.NewGuid(), UserId = existingUser.Id,
                RoleId = IdentityRoles.AdminId, ScopeKind = "global", IsPrimary = true
            };
            dbContext.UserRoleAssignments.Add(assignment);
        }
        else assignment.IsPrimary = true;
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
        logger.LogInformation("The initial local administrator is configured.");
    }

    public Task StopAsync(CancellationToken cancellationToken) => Task.CompletedTask;
}
