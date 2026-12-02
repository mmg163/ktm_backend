using System.Text.Json;
using Ktm.Identity.Application;
using Microsoft.EntityFrameworkCore;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Options;

namespace Ktm.Identity.Infrastructure;

public sealed class LocalDemoSeedService(
    IServiceScopeFactory scopeFactory,
    ILogger<LocalDemoSeedService> logger,
    TimeProvider timeProvider,
    IOptions<IdentityConfiguration> identityOptions) : IHostedService
{
    private static readonly (string Login, string DisplayName, Guid RoleId)[] DemoUsers =
    [
        ("demo.employee", "Demo Employee", IdentityRoles.EmployeeId),
        ("demo.hr", "Demo HR", IdentityRoles.HrId),
        ("demo.manager", "Demo Manager", IdentityRoles.ManagerId),
        ("demo.executive", "Demo Executive", IdentityRoles.ExecutiveId),
        ("demo.admin", "Demo Administrator", IdentityRoles.AdminId)
    ];

    public Task StartAsync(CancellationToken cancellationToken) => RunAsync(explicitCommand: false, cancellationToken);

    public Task SeedIdentityAsync(CancellationToken cancellationToken) => RunAsync(explicitCommand: true, cancellationToken);

    public Task StopAsync(CancellationToken cancellationToken) => Task.CompletedTask;

    private async Task RunAsync(bool explicitCommand, CancellationToken cancellationToken)
    {
        var identity = identityOptions.Value;
        if ((!explicitCommand && !identity.Seed.Enabled) ||
            !identity.Providers.Contains("local", StringComparer.OrdinalIgnoreCase)) return;
        var password = await IdentitySeedSecrets.ReadAsync("DemoPassword", identity.Seed.DemoPassword_FILE, cancellationToken);
        if (string.IsNullOrEmpty(password)) return;
        if (!identity.Seed.TryGetDemoEmployees(out var mappings))
            throw new InvalidOperationException("Identity:Seed:DemoEmployees mappings are invalid.");

        await using var scope = scopeFactory.CreateAsyncScope();
        var db = scope.ServiceProvider.GetRequiredService<IdentityDbContext>();
        var options = scope.ServiceProvider.GetRequiredService<IOptions<LocalAuthOptions>>().Value;
        var hasher = scope.ServiceProvider.GetRequiredService<IPasswordHasher>();
        await using var transaction = await db.Database.BeginTransactionAsync(cancellationToken);
        await db.Database.ExecuteSqlRawAsync("SELECT id FROM ktm.access_serialization WHERE id = 1 FOR UPDATE", cancellationToken);
        foreach (var (login, displayName, roleId) in DemoUsers)
        {
            if (await LocalUsers.WithLogin(db, login).AnyAsync(cancellationToken)) continue;
            if (!options.IsValidPassword(login, password))
                throw new InvalidOperationException("The demo password does not meet the local password policy.");
            if (!await db.AccessRoles.AnyAsync(value => value.Id == roleId && value.Active, cancellationToken))
                throw new InvalidOperationException("A canonical account role required for seed is unavailable.");

            var hasEmployeeMapping = mappings.TryGetValue(login, out var tabNumber);
            var employeeId = hasEmployeeMapping ? await FindUnlinkedEmployee(db, tabNumber!, cancellationToken) : null;
            if (hasEmployeeMapping && employeeId is null)
                logger.LogWarning("A Directory employee link was unavailable for {DemoLogin}.", login);

            var id = Guid.NewGuid();
            var now = IdentityTime.ToDatabase(timeProvider.GetUtcNow());
            db.Users.Add(new UserEntity
            {
                Id = id, Login = login, Provider = "local", ExternalId = id.ToString(),
                DisplayName = displayName, EmployeeId = employeeId, Active = true
            });
            db.LocalCredentials.Add(new LocalCredentialEntity
            {
                UserId = id, PasswordHash = hasher.Hash(password), PasswordChangedAt = now
            });
            await db.SaveChangesAsync(cancellationToken);
            db.UserRoleAssignments.Add(new UserRoleAssignmentEntity
            {
                Id = Guid.NewGuid(), UserId = id, RoleId = roleId, ScopeKind = "global", IsPrimary = true
            });
            await db.SaveChangesAsync(cancellationToken);
            await AuditWriter.AppendAsync(db, new AuditEventEntity
            {
                EventId = Guid.NewGuid(), OccurredAt = now, ActorKind = "operator",
                ActorId = Environment.UserDomainName + "\\" + Environment.UserName,
                Action = "user.seed", TargetType = "user", TargetId = id.ToString(), Outcome = "succeeded", TraceId = "bootstrap",
                After = JsonSerializer.Serialize(new { roleId, employeeId }, JsonSerializerOptions.Web)
            }, cancellationToken);
        }
        await transaction.CommitAsync(cancellationToken);
    }

    private static async Task<Guid?> FindUnlinkedEmployee(IdentityDbContext db, string tabNumber, CancellationToken cancellationToken)
    {
        var hasTabNumber = await db.Database.SqlQueryRaw<bool>("""
            SELECT EXISTS (SELECT 1 FROM information_schema.columns
                WHERE table_schema = 'ktm' AND table_name = 'employees' AND column_name = 'tab_number') AS "Value"
            """).SingleAsync(cancellationToken);
        if (!hasTabNumber) return null;

        return await db.Database.SqlQuery<Guid?>($"""
            SELECT employee.id AS "Value" FROM ktm.employees employee
            WHERE employee.tab_number = {tabNumber}
              AND NOT EXISTS (SELECT 1 FROM ktm.users linked WHERE linked.employee_id = employee.id)
            """).SingleOrDefaultAsync(cancellationToken);
    }
}
