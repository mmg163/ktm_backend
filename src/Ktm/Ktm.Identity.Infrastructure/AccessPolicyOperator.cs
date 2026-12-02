using System.Text.Json;
using Ktm.Identity.Application;
using Microsoft.EntityFrameworkCore;
using Microsoft.Extensions.DependencyInjection;

namespace Ktm.Identity.Infrastructure;

public static class AccessPolicyOperator
{
    // access-policy set <duty1> <duty2> <forbidden|requires_approval|allowed> <decision-id>
    // access-policy approve <user-id> <decision-id> <expires-at-utc|never>
    public static async Task RunAsync(IServiceProvider services, string[] args, CancellationToken cancellationToken)
    {
        await using var scope = services.CreateAsyncScope();
        var db = scope.ServiceProvider.GetRequiredService<IdentityDbContext>();
        var time = scope.ServiceProvider.GetRequiredService<TimeProvider>();
        var service = (AccessAdministrationService)scope.ServiceProvider.GetRequiredService<IAccessAdministration>();
        await using var transaction = await db.Database.BeginTransactionAsync(cancellationToken);
        await db.Database.ExecuteSqlRawAsync("SELECT id FROM ktm.access_serialization WHERE id = 1 FOR UPDATE", cancellationToken);
        object? before;
        object after;
        string action;
        string target;
        if (args.Length == 6 && args[1] == "set")
        {
            var pair = new[] { args[2], args[3] };
            Array.Sort(pair, StringComparer.Ordinal);
            if (pair[0] == pair[1] || args[4] is not ("forbidden" or "requires_approval" or "allowed") || string.IsNullOrWhiteSpace(args[5]))
                throw new ArgumentException("Invalid policy command.");
            var knownDuties = new[] { "system-administrator", "top-management", "security", "department-manager", "hr", "analyst" };
            var knownRoles = await db.AccessRoles.Select(role => role.Code).ToArrayAsync(cancellationToken);
            if (pair.Any(value => !knownDuties.Contains(value, StringComparer.Ordinal) && !knownRoles.Contains(value, StringComparer.Ordinal)))
                throw new ArgumentException("The conflict pair must reference existing role codes or protected duties.");
            if (args[4] == "requires_approval" && (pair[0] != "security" || pair[1] != "system-administrator"))
                throw new ArgumentException("Individual approvals are supported for security and system-administrator only.");
            if (pair[0] == "system-administrator" && pair[1] == "top-management" && args[4] != "forbidden")
                throw new InvalidOperationException("The mandatory conflict cannot be removed.");
            if (pair[0] == "security" && pair[1] == "system-administrator" && args[4] == "allowed")
                throw new InvalidOperationException("The security combination requires individual approval.");
            var policy = await db.RoleConflicts.SingleOrDefaultAsync(x => x.FirstDuty == pair[0] && x.SecondDuty == pair[1], cancellationToken);
            before = policy is null ? null : new { RoleCodes = new[] { policy.FirstDuty, policy.SecondDuty }, policy.Mode, policy.DecisionId };
            if (policy is null)
            {
                policy = new RoleConflictEntity { FirstDuty = pair[0], SecondDuty = pair[1] };
                db.RoleConflicts.Add(policy);
            }
            policy.Mode = args[4]; policy.DecisionId = args[5];
            await db.SaveChangesAsync(cancellationToken);
            var userIds = await db.UserRoleAssignments.Select(x => x.UserId).Distinct().ToArrayAsync(cancellationToken);
            foreach (var userId in userIds) await service.EnsureConflictFree(userId, cancellationToken);
            after = new { RoleCodes = new[] { policy.FirstDuty, policy.SecondDuty }, policy.Mode, policy.DecisionId };
            action = "role_policy.set"; target = pair[0] + "/" + pair[1];
        }
        else if (args.Length == 5 && args[1] == "approve" && Guid.TryParse(args[2], out var userId))
        {
            if (string.IsNullOrWhiteSpace(args[3])) throw new ArgumentException("A decision is required.");
            DateTime? expires = null;
            if (args[4] != "never")
            {
                if (!DateTimeOffset.TryParse(args[4], out var parsed) || parsed.Offset != TimeSpan.Zero || parsed <= time.GetUtcNow())
                    throw new ArgumentException("Expiration must be a future UTC timestamp.");
                expires = IdentityTime.ToDatabase(parsed);
            }
            if (!await db.Users.AnyAsync(x => x.Id == userId, cancellationToken)) throw new AccessException(404, "not_found");
            var approval = await db.RoleApprovals.SingleOrDefaultAsync(x => x.UserId == userId && x.FirstDuty == "security" && x.SecondDuty == "system-administrator", cancellationToken);
            before = approval is null ? null : new { approval.DecisionId, ExpiresAt = approval.ExpiresAt.HasValue ? DateTime.SpecifyKind(approval.ExpiresAt.Value, DateTimeKind.Utc) : (DateTime?)null };
            if (approval is null)
            {
                approval = new RoleApprovalEntity { UserId = userId, FirstDuty = "security", SecondDuty = "system-administrator" };
                db.RoleApprovals.Add(approval);
            }
            approval.DecisionId = args[3]; approval.ExpiresAt = expires;
            after = new { approval.DecisionId, ExpiresAt = approval.ExpiresAt.HasValue ? DateTime.SpecifyKind(approval.ExpiresAt.Value, DateTimeKind.Utc) : (DateTime?)null };
            action = "role_approval.set"; target = userId.ToString();
        }
        else throw new ArgumentException("Invalid access-policy command.");
        var audit = new AuditEventEntity
        {
            EventId = Guid.NewGuid(), OccurredAt = IdentityTime.ToDatabase(time.GetUtcNow()), ActorKind = "operator",
            ActorId = Environment.UserDomainName + "\\" + Environment.UserName, Action = action, TargetType = action == "role_policy.set" ? "rolePolicy" : "roleApproval",
            TargetId = target, Outcome = "succeeded", TraceId = Guid.NewGuid().ToString(),
            Before = before is null ? null : JsonSerializer.Serialize(before, JsonSerializerOptions.Web), After = JsonSerializer.Serialize(after, JsonSerializerOptions.Web)
        };
        await db.SaveChangesAsync(cancellationToken);
        await AuditWriter.AppendAsync(db, audit, cancellationToken);
        await transaction.CommitAsync(cancellationToken);
    }
}
