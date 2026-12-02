using Ktm.Identity.Application;
using Microsoft.EntityFrameworkCore;

namespace Ktm.Identity.Infrastructure;

public sealed class EffectiveAccessReader(IdentityDbContext db, TimeProvider timeProvider) : IEffectiveAccessReader
{
    public async Task<IReadOnlyList<AccessGrant>> GetGrantsAsync(Guid userId, CancellationToken cancellationToken)
    {
        if (!await db.Users.AsNoTracking().AnyAsync(user => user.Id == userId && user.Active, cancellationToken))
            return [];

        var rows = await (from assignment in db.UserRoleAssignments.AsNoTracking()
                          join role in db.AccessRoles.AsNoTracking() on assignment.RoleId equals role.Id
                          join permission in db.RolePermissions.AsNoTracking() on role.Id equals permission.RoleId
                          where assignment.UserId == userId && role.Active
                          select new { role.Duty, permission.PermissionCode, assignment.ScopeKind, assignment.ScopeId })
            .ToListAsync(cancellationToken);
        var hasAdminDuty = rows.Any(row => IsAdminPermission(row.PermissionCode)) ||
            await (from assignment in db.UserRoleAssignments.AsNoTracking()
                   join role in db.AccessRoles.AsNoTracking() on assignment.RoleId equals role.Id
                   where assignment.UserId == userId && role.Active && role.Duty == "system-administrator"
                   select role.Id).AnyAsync(cancellationToken);
        var suppressSecurity = false;
        if (hasAdminDuty && rows.Any(row => row.Duty == "security"))
        {
            var now = IdentityTime.ToDatabase(timeProvider.GetUtcNow());
            suppressSecurity = !await db.RoleApprovals.AsNoTracking().AnyAsync(approval =>
                approval.UserId == userId && approval.FirstDuty == "security" &&
                approval.SecondDuty == "system-administrator" &&
                (approval.ExpiresAt == null || approval.ExpiresAt > now), cancellationToken);
        }
        return rows.Where(row => !(suppressSecurity && row.Duty == "security"))
            .Select(row => new AccessGrant(row.PermissionCode, row.ScopeKind, row.ScopeId))
            .Distinct().ToArray();
    }

    internal static bool IsAdminPermission(string code) => code is "identity.admin.users.manage" or
        "identity.admin.roles.manage" or "identity.admin.password.reset";
}
