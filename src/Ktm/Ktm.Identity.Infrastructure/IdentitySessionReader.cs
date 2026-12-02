using Ktm.Identity.Application;
using Microsoft.EntityFrameworkCore;
using Microsoft.Extensions.DependencyInjection;

namespace Ktm.Identity.Infrastructure;

public static class IdentitySessionRegistration
{
    public static IServiceCollection AddIdentitySessionReader(this IServiceCollection services) =>
        services.AddScoped<IIdentitySessionReader, IdentitySessionReader>();
}

internal sealed class IdentitySessionReader(IdentityDbContext db) : IIdentitySessionReader
{
    public async Task<IdentitySessionState?> FindAsync(Guid userId, CancellationToken cancellationToken)
    {
        var row = await db.Database.SqlQuery<SessionRow>($"""
            SELECT u.active AS "Active", u.credential_version AS "CredentialVersion", u.employee_id AS "EmployeeId",
                   COALESCE(c.must_change, false) AS "MustChangePassword", r.id AS "RoleId"
            FROM ktm.users u
            LEFT JOIN ktm.local_credentials c ON c.user_id = u.id
            LEFT JOIN ktm.user_role_assignments a ON a.user_id = u.id AND a.is_primary AND a.scope_kind = 'global'
            LEFT JOIN ktm.access_roles r ON r.id = a.role_id AND r.active
            WHERE u.id = {userId}
            """).SingleOrDefaultAsync(cancellationToken);

        return row is null
            ? null
            : new IdentitySessionState(row.Active, row.CredentialVersion, row.MustChangePassword,
                IdentityRoles.FromPrimaryAssignment(row.RoleId), row.EmployeeId);
    }

    private sealed class SessionRow
    {
        public bool Active { get; set; }
        public long CredentialVersion { get; set; }
        public bool MustChangePassword { get; set; }
        public Guid? EmployeeId { get; set; }
        public Guid? RoleId { get; set; }
    }
}
