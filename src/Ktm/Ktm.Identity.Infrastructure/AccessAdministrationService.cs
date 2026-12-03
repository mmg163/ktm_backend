using System.Data;
using System.Data.Common;
using System.Text.Json;
using Ktm.Identity.Application;
using Microsoft.EntityFrameworkCore;
using Microsoft.EntityFrameworkCore.Storage;
using Microsoft.Extensions.Options;
using Npgsql;

namespace Ktm.Identity.Infrastructure;

public sealed partial class AccessAdministrationService(IdentityDbContext db, IEffectiveAccessReader access, TimeProvider timeProvider,
    IPasswordHasher passwordHasher, IOptions<LocalAuthOptions> localOptions) : IAccessAdministration, ILocalUsersAdministration
{
    private static readonly string[] Permissions = ["identity.admin.read", "identity.admin.users.manage", "identity.admin.roles.manage", "identity.admin.password.reset", "identity.audit.read", "directory.employees.read"];
    private static readonly string[] AdminPermissions = Permissions.Take(4).ToArray();
    private const string AdminRead = "identity.admin.read";
    private const string UserManage = "identity.admin.users.manage";
    private const string RoleManage = "identity.admin.roles.manage";
    private const string PasswordReset = "identity.admin.password.reset";

    public async Task<AdminPage<AdminUser>> ListUsersAsync(Guid actorId, string traceId, int page, int pageSize, CancellationToken ct)
    {
        ValidatePage(page, pageSize);
        await Authorize(actorId, AdminRead, ct);
        var users = await db.Users.AsNoTracking().OrderBy(x => x.Login).ThenBy(x => x.Id).Skip((page - 1) * pageSize).Take(pageSize).ToArrayAsync(ct);
        var ids = users.Select(x => x.Id).ToArray();
        var assignments = await db.UserRoleAssignments.AsNoTracking().Where(x => ids.Contains(x.UserId)).ToArrayAsync(ct);
        await AuditRead(actorId, traceId, "user.list", "user", null, ct);
        return new(users.Select(x => MapUser(x, assignments)).ToArray(), page, pageSize);
    }

    public async Task<AdminUser> GetUserAsync(Guid actorId, string traceId, Guid userId, CancellationToken ct)
    {
        await Authorize(actorId, AdminRead, ct);
        var result = await ReadUser(userId, ct);
        await AuditRead(actorId, traceId, "user.get", "user", userId, ct);
        return result;
    }

    public async Task<AdminUser> CreateUserAsync(Guid actorId, string traceId, CreateUserRequest request, CancellationToken ct)
    {
        if (string.IsNullOrWhiteSpace(request.Login) || request.Login.Length > 200 || string.IsNullOrWhiteSpace(request.DisplayName) ||
            request.DisplayName.Length > 200 || request.Password is null || !localOptions.Value.IsValidPassword(request.Login, request.Password) ||
            request.Provider is not (null or "local"))
            throw new AccessException(400, "invalid_request");
        await Authorize(actorId, UserManage, ct);
        var hash = passwordHasher.Hash(request.Password);
        await using var tx = await Start(ct);
        await Authorize(actorId, UserManage, ct);
        if (await LocalUsers.WithLogin(db, request.Login).AnyAsync(ct))
            throw new AccessException(409, "user_already_exists");
        var user = new UserEntity { Id = Guid.NewGuid(), Login = request.Login, Provider = "local", DisplayName = request.DisplayName, Active = true };
        user.ExternalId = user.Id.ToString();
        db.Users.Add(user);
        db.LocalCredentials.Add(new LocalCredentialEntity { UserId = user.Id, PasswordHash = hash, PasswordChangedAt = Now() });
        var result = MapUser(user, []);
        AddAudit(actorId, traceId, "user.create", "user", user.Id, null, new { result.Login, result.Provider, result.DisplayName, result.Active, result.EmployeeId, result.Assignments });
        await Commit(tx, ct);
        return result;
    }

    public async Task<AdminUser> DeactivateUserAsync(Guid actorId, string traceId, Guid userId, CancellationToken ct)
    {
        await using var tx = await Start(ct);
        await Authorize(actorId, UserManage, ct);
        await LockUser(userId, ct);
        var user = await db.Users.SingleOrDefaultAsync(x => x.Id == userId, ct) ?? throw NotFound();
        var protectPrimaryAdmin = await HasAdmin(ct, requirePrimary: true);
        var before = await ReadUser(userId, ct);
        user.Active = false;
        await db.SaveChangesAsync(ct);
        await EnsureLastAdmin(ct);
        if (protectPrimaryAdmin) await EnsureLastPrimaryAdmin(ct);
        if (actorId == userId) throw new AccessException(409, "self_deactivation");
        var revokedAt = Now();
        await db.RefreshTokens.Where(x => x.UserId == userId && x.RevokedAt == null).ExecuteUpdateAsync(set => set.SetProperty(x => x.RevokedAt, revokedAt), ct);
        var after = await ReadUser(userId, ct);
        AddAudit(actorId, traceId, "user.deactivate", "user", userId, new { before.Active }, new { after.Active });
        await Commit(tx, ct);
        return after;
    }

    public async Task<AdminUser> ReplaceAssignmentsAsync(Guid actorId, string traceId, Guid userId, IReadOnlyList<RoleAssignment> assignments, CancellationToken ct)
    {
        if (assignments is null || assignments.Any(x => x is null || x.Scope is null) || assignments.Distinct().Count() != assignments.Count)
            throw new AccessException(400, "invalid_request");
        await using var tx = await Start(ct);
        await Authorize(actorId, UserManage, ct);
        await LockUser(userId, ct);
        var protectPrimaryAdmin = await HasAdmin(ct, requirePrimary: true);
        var actorGrants = await access.GetGrantsAsync(actorId, ct);
        var before = await ReadUser(userId, ct);
        var oldGrants = await access.GetGrantsAsync(userId, ct);
        foreach (var a in assignments) await ValidateAssignment(a, ct);
        var current = await db.UserRoleAssignments.Where(x => x.UserId == userId).ToArrayAsync(ct);
        var existing = current.Select(x => new RoleAssignment(x.RoleId, new AccessScope(x.ScopeKind, x.ScopeId))).ToHashSet();
        var requested = assignments.ToHashSet();
        var removed = current.Where(x => !requested.Contains(new RoleAssignment(x.RoleId, new AccessScope(x.ScopeKind, x.ScopeId)))).ToArray();
        if (actorId == userId && removed.Any(x => x.IsPrimary && x.RoleId == IdentityRoles.AdminId))
            throw new AccessException(409, "self_demotion");
        db.UserRoleAssignments.RemoveRange(removed);
        await db.SaveChangesAsync(ct);
        db.UserRoleAssignments.AddRange(assignments.Where(x => !existing.Contains(x)).Select(x => new UserRoleAssignmentEntity { Id = Guid.NewGuid(), UserId = userId, RoleId = x.RoleId, ScopeKind = x.Scope.Kind, ScopeId = x.Scope.Id }));
        await db.SaveChangesAsync(ct);
        await EnsureConflictFree(userId, ct);
        await EnsureCovered(actorGrants, (await access.GetGrantsAsync(userId, ct)).Except(oldGrants), ct);
        await EnsureLastAdmin(ct);
        if (protectPrimaryAdmin) await EnsureLastPrimaryAdmin(ct);
        if (removed.Any(x => x.IsPrimary))
        {
            await RevokeUserRefreshTokens(userId, ct);
        }
        var after = await ReadUser(userId, ct);
        AddAudit(actorId, traceId, "user.assignments.replace", "user", userId, new { before.Assignments }, new { after.Assignments });
        await Commit(tx, ct);
        return after;
    }

    public async Task<AdminUser> SetEmployeeAsync(Guid actorId, string traceId, Guid userId, Guid? employeeId, CancellationToken ct)
    {
        await using var tx = await Start(ct);
        await Authorize(actorId, UserManage, ct);
        var before = await ReadUser(userId, ct);
        if (employeeId is Guid id)
        {
            if (!await db.Database.SqlQuery<bool>($"SELECT EXISTS(SELECT 1 FROM ktm.employees WHERE id = {id}) AS \"Value\"").SingleAsync(ct))
                throw NotFound();
            if (await db.Users.AnyAsync(x => x.Id != userId && x.EmployeeId == id, ct))
                throw new AccessException(409, "employee_already_linked");
        }
        var user = await db.Users.SingleAsync(x => x.Id == userId, ct);
        user.EmployeeId = employeeId;
        try
        {
            await db.SaveChangesAsync(ct);
        }
        catch (DbUpdateException error) when (error.InnerException is PostgresException
            { SqlState: PostgresErrorCodes.UniqueViolation, ConstraintName: "ux_users_employee" })
        {
            throw new AccessException(409, "employee_already_linked");
        }
        var after = await ReadUser(userId, ct);
        AddAudit(actorId, traceId, "user.employee.set", "user", userId, new { before.EmployeeId }, new { after.EmployeeId });
        await Commit(tx, ct);
        return after;
    }

    public async Task ResetPasswordAsync(Guid actorId, string traceId, Guid userId, string newPassword, CancellationToken ct)
    {
        if (newPassword is null || newPassword.Length < localOptions.Value.MinPasswordLength ||
            newPassword.Length > LocalAuthOptions.MaxPasswordLength)
            throw new AccessException(400, "invalid_request");
        await Authorize(actorId, PasswordReset, ct);
        var hash = passwordHasher.Hash(newPassword);
        await using var tx = await Start(ct);
        await Authorize(actorId, PasswordReset, ct);
        await LockUser(userId, ct);
        var user = await db.Users.SingleOrDefaultAsync(x => x.Id == userId, ct) ?? throw NotFound();
        if (user.Provider != "local") throw new AccessException(409, "password_reset_not_supported");
        if (!localOptions.Value.IsValidPassword(user.Login, newPassword)) throw new AccessException(400, "invalid_request");
        await EnsureCovered(await access.GetGrantsAsync(actorId, ct), await access.GetGrantsAsync(userId, ct), ct);
        var credentials = await db.LocalCredentials.SingleOrDefaultAsync(x => x.UserId == userId, ct) ?? throw NotFound();
        var before = new { user.CredentialVersion, PasswordChangedAt = DateTime.SpecifyKind(credentials.PasswordChangedAt, DateTimeKind.Utc), LockedUntil = credentials.LockedUntil.HasValue ? DateTime.SpecifyKind(credentials.LockedUntil.Value, DateTimeKind.Utc) : (DateTime?)null };
        credentials.PasswordHash = hash;
        credentials.PasswordChangedAt = Now(); credentials.LockedUntil = null; credentials.FailedAttempts = 0;
        user.CredentialVersion++;
        var revokedAt = Now();
        await db.RefreshTokens.Where(x => x.UserId == userId && x.RevokedAt == null).ExecuteUpdateAsync(set => set.SetProperty(x => x.RevokedAt, revokedAt), ct);
        AddAudit(actorId, traceId, "user.password.reset", "user", userId, before, new { user.CredentialVersion, PasswordChangedAt = DateTime.SpecifyKind(credentials.PasswordChangedAt, DateTimeKind.Utc), LockedUntil = credentials.LockedUntil.HasValue ? DateTime.SpecifyKind(credentials.LockedUntil.Value, DateTimeKind.Utc) : (DateTime?)null });
        await Commit(tx, ct);
    }

    public async Task<AdminPage<AdminRole>> ListRolesAsync(Guid actorId, string traceId, int page, int pageSize, CancellationToken ct)
    {
        ValidatePage(page, pageSize);
        await Authorize(actorId, AdminRead, ct);
        var roles = await db.AccessRoles.AsNoTracking().OrderBy(x => x.Code).ThenBy(x => x.Id).Skip((page - 1) * pageSize).Take(pageSize).ToArrayAsync(ct);
        var ids = roles.Select(x => x.Id).ToArray();
        var permissions = await db.RolePermissions.AsNoTracking().Where(x => ids.Contains(x.RoleId)).ToArrayAsync(ct);
        await AuditRead(actorId, traceId, "role.list", "role", null, ct);
        return new(roles.Select(x => MapRole(x, permissions)).ToArray(), page, pageSize);
    }

    public async Task<AdminRole> GetRoleAsync(Guid actorId, string traceId, Guid roleId, CancellationToken ct)
    {
        await Authorize(actorId, AdminRead, ct);
        var result = await ReadRole(roleId, ct);
        await AuditRead(actorId, traceId, "role.get", "role", roleId, ct);
        return result;
    }

    public async Task<AdminRole> CreateRoleAsync(Guid actorId, string traceId, CreateRoleRequest request, CancellationToken ct)
    {
        if (string.IsNullOrWhiteSpace(request.Code) || string.IsNullOrWhiteSpace(request.DisplayName) || request.PermissionCodes is null) throw new AccessException(400, "invalid_request");
        ValidatePermissions(request.PermissionCodes);
        await using var tx = await Start(ct);
        await Authorize(actorId, RoleManage, ct);
        if (await db.AccessRoles.AnyAsync(x => x.Code == request.Code, ct)) throw new AccessException(409, "role_already_exists");
        var actor = await access.GetGrantsAsync(actorId, ct);
        if (request.PermissionCodes.Any(code => !actor.Any(grant => grant.PermissionCode == code)))
            throw new AccessException(403, "access_grant_exceeds_authority");
        var role = new AccessRoleEntity { Id = Guid.NewGuid(), Code = request.Code, DisplayName = request.DisplayName, Active = true };
        db.AccessRoles.Add(role);
        await db.SaveChangesAsync(ct);
        db.RolePermissions.AddRange(request.PermissionCodes.Distinct().Select(code => new RolePermissionEntity { RoleId = role.Id, PermissionCode = code }));
        var result = new AdminRole(role.Id, role.Code, role.DisplayName, true, request.PermissionCodes.ToArray());
        AddAudit(actorId, traceId, "role.create", "role", role.Id, null, new { result.Code, result.DisplayName, result.Active, result.PermissionCodes });
        await Commit(tx, ct);
        return result;
    }

    public async Task<AdminRole> DeactivateRoleAsync(Guid actorId, string traceId, Guid roleId, CancellationToken ct)
    {
        await using var tx = await Start(ct);
        await Authorize(actorId, RoleManage, ct);
        var protectPrimaryAdmin = await HasAdmin(ct, requirePrimary: true);
        var before = await ReadRole(roleId, ct);
        var role = await db.AccessRoles.SingleAsync(x => x.Id == roleId, ct);
        role.Active = false;
        await db.SaveChangesAsync(ct);
        await EnsureLastAdmin(ct);
        if (protectPrimaryAdmin) await EnsureLastPrimaryAdmin(ct);
        var after = await ReadRole(roleId, ct);
        AddAudit(actorId, traceId, "role.deactivate", "role", roleId, new { before.Active }, new { after.Active });
        await Commit(tx, ct);
        return after;
    }

    public async Task<AdminRole> ReplacePermissionsAsync(Guid actorId, string traceId, Guid roleId, IReadOnlyList<string> permissionCodes, CancellationToken ct)
    {
        if (permissionCodes is null) throw new AccessException(400, "invalid_request");
        ValidatePermissions(permissionCodes);
        await using var tx = await Start(ct);
        await Authorize(actorId, RoleManage, ct);
        var protectPrimaryAdmin = await HasAdmin(ct, requirePrimary: true);
        var actor = await access.GetGrantsAsync(actorId, ct);
        var before = await ReadRole(roleId, ct);
        if (permissionCodes.Except(before.PermissionCodes).Any(code => !actor.Any(grant => grant.PermissionCode == code)))
            throw new AccessException(403, "access_grant_exceeds_authority");
        var userIds = await db.UserRoleAssignments.Where(x => x.RoleId == roleId).Select(x => x.UserId).Distinct().ToArrayAsync(ct);
        var oldGrants = new Dictionary<Guid, IReadOnlyList<AccessGrant>>();
        foreach (var id in userIds) oldGrants[id] = await access.GetGrantsAsync(id, ct);
        db.RolePermissions.RemoveRange(await db.RolePermissions.Where(x => x.RoleId == roleId).ToArrayAsync(ct));
        await db.SaveChangesAsync(ct);
        db.RolePermissions.AddRange(permissionCodes.Distinct().Select(code => new RolePermissionEntity { RoleId = roleId, PermissionCode = code }));
        await db.SaveChangesAsync(ct);
        foreach (var id in userIds)
        {
            await EnsureConflictFree(id, ct);
            await EnsureCovered(actor, (await access.GetGrantsAsync(id, ct)).Except(oldGrants[id]), ct);
        }
        await EnsureLastAdmin(ct);
        if (protectPrimaryAdmin) await EnsureLastPrimaryAdmin(ct);
        var after = await ReadRole(roleId, ct);
        AddAudit(actorId, traceId, "role.permissions.replace", "role", roleId, new { before.PermissionCodes }, new { after.PermissionCodes });
        await Commit(tx, ct);
        return after;
    }

    public async Task<IReadOnlyList<PermissionItem>> ListPermissionsAsync(Guid actorId, string traceId, CancellationToken ct)
    {
        await Authorize(actorId, AdminRead, ct);
        await AuditRead(actorId, traceId, "permission.list", "permissionCatalog", null, ct);
        return Permissions.Select(code => new PermissionItem(code, code)).ToArray();
    }

    private async Task<IDbContextTransaction> Start(CancellationToken ct)
    {
        var tx = await db.Database.BeginTransactionAsync(IsolationLevel.ReadCommitted, ct);
        await db.Database.ExecuteSqlRawAsync("SELECT id FROM ktm.access_serialization WHERE id = 1 FOR UPDATE", ct);
        return tx;
    }

    private async Task Commit(IDbContextTransaction tx, CancellationToken ct)
    {
        var auditEvents = db.ChangeTracker.Entries<AuditEventEntity>()
            .Where(entry => entry.State == EntityState.Added).Select(entry => entry.Entity).ToArray();
        foreach (var auditEvent in auditEvents) db.Entry(auditEvent).State = EntityState.Detached;
        await db.SaveChangesAsync(ct);
        try
        {
            foreach (var auditEvent in auditEvents) await AuditWriter.AppendAsync(db, auditEvent, ct);
        }
        catch (DbException)
        {
            throw new AccessException(503, "audit_unavailable");
        }
        await tx.CommitAsync(ct);
    }

    private async Task Authorize(Guid actorId, string permission, CancellationToken ct)
    {
        if (!await db.Users.AsNoTracking().AnyAsync(user => user.Id == actorId && user.Active, ct))
            throw new AccessException(401, "unauthorized");
        if (!(await access.GetGrantsAsync(actorId, ct)).Any(x => x.PermissionCode == permission && x.ScopeKind == "global"))
            throw new AccessException(403, "forbidden");
    }

    private async Task EnsureCovered(IEnumerable<AccessGrant> actor, IEnumerable<AccessGrant> requested, CancellationToken ct)
    {
        var held = actor.ToArray();
        foreach (var grant in requested.Distinct())
        {
            var candidates = held.Where(x => x.PermissionCode == grant.PermissionCode).ToArray();
            if (candidates.Any(x => x.ScopeKind == "global")) continue;
            if (grant.ScopeKind != "department" || grant.ScopeId is null) throw new AccessException(403, "access_grant_exceeds_authority");
            var roots = candidates.Where(x => x.ScopeKind == "department" && x.ScopeId is not null).Select(x => x.ScopeId!.Value).ToArray();
            if (roots.Length == 0) throw new AccessException(403, "access_grant_exceeds_authority");
            var covered = await db.Database.SqlQuery<bool>($"""
                WITH RECURSIVE tree(id) AS (
                    SELECT id FROM ktm.departments WHERE id = ANY({roots})
                    UNION SELECT child.id FROM ktm.departments child JOIN tree parent ON child.parent_id = parent.id
                ) SELECT EXISTS(SELECT 1 FROM tree WHERE id = {grant.ScopeId.Value}) AS "Value"
                """).SingleAsync(ct);
            if (!covered) throw new AccessException(403, "access_grant_exceeds_authority");
        }
    }

    internal async Task EnsureConflictFree(Guid userId, CancellationToken ct)
    {
        var assignments = await (from a in db.UserRoleAssignments.AsNoTracking()
                                 join role in db.AccessRoles.AsNoTracking() on a.RoleId equals role.Id
                                 where a.UserId == userId && role.Active
                                 select role).Distinct().ToArrayAsync(ct);
        var ids = assignments.Select(x => x.Id).ToArray();
        var permissions = await db.RolePermissions.AsNoTracking().Where(x => ids.Contains(x.RoleId)).ToArrayAsync(ct);
        var duties = new Dictionary<string, string>(StringComparer.Ordinal);
        foreach (var role in assignments)
        {
            duties.TryAdd(role.Code, role.Code);
            if (role.Duty is not null) duties.TryAdd(role.Duty, role.Code);
            if (permissions.Any(p => p.RoleId == role.Id && EffectiveAccessReader.IsAdminPermission(p.PermissionCode)))
                duties.TryAdd("system-administrator", role.Code);
        }
        var conflicts = await db.RoleConflicts.AsNoTracking().Where(x => x.Mode != "allowed").ToArrayAsync(ct);
        foreach (var conflict in conflicts)
        {
            if (!duties.ContainsKey(conflict.FirstDuty) || !duties.ContainsKey(conflict.SecondDuty)) continue;
            var now = Now();
            if (conflict.Mode == "requires_approval" && await db.RoleApprovals.AsNoTracking().AnyAsync(x => x.UserId == userId && x.FirstDuty == conflict.FirstDuty && x.SecondDuty == conflict.SecondDuty && (x.ExpiresAt == null || x.ExpiresAt > now), ct)) continue;
            var pair = new[] { duties[conflict.FirstDuty], duties[conflict.SecondDuty] };
            if (pair[0] == pair[1]) pair = [conflict.FirstDuty, conflict.SecondDuty];
            Array.Sort(pair, StringComparer.Ordinal);
            throw new AccessException(409, "role_combination_forbidden", pair);
        }
    }

    private async Task EnsureLastAdmin(CancellationToken ct, bool requirePrimary = false)
    {
        if (!await HasAdmin(ct, requirePrimary)) throw new AccessException(409, "last_administrator");
    }

    private Task<bool> HasAdmin(CancellationToken ct, bool requirePrimary) =>
        (from user in db.Users.AsNoTracking()
                            join credentials in db.LocalCredentials.AsNoTracking() on user.Id equals credentials.UserId
                            join assignment in db.UserRoleAssignments.AsNoTracking() on user.Id equals assignment.UserId
                            join role in db.AccessRoles.AsNoTracking() on assignment.RoleId equals role.Id
                            join permission in db.RolePermissions.AsNoTracking() on role.Id equals permission.RoleId
                            where user.Active && user.Provider == "local" && role.Active && role.Duty != "security" && assignment.ScopeKind == "global" &&
                                  AdminPermissions.Contains(permission.PermissionCode) &&
                                  (!requirePrimary || db.UserRoleAssignments.Any(primary =>
                                      primary.UserId == user.Id && primary.IsPrimary && primary.RoleId == IdentityRoles.AdminId &&
                                      db.AccessRoles.Any(systemRole => systemRole.Id == primary.RoleId && systemRole.Active)))
                            group permission.PermissionCode by user.Id into grants
                            where grants.Distinct().Count() == 4
                            select grants.Key).AnyAsync(ct);

    private async Task ValidateAssignment(RoleAssignment value, CancellationToken ct)
    {
        if (!await db.AccessRoles.AnyAsync(x => x.Id == value.RoleId && x.Active, ct)) throw NotFound();
        if (value.Scope.Kind == "global" && value.Scope.Id is null) return;
        if (value.Scope.Kind != "department" || value.Scope.Id is null) throw new AccessException(400, "invalid_scope");
        var exists = await db.Database.SqlQuery<bool>($"SELECT EXISTS(SELECT 1 FROM ktm.departments WHERE id = {value.Scope.Id}) AS \"Value\"").SingleAsync(ct);
        if (!exists) throw NotFound();
    }

    private async Task LockUser(Guid userId, CancellationToken ct) =>
        await db.Database.ExecuteSqlInterpolatedAsync($"SELECT id FROM ktm.users WHERE id = {userId} FOR UPDATE", ct);

    private async Task<AdminUser> ReadUser(Guid id, CancellationToken ct)
    {
        var user = await db.Users.AsNoTracking().SingleOrDefaultAsync(x => x.Id == id, ct) ?? throw NotFound();
        var assignments = await db.UserRoleAssignments.AsNoTracking().Where(x => x.UserId == id).ToArrayAsync(ct);
        return MapUser(user, assignments);
    }

    private async Task<AdminRole> ReadRole(Guid id, CancellationToken ct)
    {
        var role = await db.AccessRoles.AsNoTracking().SingleOrDefaultAsync(x => x.Id == id, ct) ?? throw NotFound();
        var permissions = await db.RolePermissions.AsNoTracking().Where(x => x.RoleId == id).ToArrayAsync(ct);
        return MapRole(role, permissions);
    }

    private static AdminUser MapUser(UserEntity user, IEnumerable<UserRoleAssignmentEntity> assignments) => new(user.Id, user.Login, user.Provider, user.DisplayName, user.Active, user.EmployeeId,
        assignments.Where(x => x.UserId == user.Id).OrderBy(x => x.RoleId).ThenBy(x => x.ScopeId).Select(x => new RoleAssignment(x.RoleId, new AccessScope(x.ScopeKind, x.ScopeId))).ToArray(),
        user.LastLoginAt is { } time ? DateTime.SpecifyKind(time, DateTimeKind.Utc) : null);
    private static AdminRole MapRole(AccessRoleEntity role, IEnumerable<RolePermissionEntity> permissions) => new(role.Id, role.Code, role.DisplayName, role.Active,
        permissions.Where(x => x.RoleId == role.Id).Select(x => x.PermissionCode).OrderBy(x => x).ToArray());

    private async Task AuditRead(Guid actor, string traceId, string action, string type, Guid? id, CancellationToken ct)
    {
        AddAudit(actor, traceId, action, type, id, null, null);
        var auditEvent = db.ChangeTracker.Entries<AuditEventEntity>().Single(entry => entry.State == EntityState.Added);
        auditEvent.State = EntityState.Detached;
        try
        {
            await AuditWriter.AppendAsync(db, auditEvent.Entity, ct);
        }
        catch (DbException)
        {
            throw new AccessException(503, "audit_unavailable");
        }
    }

    private void AddAudit(Guid actor, string traceId, string action, string type, Guid? id, object? before, object? after)
    {
        db.Set<AuditEventEntity>().Add(new AuditEventEntity
        {
            EventId = Guid.NewGuid(), OccurredAt = Now(), ActorKind = "user", ActorId = actor.ToString(), Action = action,
            TargetType = type, TargetId = id?.ToString(), Outcome = "succeeded", TraceId = traceId,
            Before = before is null ? null : JsonSerializer.Serialize(before, JsonSerializerOptions.Web), After = after is null ? null : JsonSerializer.Serialize(after, JsonSerializerOptions.Web)
        });
    }

    private static void ValidatePage(int page, int pageSize)
    {
        if (page < 1 || pageSize is < 1 or > 100 || (long)(page - 1) * pageSize > int.MaxValue) throw new AccessException(400, "invalid_pagination");
    }
    private static void ValidatePermissions(IReadOnlyList<string> values)
    {
        if (values.Distinct().Count() != values.Count) throw new AccessException(400, "invalid_request");
        if (values.Any(value => !Permissions.Contains(value, StringComparer.Ordinal))) throw NotFound();
    }
    private static AccessException NotFound() => new(404, "not_found");
    private DateTime Now() => IdentityTime.ToDatabase(timeProvider.GetUtcNow());
}
