using System.Security.Cryptography;
using Ktm.Identity.Application;
using Microsoft.EntityFrameworkCore;

namespace Ktm.Identity.Infrastructure;

public sealed partial class AccessAdministrationService
{
    public async Task<LocalUserPage> ListLocalUsersAsync(Guid actorId, string traceId, string? query, string? role,
        bool? active, int page, int pageSize, CancellationToken cancellationToken)
    {
        ValidatePage(page, pageSize);
        if (query?.Length > 200) throw new AccessException(400, "invalid_search");
        var roleId = role is null ? (Guid?)null : ParsePrimaryRole(role);
        await AuthorizePrimaryAdmin(actorId, AdminRead, cancellationToken);

        var users = QueryLocalUsers();
        if (query is { Length: > 0 })
        {
            var escaped = query.Replace("\\", "\\\\", StringComparison.Ordinal)
                .Replace("%", "\\%", StringComparison.Ordinal).Replace("_", "\\_", StringComparison.Ordinal);
            var pattern = $"%{escaped}%";
            users = users.Where(value => EF.Functions.ILike(value.Login, pattern, "\\") ||
                EF.Functions.ILike(value.Name, pattern, "\\"));
        }
        if (roleId.HasValue) users = users.Where(value => value.RoleId == roleId);
        if (active.HasValue) users = users.Where(value => value.Active == active.Value);

        var total = await users.CountAsync(cancellationToken);
        var rows = await users.OrderBy(value => value.Login).ThenBy(value => value.Id)
            .Skip((page - 1) * pageSize).Take(pageSize).ToArrayAsync(cancellationToken);
        await AuditRead(actorId, traceId, "user.list", "user", null, cancellationToken);
        return new(rows.Select(MapLocalUser).ToArray(), total, page, pageSize);
    }

    public async Task<CreatedLocalUser> CreateLocalUserAsync(Guid actorId, string traceId, CreateLocalUser request,
        CancellationToken cancellationToken)
    {
        if (string.IsNullOrWhiteSpace(request.Login) || request.Login.Length > 200 ||
            string.IsNullOrWhiteSpace(request.Name) || request.Name.Length > 200)
            throw new AccessException(400, "invalid_request");
        var roleId = ParsePrimaryRole(request.Role);
        var temporaryPassword = request.Password is null ? GenerateTemporaryPassword(request.Login) : null;
        var password = request.Password ?? temporaryPassword!;
        if (!localOptions.Value.IsValidPassword(request.Login, password))
            throw new AccessException(400, "invalid_password");
        await AuthorizePrimaryAdmin(actorId, UserManage, cancellationToken);
        var hash = passwordHasher.Hash(password);

        await using var tx = await Start(cancellationToken);
        await AuthorizePrimaryAdmin(actorId, UserManage, cancellationToken);
        var actorGrants = await access.GetGrantsAsync(actorId, cancellationToken);
        await CheckPrimaryRoleActive(roleId, cancellationToken);
        if (await LocalUsers.WithLogin(db, request.Login).AnyAsync(cancellationToken))
            throw new AccessException(409, "user_already_exists");
        await ValidateEmployeeLink(request.EmployeeId, null, cancellationToken);

        var id = Guid.NewGuid();
        db.Users.Add(new UserEntity
        {
            Id = id, Login = request.Login, DisplayName = request.Name, Provider = "local",
            ExternalId = id.ToString(), EmployeeId = request.EmployeeId, Active = true
        });
        db.LocalCredentials.Add(new LocalCredentialEntity
        {
            UserId = id, PasswordHash = hash, PasswordChangedAt = Now(),
            MustChange = temporaryPassword is not null
        });
        await db.SaveChangesAsync(cancellationToken);
        db.UserRoleAssignments.Add(NewPrimaryAssignment(id, roleId));
        await db.SaveChangesAsync(cancellationToken);
        await EnsureConflictFree(id, cancellationToken);
        await EnsureCovered(actorGrants, await access.GetGrantsAsync(id, cancellationToken), cancellationToken);

        var created = await ReadLocalUser(id, cancellationToken);
        AddAudit(actorId, traceId, "user.create", "user", id, null, created);
        await Commit(tx, cancellationToken);
        return new(created, temporaryPassword);
    }

    public async Task<LocalUser> UpdateLocalUserAsync(Guid actorId, string traceId, Guid userId,
        UpdateLocalUser request, CancellationToken cancellationToken)
    {
        if (request.Name is not null && (string.IsNullOrWhiteSpace(request.Name) || request.Name.Length > 200))
            throw new AccessException(400, "invalid_request");
        var requestedRole = request.Role is null ? (Guid?)null : ParsePrimaryRole(request.Role);
        await using var tx = await Start(cancellationToken);
        await AuthorizePrimaryAdmin(actorId, UserManage, cancellationToken);
        await LockUser(userId, cancellationToken);
        var user = await FindLocalUserForUpdate(userId, cancellationToken);
        var before = await ReadLocalUser(userId, cancellationToken);
        var previousAssignment = await db.UserRoleAssignments.SingleOrDefaultAsync(
            value => value.UserId == userId && value.IsPrimary, cancellationToken);
        var roleChanged = requestedRole.HasValue && requestedRole != previousAssignment?.RoleId;
        var deactivated = user.Active && request.Active is false;
        if (actorId == userId && (deactivated || roleChanged))
            throw new AccessException(409, deactivated ? "self_deactivation" : "self_demotion");
        var actorGrants = await access.GetGrantsAsync(actorId, cancellationToken);
        var previousGrants = await access.GetGrantsAsync(userId, cancellationToken);
        if (request.HasEmployeeId)
        {
            await ValidateEmployeeLink(request.EmployeeId, userId, cancellationToken);
            user.EmployeeId = request.EmployeeId;
        }
        if (request.Name is not null) user.DisplayName = request.Name;
        if (request.Active.HasValue) user.Active = request.Active.Value;

        if (roleChanged)
        {
            var roleId = requestedRole!.Value;
            await CheckPrimaryRoleActive(roleId, cancellationToken);
            if (previousAssignment is not null)
            {
                db.UserRoleAssignments.Remove(previousAssignment);
                await db.SaveChangesAsync(cancellationToken);
            }
            var assignment = await db.UserRoleAssignments.SingleOrDefaultAsync(value =>
                value.UserId == userId && value.RoleId == roleId && value.ScopeKind == "global", cancellationToken);
            if (assignment is null) db.UserRoleAssignments.Add(NewPrimaryAssignment(userId, roleId));
            else assignment.IsPrimary = true;
        }

        await db.SaveChangesAsync(cancellationToken);
        await EnsureConflictFree(userId, cancellationToken);
        var added = (await access.GetGrantsAsync(userId, cancellationToken)).Except(previousGrants);
        await EnsureCovered(actorGrants, added, cancellationToken);
        if (roleChanged || deactivated)
        {
            await EnsureLastAdmin(cancellationToken);
            await EnsureLastPrimaryAdmin(cancellationToken);
            await RevokeUserRefreshTokens(userId, cancellationToken);
        }

        var after = await ReadLocalUser(userId, cancellationToken);
        var action = deactivated ? "user.deactivate" : roleChanged ? "user.role_change" : "user.update";
        AddAudit(actorId, traceId, action, "user", userId, before, after);
        await Commit(tx, cancellationToken);
        return after;
    }

    public async Task<string> ResetLocalPasswordAsync(Guid actorId, string traceId, Guid userId,
        CancellationToken cancellationToken)
    {
        await using var tx = await Start(cancellationToken);
        await AuthorizePrimaryAdmin(actorId, PasswordReset, cancellationToken);
        await LockUser(userId, cancellationToken);
        var user = await FindLocalUserForUpdate(userId, cancellationToken);
        await EnsureCovered(await access.GetGrantsAsync(actorId, cancellationToken),
            await access.GetGrantsAsync(userId, cancellationToken), cancellationToken);
        var credentials = await db.LocalCredentials.SingleOrDefaultAsync(value => value.UserId == userId,
            cancellationToken) ?? throw NotFound();
        var temporaryPassword = GenerateTemporaryPassword(user.Login);
        var now = Now();
        var before = new { user.CredentialVersion, credentials.MustChange, credentials.PasswordChangedAt };
        credentials.PasswordHash = passwordHasher.Hash(temporaryPassword);
        credentials.MustChange = true;
        credentials.LockedUntil = null;
        credentials.FailedAttempts = 0;
        credentials.PasswordChangedAt = now;
        user.CredentialVersion++;
        await RevokeUserRefreshTokens(userId, cancellationToken);
        AddAudit(actorId, traceId, "user.reset_password", "user", userId, before,
            new { user.CredentialVersion, credentials.MustChange, credentials.PasswordChangedAt });
        await Commit(tx, cancellationToken);
        return temporaryPassword;
    }

    private Task EnsureLastPrimaryAdmin(CancellationToken ct) => EnsureLastAdmin(ct, requirePrimary: true);

    private Task<bool> HasPrimaryAdminRole(Guid userId, CancellationToken ct) =>
        db.UserRoleAssignments.AnyAsync(value => value.UserId == userId && value.IsPrimary &&
            value.RoleId == IdentityRoles.AdminId &&
            db.AccessRoles.Any(role => role.Id == IdentityRoles.AdminId && role.Active), ct);

    private async Task AuthorizePrimaryAdmin(Guid actorId, string permission, CancellationToken ct)
    {
        await Authorize(actorId, permission, ct);
        if (!await HasPrimaryAdminRole(actorId, ct))
            throw new AccessException(403, "forbidden");
    }

    private Task<int> RevokeUserRefreshTokens(Guid userId, CancellationToken ct)
    {
        var now = Now();
        return db.RefreshTokens.Where(value => value.UserId == userId && value.RevokedAt == null)
            .ExecuteUpdateAsync(set => set.SetProperty(value => value.RevokedAt, now), ct);
    }

    private async Task ValidateEmployeeLink(Guid? employeeId, Guid? userId, CancellationToken ct)
    {
        if (!employeeId.HasValue) return;
        var exists = await db.Database.SqlQuery<bool>($"""
            SELECT EXISTS (SELECT 1 FROM ktm.employees WHERE id = {employeeId.Value}) AS "Value"
            """).SingleAsync(ct);
        if (!exists || await db.Users.AnyAsync(value => value.EmployeeId == employeeId && value.Id != userId, ct))
            throw new AccessException(400, "invalid_employee_id");
    }

    private async Task<UserEntity> FindLocalUserForUpdate(Guid userId, CancellationToken ct) =>
        await db.Users.SingleOrDefaultAsync(value => value.Id == userId && value.Provider == "local", ct)
        ?? throw NotFound();

    private async Task CheckPrimaryRoleActive(Guid id, CancellationToken ct)
    {
        if (!await db.AccessRoles.AnyAsync(value => value.Id == id && value.Active, ct))
            throw new AccessException(400, "inactive_role");
    }

    private static Guid ParsePrimaryRole(string? role) => role switch
    {
        "admin" => IdentityRoles.AdminId,
        "employee" => IdentityRoles.EmployeeId,
        "executive" => IdentityRoles.ExecutiveId,
        "hr" => IdentityRoles.HrId,
        "manager" => IdentityRoles.ManagerId,
        _ => throw new AccessException(400, "invalid_role")
    };

    private static UserRoleAssignmentEntity NewPrimaryAssignment(Guid userId, Guid roleId) => new()
    {
        Id = Guid.NewGuid(), UserId = userId, RoleId = roleId, ScopeKind = "global", IsPrimary = true
    };

    private string GenerateTemporaryPassword(string login)
    {
        var length = Math.Max(24, localOptions.Value.MinPasswordLength);
        string password;
        do
        {
            password = Convert.ToBase64String(RandomNumberGenerator.GetBytes((length * 3 + 3) / 4))
                .Replace('+', '-').Replace('/', '_')[..length];
        } while (!localOptions.Value.IsValidPassword(login, password));
        return password;
    }

    private IQueryable<LocalUserRow> QueryLocalUsers()
    {
        var primaryRoles = from assignment in db.UserRoleAssignments.AsNoTracking()
                           join role in db.AccessRoles.AsNoTracking() on assignment.RoleId equals role.Id
                           where assignment.IsPrimary && role.Active
                           select new { assignment.UserId, RoleId = (Guid?)assignment.RoleId };
        return from user in db.Users.AsNoTracking()
               where user.Provider == "local"
               join role in primaryRoles on user.Id equals role.UserId into roles
               from role in roles.DefaultIfEmpty()
               join credential in db.LocalCredentials.AsNoTracking() on user.Id equals credential.UserId into credentials
               from credential in credentials.DefaultIfEmpty()
               select new LocalUserRow
               {
                   Id = user.Id, Login = user.Login, Name = user.DisplayName, RoleId = role.RoleId,
                   EmployeeId = user.EmployeeId, Active = user.Active, LastLoginAt = user.LastLoginAt,
                   MustChangePassword = credential != null && credential.MustChange
               };
    }

    private async Task<LocalUser> ReadLocalUser(Guid id, CancellationToken ct) =>
        MapLocalUser(await QueryLocalUsers().Where(value => value.Id == id).SingleOrDefaultAsync(ct) ?? throw NotFound());

    private static LocalUser MapLocalUser(LocalUserRow row) =>
        new(row.Id, row.Login, row.Name, IdentityRoles.FromPrimaryAssignment(row.RoleId),
            row.EmployeeId, row.Active,
            row.LastLoginAt is { } time ? IdentityTime.FromDatabase(time) : null, row.MustChangePassword);

    private sealed class LocalUserRow
    {
        public Guid Id { get; init; }
        public required string Login { get; init; }
        public required string Name { get; init; }
        public Guid? RoleId { get; init; }
        public Guid? EmployeeId { get; init; }
        public bool Active { get; init; }
        public DateTime? LastLoginAt { get; init; }
        public bool MustChangePassword { get; init; }
    }
}
