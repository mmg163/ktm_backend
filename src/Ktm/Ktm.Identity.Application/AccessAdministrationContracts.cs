using System.Text.Json.Serialization;

namespace Ktm.Identity.Application;

public sealed record AccessScope(string Kind, [property: JsonIgnore(Condition = JsonIgnoreCondition.WhenWritingNull)] Guid? Id = null);
public sealed record AccessGrant(string PermissionCode, string ScopeKind, Guid? ScopeId);
public sealed record RoleAssignment(Guid RoleId, AccessScope Scope);
public sealed record AdminUser(Guid Id, string Login, string Provider, string DisplayName, bool Active,
    Guid? EmployeeId, IReadOnlyList<RoleAssignment> Assignments, DateTime? LastLoginAt);
public sealed record AdminRole(Guid Id, string Code, string DisplayName, bool Active, IReadOnlyList<string> PermissionCodes);
public sealed record PermissionItem(string Code, string DisplayName);
public sealed record AdminPage<T>(IReadOnlyList<T> Items, int Page, int PageSize);
public sealed record CreateUserRequest(string Login, string DisplayName, string Password, string? Provider = null);
public sealed record CreateRoleRequest(string Code, string DisplayName, IReadOnlyList<string> PermissionCodes);

public sealed class AccessException(int status, string code, IReadOnlyList<string>? conflictingRoles = null) : Exception(code)
{
    public int Status { get; } = status;
    public string Code { get; } = code;
    public IReadOnlyList<string>? ConflictingRoles { get; } = conflictingRoles;
}

public interface IEffectiveAccessReader
{
    Task<IReadOnlyList<AccessGrant>> GetGrantsAsync(Guid userId, CancellationToken cancellationToken);
}

public interface IAccessAdministration
{
    Task<AdminPage<AdminUser>> ListUsersAsync(Guid actorId, string traceId, int page, int pageSize, CancellationToken cancellationToken);
    Task<AdminUser> GetUserAsync(Guid actorId, string traceId, Guid userId, CancellationToken cancellationToken);
    Task<AdminUser> CreateUserAsync(Guid actorId, string traceId, CreateUserRequest request, CancellationToken cancellationToken);
    Task<AdminUser> DeactivateUserAsync(Guid actorId, string traceId, Guid userId, CancellationToken cancellationToken);
    Task<AdminUser> ReplaceAssignmentsAsync(Guid actorId, string traceId, Guid userId, IReadOnlyList<RoleAssignment> assignments, CancellationToken cancellationToken);
    Task<AdminUser> SetEmployeeAsync(Guid actorId, string traceId, Guid userId, Guid? employeeId, CancellationToken cancellationToken);
    Task ResetPasswordAsync(Guid actorId, string traceId, Guid userId, string newPassword, CancellationToken cancellationToken);
    Task<AdminPage<AdminRole>> ListRolesAsync(Guid actorId, string traceId, int page, int pageSize, CancellationToken cancellationToken);
    Task<AdminRole> GetRoleAsync(Guid actorId, string traceId, Guid roleId, CancellationToken cancellationToken);
    Task<AdminRole> CreateRoleAsync(Guid actorId, string traceId, CreateRoleRequest request, CancellationToken cancellationToken);
    Task<AdminRole> DeactivateRoleAsync(Guid actorId, string traceId, Guid roleId, CancellationToken cancellationToken);
    Task<AdminRole> ReplacePermissionsAsync(Guid actorId, string traceId, Guid roleId, IReadOnlyList<string> permissionCodes, CancellationToken cancellationToken);
    Task<IReadOnlyList<PermissionItem>> ListPermissionsAsync(Guid actorId, string traceId, CancellationToken cancellationToken);
}
