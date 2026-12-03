namespace Ktm.Identity.Application;

public sealed record LocalUser(Guid Id, string Login, string Name, string? Role, Guid? EmployeeId, bool Active,
    DateTimeOffset? LastLoginAt, bool MustChangePassword);

public sealed record LocalUserPage(IReadOnlyList<LocalUser> Items, int Total, int Page, int PageSize);

public sealed record CreatedLocalUser(LocalUser User, string? TemporaryPassword);

public sealed record CreateLocalUser(string Login, string Name, string Role, Guid? EmployeeId, string? Password);

public sealed record UpdateLocalUser(string? Name, string? Role, Guid? EmployeeId, bool HasEmployeeId, bool? Active);

public interface ILocalUsersAdministration
{
    Task<LocalUserPage> ListLocalUsersAsync(Guid actorId, string traceId, string? query, string? role, bool? active,
        int page, int pageSize, CancellationToken cancellationToken);

    Task<CreatedLocalUser> CreateLocalUserAsync(Guid actorId, string traceId, CreateLocalUser request,
        CancellationToken cancellationToken);

    Task<LocalUser> UpdateLocalUserAsync(Guid actorId, string traceId, Guid userId, UpdateLocalUser request,
        CancellationToken cancellationToken);

    Task<string> ResetLocalPasswordAsync(Guid actorId, string traceId, Guid userId, CancellationToken cancellationToken);
}
