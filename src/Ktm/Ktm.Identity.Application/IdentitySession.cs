namespace Ktm.Identity.Application;

public sealed record IdentitySessionState(bool Active, long CredentialVersion, bool MustChangePassword, string? Role,
    Guid? EmployeeId = null);

public interface IIdentitySessionReader
{
    Task<IdentitySessionState?> FindAsync(Guid userId, CancellationToken cancellationToken);
}

public static class IdentityRoles
{
    public const string Admin = "admin";
    public const string Executive = "executive";
    public const string Manager = "manager";
    public const string Hr = "hr";
    public const string Employee = "employee";

    public static string? FromPrimaryAssignment(Guid? roleId) => roleId switch
    {
        var id when id == AdminId => Admin,
        var id when id == ExecutiveId => Executive,
        var id when id == ManagerId => Manager,
        var id when id == HrId => Hr,
        var id when id == EmployeeId => Employee,
        _ => null
    };

    public static readonly Guid AdminId = new("1e8533ba-2f4d-40e0-8b47-000000000001");
    public static readonly Guid ExecutiveId = new("1e8533ba-2f4d-40e0-8b47-000000000002");
    public static readonly Guid ManagerId = new("1e8533ba-2f4d-40e0-8b47-000000000004");
    public static readonly Guid HrId = new("1e8533ba-2f4d-40e0-8b47-000000000005");
    public static readonly Guid EmployeeId = new("1e8533ba-2f4d-40e0-8b47-000000000007");
}
