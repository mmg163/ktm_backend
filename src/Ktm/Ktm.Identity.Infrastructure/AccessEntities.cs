using Microsoft.EntityFrameworkCore;

namespace Ktm.Identity.Infrastructure;

public sealed class AccessRoleEntity
{
    public Guid Id { get; set; }
    public string Code { get; set; } = "";
    public string DisplayName { get; set; } = "";
    public bool Active { get; set; }
    public string? Duty { get; set; }
}

public sealed class RolePermissionEntity
{
    public Guid RoleId { get; set; }
    public string PermissionCode { get; set; } = "";
}

public sealed class UserRoleAssignmentEntity
{
    public Guid Id { get; set; }
    public Guid UserId { get; set; }
    public Guid RoleId { get; set; }
    public string ScopeKind { get; set; } = "";
    public Guid? ScopeId { get; set; }
    public bool IsPrimary { get; set; }
}

public sealed class RoleConflictEntity
{
    public string FirstDuty { get; set; } = "";
    public string SecondDuty { get; set; } = "";
    public string Mode { get; set; } = "";
    public string? DecisionId { get; set; }
}

public sealed class RoleApprovalEntity
{
    public Guid UserId { get; set; }
    public string FirstDuty { get; set; } = "";
    public string SecondDuty { get; set; } = "";
    public string DecisionId { get; set; } = "";
    public DateTime? ExpiresAt { get; set; }
}

internal static class AccessModel
{
    public static void Configure(ModelBuilder model)
    {
        model.Entity<AccessRoleEntity>(entity =>
        {
            entity.ToTable("access_roles");
            entity.HasKey(x => x.Id);
            entity.Property(x => x.Id).HasColumnName("id");
            entity.Property(x => x.Code).HasColumnName("code");
            entity.Property(x => x.DisplayName).HasColumnName("display_name");
            entity.Property(x => x.Active).HasColumnName("active");
            entity.Property(x => x.Duty).HasColumnName("duty");
        });
        model.Entity<RolePermissionEntity>(entity =>
        {
            entity.ToTable("role_permissions");
            entity.HasKey(x => new { x.RoleId, x.PermissionCode });
            entity.Property(x => x.RoleId).HasColumnName("role_id");
            entity.Property(x => x.PermissionCode).HasColumnName("permission_code");
        });
        model.Entity<UserRoleAssignmentEntity>(entity =>
        {
            entity.ToTable("user_role_assignments");
            entity.HasKey(x => x.Id);
            entity.Property(x => x.Id).HasColumnName("id");
            entity.Property(x => x.UserId).HasColumnName("user_id");
            entity.Property(x => x.RoleId).HasColumnName("role_id");
            entity.Property(x => x.ScopeKind).HasColumnName("scope_kind");
            entity.Property(x => x.ScopeId).HasColumnName("scope_id");
            entity.Property(x => x.IsPrimary).HasColumnName("is_primary");
            entity.HasIndex(x => x.UserId).IsUnique().HasFilter("is_primary");
        });
        model.Entity<RoleConflictEntity>(entity =>
        {
            entity.ToTable("role_conflicts");
            entity.HasKey(x => new { x.FirstDuty, x.SecondDuty });
            entity.Property(x => x.FirstDuty).HasColumnName("first_duty");
            entity.Property(x => x.SecondDuty).HasColumnName("second_duty");
            entity.Property(x => x.Mode).HasColumnName("mode");
            entity.Property(x => x.DecisionId).HasColumnName("decision_id");
        });
        model.Entity<RoleApprovalEntity>(entity =>
        {
            entity.ToTable("role_approvals");
            entity.HasKey(x => new { x.UserId, x.FirstDuty, x.SecondDuty });
            entity.Property(x => x.UserId).HasColumnName("user_id");
            entity.Property(x => x.FirstDuty).HasColumnName("first_duty");
            entity.Property(x => x.SecondDuty).HasColumnName("second_duty");
            entity.Property(x => x.DecisionId).HasColumnName("decision_id");
            entity.Property(x => x.ExpiresAt).HasColumnName("expires_at").HasColumnType("timestamp without time zone");
        });
    }
}
