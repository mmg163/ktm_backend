using Microsoft.EntityFrameworkCore;

namespace Ktm.Identity.Infrastructure;

public sealed class IdentityDbContext(DbContextOptions<IdentityDbContext> options) : DbContext(options)
{
    public DbSet<UserEntity> Users => Set<UserEntity>();
    public DbSet<RefreshTokenEntity> RefreshTokens => Set<RefreshTokenEntity>();
    public DbSet<LocalCredentialEntity> LocalCredentials => Set<LocalCredentialEntity>();
    public DbSet<AccessRoleEntity> AccessRoles => Set<AccessRoleEntity>();
    public DbSet<RolePermissionEntity> RolePermissions => Set<RolePermissionEntity>();
    public DbSet<UserRoleAssignmentEntity> UserRoleAssignments => Set<UserRoleAssignmentEntity>();
    public DbSet<RoleConflictEntity> RoleConflicts => Set<RoleConflictEntity>();
    public DbSet<RoleApprovalEntity> RoleApprovals => Set<RoleApprovalEntity>();

    protected override void OnModelCreating(ModelBuilder modelBuilder)
    {
        modelBuilder.HasDefaultSchema("ktm");
        AccessModel.Configure(modelBuilder);
        AuditModel.Configure(modelBuilder);
        modelBuilder.Entity<UserEntity>(entity =>
        {
            entity.ToTable("users");
            entity.HasKey(user => user.Id);
            entity.Property(user => user.Id).HasColumnName("id");
            entity.Property(user => user.Login).HasColumnName("login");
            entity.Property(user => user.Provider).HasColumnName("provider");
            entity.Property(user => user.ExternalId).HasColumnName("external_id");
            entity.Property(user => user.DisplayName).HasColumnName("display_name");
            entity.Property(user => user.Groups).HasColumnName("groups");
            entity.Property(user => user.EmployeeId).HasColumnName("employee_id");
            entity.Property(user => user.Active).HasColumnName("active");
            entity.Property(user => user.CredentialVersion).HasColumnName("credential_version");
            entity.Property(user => user.LastLoginAt).HasColumnName("last_login_at").HasColumnType("timestamp without time zone");
            entity.HasIndex(user => new { user.Provider, user.ExternalId }).IsUnique();
            entity.HasIndex(user => new { user.Provider, user.Login }).IsUnique();
        });

        modelBuilder.Entity<RefreshTokenEntity>(entity =>
        {
            entity.ToTable("refresh_tokens");
            entity.HasKey(token => token.Id);
            entity.Property(token => token.Id).HasColumnName("id");
            entity.Property(token => token.UserId).HasColumnName("user_id");
            entity.Property(token => token.FamilyId).HasColumnName("family_id");
            entity.Property(token => token.TokenHash).HasColumnName("token_hash");
            entity.Property(token => token.CreatedAt).HasColumnName("created_at").HasColumnType("timestamp without time zone");
            entity.Property(token => token.ExpiresAt).HasColumnName("expires_at").HasColumnType("timestamp without time zone");
            entity.Property(token => token.RevokedAt).HasColumnName("revoked_at").HasColumnType("timestamp without time zone");
            entity.Property(token => token.ReplacedById).HasColumnName("replaced_by_id");
            entity.HasIndex(token => token.TokenHash).IsUnique();
            entity.HasIndex(token => token.FamilyId);
        });

        modelBuilder.Entity<LocalCredentialEntity>(entity =>
        {
            entity.ToTable("local_credentials");
            entity.HasKey(c => c.UserId);
            entity.HasOne<UserEntity>().WithOne().HasForeignKey<LocalCredentialEntity>(c => c.UserId).OnDelete(DeleteBehavior.Cascade);
            entity.Property(c => c.UserId).HasColumnName("user_id");
            entity.Property(c => c.PasswordHash).HasColumnName("password_hash");
            entity.Property(c => c.Salt).HasColumnName("salt");
            entity.Property(c => c.Iterations).HasColumnName("iterations");
            entity.Property(c => c.MemorySize).HasColumnName("memory_size");
            entity.Property(c => c.Parallelism).HasColumnName("parallelism");
            entity.Property(c => c.MustChange).HasColumnName("must_change");
            entity.Property(c => c.FailedAttempts).HasColumnName("failed_attempts");
            entity.Property(c => c.LockedUntil).HasColumnName("locked_until").HasColumnType("timestamp without time zone");
            entity.Property(c => c.PasswordChangedAt).HasColumnName("password_changed_at").HasColumnType("timestamp without time zone");
        });
    }
}

public sealed class UserEntity
{
    public Guid Id { get; set; }
    public string Login { get; set; } = "";
    public string Provider { get; set; } = "";
    public string ExternalId { get; set; } = "";
    public string DisplayName { get; set; } = "";
    public string[] Groups { get; set; } = [];
    public Guid? EmployeeId { get; set; }
    public bool Active { get; set; }
    public long CredentialVersion { get; set; }
    public DateTime? LastLoginAt { get; set; }
}

public sealed class RefreshTokenEntity
{
    public Guid Id { get; set; }
    public Guid UserId { get; set; }
    public Guid FamilyId { get; set; }
    public byte[] TokenHash { get; set; } = [];
    public DateTime CreatedAt { get; set; }
    public DateTime ExpiresAt { get; set; }
    public DateTime? RevokedAt { get; set; }
    public Guid? ReplacedById { get; set; }
}

public sealed class LocalCredentialEntity
{
    public Guid UserId { get; set; }
    public byte[] PasswordHash { get; set; } = [];
    public byte[] Salt { get; set; } = [];
    public int Iterations { get; set; }
    public int MemorySize { get; set; }
    public int Parallelism { get; set; }
    public bool MustChange { get; set; }
    public int FailedAttempts { get; set; }
    public DateTime? LockedUntil { get; set; }
    public DateTime PasswordChangedAt { get; set; }
}
