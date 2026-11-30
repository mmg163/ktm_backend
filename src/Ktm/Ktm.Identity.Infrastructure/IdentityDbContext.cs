using Microsoft.EntityFrameworkCore;

namespace Ktm.Identity.Infrastructure;

public sealed class IdentityDbContext(DbContextOptions<IdentityDbContext> options) : DbContext(options)
{
    internal DbSet<UserEntity> Users => Set<UserEntity>();
    internal DbSet<RefreshTokenEntity> RefreshTokens => Set<RefreshTokenEntity>();

    protected override void OnModelCreating(ModelBuilder modelBuilder)
    {
        modelBuilder.HasDefaultSchema("ktm");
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
    }
}

internal sealed class UserEntity
{
    public Guid Id { get; set; }
    public string Login { get; set; } = "";
    public string Provider { get; set; } = "";
    public string ExternalId { get; set; } = "";
    public string DisplayName { get; set; } = "";
    public string[] Groups { get; set; } = [];
    public Guid? EmployeeId { get; set; }
    public bool Active { get; set; }
    public DateTime? LastLoginAt { get; set; }
}

internal sealed class RefreshTokenEntity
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
