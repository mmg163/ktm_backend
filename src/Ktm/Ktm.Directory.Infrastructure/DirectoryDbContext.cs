using Microsoft.EntityFrameworkCore;

namespace Ktm.Directory.Infrastructure;

public sealed class DirectoryDbContext(DbContextOptions<DirectoryDbContext> options) : DbContext(options)
{
    public DbSet<DepartmentEntity> Departments => Set<DepartmentEntity>();
    public DbSet<EmployeeEntity> Employees => Set<EmployeeEntity>();
    public DbSet<EmployeeProfileEntity> EmployeeProfiles => Set<EmployeeProfileEntity>();

    protected override void OnModelCreating(ModelBuilder modelBuilder)
    {
        modelBuilder.HasDefaultSchema("ktm");
        modelBuilder.ApplyConfiguration(new EmployeeProfileConfiguration());
        modelBuilder.Entity<DepartmentEntity>(entity =>
        {
            entity.ToTable("departments");
            entity.HasKey(item => item.Id);
            entity.Property(item => item.Id).HasColumnName("id");
            entity.Property(item => item.ParentId).HasColumnName("parent_id");
            entity.Property(item => item.Name).HasColumnName("name");
            entity.HasIndex(item => item.ParentId);
        });
        modelBuilder.Entity<EmployeeEntity>(entity =>
        {
            entity.ToTable("employees");
            entity.HasKey(item => item.Id);
            entity.Property(item => item.Id).HasColumnName("id");
            entity.Property(item => item.DepartmentId).HasColumnName("department_id");
            entity.Property(item => item.DisplayName).HasColumnName("display_name");
            entity.Property(item => item.DuplicateOf).HasColumnName("duplicate_of");
            entity.Property(item => item.ArchiveReason).HasColumnName("archive_reason");
            entity.HasOne<EmployeeEntity>().WithMany().HasForeignKey(item => item.DuplicateOf)
                .OnDelete(DeleteBehavior.NoAction);
            entity.HasIndex(item => item.DuplicateOf).HasDatabaseName("ix_employees_duplicate_of")
                .HasFilter("duplicate_of IS NOT NULL");
            entity.HasIndex(item => new { item.DepartmentId, item.Id });
        });
    }
}

public sealed class DepartmentEntity
{
    public Guid Id { get; set; }
    public Guid? ParentId { get; set; }
    public string Name { get; set; } = "";
}

public sealed class EmployeeEntity
{
    public Guid Id { get; set; }
    public Guid DepartmentId { get; set; }
    public string DisplayName { get; set; } = "";
    public Guid? DuplicateOf { get; set; }
    public string? ArchiveReason { get; set; }
}
