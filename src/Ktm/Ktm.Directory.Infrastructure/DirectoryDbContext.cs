using Microsoft.EntityFrameworkCore;

namespace Ktm.Directory.Infrastructure;

public sealed class DirectoryDbContext(DbContextOptions<DirectoryDbContext> options) : DbContext(options)
{
    public DbSet<DepartmentEntity> Departments => Set<DepartmentEntity>();
    public DbSet<EmployeeEntity> Employees => Set<EmployeeEntity>();

    protected override void OnModelCreating(ModelBuilder modelBuilder)
    {
        modelBuilder.HasDefaultSchema("ktm");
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
}
