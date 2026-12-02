using System.Text.Json;
using Microsoft.EntityFrameworkCore;

namespace Ktm.Directory.Infrastructure;

public sealed class DirectoryDbContext(DbContextOptions<DirectoryDbContext> options) : DbContext(options)
{
    public DbSet<DepartmentEntity> Departments => Set<DepartmentEntity>();
    public DbSet<EmployeeEntity> Employees => Set<EmployeeEntity>();
    public DbSet<EmployeeProfileEntity> EmployeeProfiles => Set<EmployeeProfileEntity>();
    public DbSet<DepartmentSkudLinkEntity> DepartmentSkudLinks => Set<DepartmentSkudLinkEntity>();
    public DbSet<JobRoleEntity> JobRoles => Set<JobRoleEntity>();
    public DbSet<EmployeeIdentifierEntity> EmployeeIdentifiers => Set<EmployeeIdentifierEntity>();
    public DbSet<WorkScheduleEntity> WorkSchedules => Set<WorkScheduleEntity>();
    public DbSet<EmployeeScheduleEntity> EmployeeSchedules => Set<EmployeeScheduleEntity>();
    public DbSet<DirectoryImportRunEntity> ImportRuns => Set<DirectoryImportRunEntity>();

    protected override void OnModelCreating(ModelBuilder modelBuilder)
    {
        modelBuilder.HasDefaultSchema("ktm");
        modelBuilder.ApplyConfiguration(new EmployeeProfileConfiguration());
        modelBuilder.Entity<DepartmentEntity>(entity =>
        {
            entity.ToTable("departments");
            entity.HasKey(item => item.Id);
            entity.HasOne<DepartmentEntity>().WithMany().HasForeignKey(item => item.ParentId).OnDelete(DeleteBehavior.Restrict);
            entity.HasOne<EmployeeEntity>().WithMany().HasForeignKey(item => item.ManagerEmployeeId).OnDelete(DeleteBehavior.Restrict);
            entity.Property(item => item.Num).UseIdentityByDefaultColumn();
        });
        modelBuilder.Entity<EmployeeEntity>(entity =>
        {
            entity.ToTable("employees");
            entity.HasKey(item => item.Id);
            entity.HasOne<DepartmentEntity>().WithMany().HasForeignKey(item => item.DepartmentId).OnDelete(DeleteBehavior.Restrict);
            entity.HasOne<JobRoleEntity>().WithMany().HasForeignKey(item => item.JobRoleId).OnDelete(DeleteBehavior.Restrict);
            entity.Property(item => item.DisplayName).ValueGeneratedOnAddOrUpdate();
            entity.HasOne<EmployeeEntity>().WithMany().HasForeignKey(item => item.DuplicateOf)
                .OnDelete(DeleteBehavior.NoAction);
            entity.HasIndex(item => item.DuplicateOf).HasDatabaseName("ix_employees_duplicate_of")
                .HasFilter("duplicate_of IS NOT NULL");
        });
        modelBuilder.Entity<DepartmentSkudLinkEntity>(entity =>
        {
            entity.ToTable("department_skud_links");
            entity.HasKey(item => item.SkudDepartmentId);
            entity.Property(item => item.SkudDepartmentId).ValueGeneratedNever();
            entity.HasOne<DepartmentEntity>().WithMany().HasForeignKey(item => item.DepartmentId).OnDelete(DeleteBehavior.Restrict);
        });
        modelBuilder.Entity<JobRoleEntity>().ToTable("job_roles");
        modelBuilder.Entity<EmployeeIdentifierEntity>(entity =>
        {
            entity.ToTable("employee_identifiers");
            entity.HasOne<EmployeeEntity>().WithMany().HasForeignKey(item => item.EmployeeId).OnDelete(DeleteBehavior.Restrict);
        });
        modelBuilder.Entity<WorkScheduleEntity>(entity =>
        {
            entity.ToTable("work_schedules");
            entity.Property(item => item.WeeklyHours).HasPrecision(4, 1);
        });
        modelBuilder.Entity<EmployeeScheduleEntity>(entity =>
        {
            entity.ToTable("employee_schedules");
            entity.HasKey(item => new { item.EmployeeId, item.ValidFrom });
            entity.HasOne<EmployeeEntity>().WithMany().HasForeignKey(item => item.EmployeeId).OnDelete(DeleteBehavior.Restrict);
            entity.HasOne<WorkScheduleEntity>().WithMany().HasForeignKey(item => item.ScheduleId).OnDelete(DeleteBehavior.Restrict);
        });
        modelBuilder.Entity<DirectoryImportRunEntity>(entity =>
        {
            entity.ToTable("directory_import_runs");
            entity.Property(item => item.Stats).HasColumnType("jsonb");
            entity.Property(item => item.Issues).HasColumnType("jsonb");
        });

        foreach (var property in modelBuilder.Model.GetEntityTypes().SelectMany(entity => entity.GetProperties()))
        {
            property.SetColumnName(JsonNamingPolicy.SnakeCaseLower.ConvertName(property.Name));
            if (property.ClrType == typeof(DateTime) || property.ClrType == typeof(DateTime?))
                property.SetColumnType("timestamp without time zone");
        }
    }
}
