using Microsoft.EntityFrameworkCore;
using Microsoft.EntityFrameworkCore.Metadata.Builders;

namespace Ktm.Directory.Infrastructure;

public sealed class EmployeeProfileEntity
{
    public Guid EmployeeId { get; set; }
    public DateOnly? HireDate { get; set; }
    public string? WorkEmail { get; set; }
    public string? WorkPhone { get; set; }
    public string? Workplace { get; set; }
    public Guid? SupervisorEmployeeId { get; set; }
    public string? Note { get; set; }
    public string Extra { get; set; } = "{}";
    public DateTime UpdatedAt { get; set; }
    public Guid? UpdatedBy { get; set; }
}

internal sealed class EmployeeProfileConfiguration : IEntityTypeConfiguration<EmployeeProfileEntity>
{
    public void Configure(EntityTypeBuilder<EmployeeProfileEntity> entity)
    {
        entity.ToTable("employee_profile_fields");
        entity.HasKey(item => item.EmployeeId);
        entity.Property(item => item.EmployeeId).HasColumnName("employee_id").ValueGeneratedNever();
        entity.Property(item => item.HireDate).HasColumnName("hire_date").HasColumnType("date");
        entity.Property(item => item.WorkEmail).HasColumnName("work_email");
        entity.Property(item => item.WorkPhone).HasColumnName("work_phone");
        entity.Property(item => item.Workplace).HasColumnName("workplace").HasMaxLength(200);
        entity.Property(item => item.SupervisorEmployeeId).HasColumnName("supervisor_employee_id");
        entity.Property(item => item.Note).HasColumnName("note").HasMaxLength(1000);
        entity.Property(item => item.Extra).HasColumnName("extra").HasColumnType("jsonb").HasDefaultValueSql("'{}'::jsonb");
        entity.Property(item => item.UpdatedAt).HasColumnName("updated_at").HasColumnType("timestamp without time zone");
        entity.Property(item => item.UpdatedBy).HasColumnName("updated_by");
        entity.HasOne<EmployeeEntity>().WithOne().HasForeignKey<EmployeeProfileEntity>(item => item.EmployeeId)
            .OnDelete(DeleteBehavior.NoAction);
        entity.HasOne<EmployeeEntity>().WithMany().HasForeignKey(item => item.SupervisorEmployeeId)
            .OnDelete(DeleteBehavior.NoAction);
    }
}
