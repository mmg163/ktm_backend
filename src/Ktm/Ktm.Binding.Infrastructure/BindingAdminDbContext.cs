using Microsoft.EntityFrameworkCore;

namespace Ktm.Binding.Infrastructure;

public sealed class BindingAdminDbContext(DbContextOptions<BindingAdminDbContext> options)
    : DbContext(options)
{
    public DbSet<BindingRuleEntity> Rules => Set<BindingRuleEntity>();
    public DbSet<BindingRuleEmployeeEntity> RuleEmployees => Set<BindingRuleEmployeeEntity>();
    public DbSet<CurrentBindingSummaryEntity> CurrentBindings => Set<CurrentBindingSummaryEntity>();

    protected override void OnModelCreating(ModelBuilder modelBuilder)
    {
        modelBuilder.HasDefaultSchema("ktm");
        modelBuilder.Entity<CurrentBindingSummaryEntity>(entity =>
        {
            entity.HasNoKey();
            entity.ToView("event_bindings_current");
            entity.Property(x => x.Status).HasColumnName("status");
            entity.Property(x => x.OccurredAt).HasColumnName("occurred_at")
                .HasColumnType("timestamp without time zone");
        });
        modelBuilder.Entity<BindingRuleEntity>(entity =>
        {
            entity.ToTable("binding_rules");
            entity.HasKey(x => x.RuleId);
            entity.Property(x => x.RuleId).HasColumnName("rule_id");
            entity.Property(x => x.Name).HasColumnName("name");
            entity.Property(x => x.Source).HasColumnName("source");
            entity.Property(x => x.DeviceId).HasColumnName("device_id");
            entity.Property(x => x.WorkplaceLabel).HasColumnName("workplace_label");
            entity
                .Property(x => x.ValidFrom)
                .HasColumnName("valid_from")
                .HasColumnType("timestamp without time zone");
            entity
                .Property(x => x.ValidTo)
                .HasColumnName("valid_to")
                .HasColumnType("timestamp without time zone");
            entity.Property(x => x.IsActive).HasColumnName("is_active");
            entity.Property(x => x.CreatedBy).HasColumnName("created_by");
            entity
                .Property(x => x.CreatedAt)
                .HasColumnName("created_at")
                .HasColumnType("timestamp without time zone");
            entity
                .Property(x => x.UpdatedAt)
                .HasColumnName("updated_at")
                .HasColumnType("timestamp without time zone");
        });
        modelBuilder.Entity<BindingRuleEmployeeEntity>(entity =>
        {
            entity.ToTable("binding_rule_employees");
            entity.HasKey(x => new { x.RuleId, x.EmployeeId });
            entity.Property(x => x.RuleId).HasColumnName("rule_id");
            entity.Property(x => x.EmployeeId).HasColumnName("employee_id");
        });
    }
}

public sealed class CurrentBindingSummaryEntity
{
    public string Status { get; set; } = "";
    public DateTime OccurredAt { get; set; }
}

public sealed class BindingRuleEntity
{
    public Guid RuleId { get; set; }
    public string Name { get; set; } = "";
    public string Source { get; set; } = "";
    public string DeviceId { get; set; } = "";
    public string? WorkplaceLabel { get; set; }
    public DateTime ValidFrom { get; set; }
    public DateTime? ValidTo { get; set; }
    public bool IsActive { get; set; }
    public Guid? CreatedBy { get; set; }
    public DateTime CreatedAt { get; set; }
    public DateTime UpdatedAt { get; set; }
}

public sealed class BindingRuleEmployeeEntity
{
    public Guid RuleId { get; set; }
    public Guid EmployeeId { get; set; }
}
