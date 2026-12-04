using Microsoft.EntityFrameworkCore;

namespace Ktm.Binding.Infrastructure;

public sealed class BindingDbContext(DbContextOptions<BindingDbContext> options)
    : DbContext(options)
{
    internal DbSet<BindingSnapshotIdentifier> Identifiers => Set<BindingSnapshotIdentifier>();
    internal DbSet<BindingSnapshotRule> Rules => Set<BindingSnapshotRule>();
    internal DbSet<BindingSnapshotRuleEmployee> RuleEmployees => Set<BindingSnapshotRuleEmployee>();
    internal DbSet<BindingSnapshotEmployee> Employees => Set<BindingSnapshotEmployee>();

    protected override void OnModelCreating(ModelBuilder modelBuilder)
    {
        modelBuilder.HasDefaultSchema("ktm");
        modelBuilder.Entity<BindingSnapshotIdentifier>(entity =>
        {
            entity.ToTable("employee_identifiers");
            entity.HasKey(item => item.Id);
            entity.Property(item => item.Id).HasColumnName("id");
            entity.Property(item => item.EmployeeId).HasColumnName("employee_id");
            entity.Property(item => item.Source).HasColumnName("source");
            entity.Property(item => item.ExternalId).HasColumnName("external_id");
            entity.Property(item => item.ValidFrom).HasColumnName("valid_from").HasColumnType("timestamp without time zone");
            entity.Property(item => item.ValidTo).HasColumnName("valid_to").HasColumnType("timestamp without time zone");
        });
        modelBuilder.Entity<BindingSnapshotRule>(entity =>
        {
            entity.ToTable("binding_rules");
            entity.HasKey(item => item.RuleId);
            entity.Property(item => item.RuleId).HasColumnName("rule_id");
            entity.Property(item => item.Source).HasColumnName("source");
            entity.Property(item => item.DeviceId).HasColumnName("device_id");
            entity.Property(item => item.IsActive).HasColumnName("is_active");
            entity.Property(item => item.ValidFrom).HasColumnName("valid_from").HasColumnType("timestamp without time zone");
            entity.Property(item => item.ValidTo).HasColumnName("valid_to").HasColumnType("timestamp without time zone");
        });
        modelBuilder.Entity<BindingSnapshotRuleEmployee>(entity =>
        {
            entity.ToTable("binding_rule_employees");
            entity.HasKey(item => new { item.RuleId, item.EmployeeId });
            entity.Property(item => item.RuleId).HasColumnName("rule_id");
            entity.Property(item => item.EmployeeId).HasColumnName("employee_id");
        });
        modelBuilder.Entity<BindingSnapshotEmployee>(entity =>
        {
            entity.ToTable("employees");
            entity.HasKey(item => item.Id);
            entity.Property(item => item.Id).HasColumnName("id");
            entity.Property(item => item.TabNumber).HasColumnName("tab_number");
        });
    }
}

internal sealed class BindingSnapshotIdentifier
{
    public Guid Id { get; set; }
    public Guid EmployeeId { get; set; }
    public string Source { get; set; } = "";
    public string ExternalId { get; set; } = "";
    public DateTime ValidFrom { get; set; }
    public DateTime? ValidTo { get; set; }
}

internal sealed class BindingSnapshotRule
{
    public Guid RuleId { get; set; }
    public string Source { get; set; } = "";
    public string DeviceId { get; set; } = "";
    public bool IsActive { get; set; }
    public DateTime ValidFrom { get; set; }
    public DateTime? ValidTo { get; set; }
}

internal sealed class BindingSnapshotRuleEmployee
{
    public Guid RuleId { get; set; }
    public Guid EmployeeId { get; set; }
}

internal sealed class BindingSnapshotEmployee
{
    public Guid Id { get; set; }
    public string? TabNumber { get; set; }
}
