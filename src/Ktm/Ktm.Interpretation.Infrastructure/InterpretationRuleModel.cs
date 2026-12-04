using System.Text.Json;
using Microsoft.EntityFrameworkCore;

namespace Ktm.Interpretation.Infrastructure;

internal static class InterpretationRuleModel
{
    public static void Configure(ModelBuilder modelBuilder)
    {
        modelBuilder.Entity<InterpretationRuleEntity>(entity =>
        {
            entity.ToTable("interpretation_rules");
            entity.HasKey(item => item.Id);
            entity.HasIndex(item => item.Code).IsUnique();
            entity.Property(item => item.Id).ValueGeneratedNever();
        });

        modelBuilder.Entity<InterpretationRuleVersionEntity>(entity =>
        {
            entity.ToTable("interpretation_rule_versions");
            entity.HasKey(item => new { item.RuleId, item.Version });
            entity
                .HasOne<InterpretationRuleEntity>()
                .WithMany()
                .HasForeignKey(item => item.RuleId)
                .OnDelete(DeleteBehavior.Restrict);
            entity.Property(item => item.Condition).HasColumnType("jsonb");
            entity.Property(item => item.Params).HasColumnType("jsonb");
            entity.Property(item => item.ScopeDepartmentIds).HasColumnType("jsonb");
            entity.Property(item => item.ScopeRoleIds).HasColumnType("jsonb");
            entity.Property(item => item.Refs).HasColumnType("jsonb");
            entity.Property(item => item.Changes).HasColumnType("jsonb");
            entity.Property(item => item.WeightPoints).HasPrecision(5, 2);
            entity.Property(item => item.ValidFrom).HasColumnType("date");
            entity.Property(item => item.ValidTo).HasColumnType("date");
        });

        foreach (
            var property in modelBuilder
                .Model.GetEntityTypes()
                .SelectMany(entity => entity.GetProperties())
        )
        {
            property.SetColumnName(JsonNamingPolicy.SnakeCaseLower.ConvertName(property.Name));
            if (property.ClrType == typeof(DateTime) || property.ClrType == typeof(DateTime?))
                property.SetColumnType("timestamp without time zone");
        }
    }
}
