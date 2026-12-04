using Microsoft.EntityFrameworkCore;

namespace Ktm.Interpretation.Infrastructure;

public sealed class InterpretationDbContext(DbContextOptions<InterpretationDbContext> options)
    : DbContext(options)
{
    public DbSet<InterpretationRuleEntity> Rules => Set<InterpretationRuleEntity>();
    public DbSet<InterpretationRuleVersionEntity> RuleVersions =>
        Set<InterpretationRuleVersionEntity>();

    protected override void OnModelCreating(ModelBuilder modelBuilder)
    {
        modelBuilder.HasDefaultSchema("ktm");
        InterpretationRuleModel.Configure(modelBuilder);
    }
}
