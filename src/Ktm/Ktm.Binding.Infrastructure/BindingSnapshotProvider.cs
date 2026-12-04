using System.Data;
using Ktm.Binding.Application;
using Microsoft.EntityFrameworkCore;
using Npgsql;

namespace Ktm.Binding.Infrastructure;

public sealed class BindingSnapshotProvider(
    NpgsqlDataSource dataSource,
    TimeProvider timeProvider,
    TimeSpan cacheTtl
) : IBindingSnapshotProvider
{
    private readonly DbContextOptions<BindingDbContext> contextOptions =
        new DbContextOptionsBuilder<BindingDbContext>().UseNpgsql(dataSource).Options;
    private readonly SemaphoreSlim gate = new(1, 1);
    private DateTimeOffset expiresAt;
    private BindingSnapshot? snapshot;

    public async Task<BindingSnapshot> GetSnapshotAsync(
        bool forceRefresh,
        CancellationToken cancellationToken
    )
    {
        await gate.WaitAsync(cancellationToken);
        try
        {
            if (!forceRefresh && snapshot is not null && timeProvider.GetUtcNow() < expiresAt)
                return snapshot;

            await using var db = new BindingDbContext(contextOptions);
            await using var transaction = await db.Database.BeginTransactionAsync(
                IsolationLevel.RepeatableRead,
                cancellationToken
            );
            var identifierRows = await db.Identifiers.AsNoTracking()
                .Select(item => new { item.EmployeeId, item.Source, item.ExternalId, item.ValidFrom, item.ValidTo })
                .ToListAsync(cancellationToken);

            var ruleRows = await (
                from rule in db.Rules.AsNoTracking()
                join membership in db.RuleEmployees.AsNoTracking() on rule.RuleId equals membership.RuleId into memberships
                from membership in memberships.DefaultIfEmpty()
                orderby rule.RuleId, membership.EmployeeId
                select new
                {
                    rule.RuleId,
                    rule.Source,
                    rule.DeviceId,
                    rule.IsActive,
                    rule.ValidFrom,
                    rule.ValidTo,
                    EmployeeId = membership == null ? (Guid?)null : membership.EmployeeId
                }
            ).ToListAsync(cancellationToken);

            var employeeRows = await db.Employees.AsNoTracking()
                .Where(item => item.TabNumber != null)
                .Select(item => new { item.Id, item.TabNumber })
                .ToListAsync(cancellationToken);

            await transaction.CommitAsync(cancellationToken);
            var identifiers = identifierRows.Select(item => new BindingIdentifier(
                item.EmployeeId,
                item.Source,
                item.ExternalId,
                ToUtc(item.ValidFrom),
                item.ValidTo is { } validTo ? ToUtc(validTo) : null
            )).ToArray();
            var rules = ruleRows.GroupBy(item => new
                {
                    item.RuleId,
                    item.Source,
                    item.DeviceId,
                    item.IsActive,
                    item.ValidFrom,
                    item.ValidTo
                })
                .Select(group => new BindingDeviceRule(
                    group.Key.RuleId,
                    group.Key.Source,
                    group.Key.DeviceId,
                    group.Key.IsActive,
                    ToUtc(group.Key.ValidFrom),
                    group.Key.ValidTo is { } validTo ? ToUtc(validTo) : null,
                    group.Where(item => item.EmployeeId.HasValue)
                        .Select(item => item.EmployeeId!.Value).ToArray()
                )).ToArray();
            var employees = employeeRows.Select(item => new BindingEmployee(item.Id, item.TabNumber)).ToArray();
            snapshot = new BindingSnapshot(identifiers, rules, employees);
            expiresAt = timeProvider.GetUtcNow() + cacheTtl;
            return snapshot;
        }
        finally
        {
            gate.Release();
        }
    }

    private static DateTimeOffset ToUtc(DateTime timestamp)
    {
        return new DateTimeOffset(DateTime.SpecifyKind(timestamp, DateTimeKind.Utc));
    }
}
