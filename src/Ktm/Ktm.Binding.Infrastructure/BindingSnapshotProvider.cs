using System.Data;
using Ktm.Binding.Application;
using Npgsql;

namespace Ktm.Binding.Infrastructure;

public sealed class BindingSnapshotProvider(
    NpgsqlDataSource dataSource,
    TimeProvider timeProvider,
    TimeSpan cacheTtl
) : IBindingSnapshotProvider
{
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

            await using var connection = await dataSource.OpenConnectionAsync(cancellationToken);
            await using var transaction = await connection.BeginTransactionAsync(
                IsolationLevel.RepeatableRead,
                cancellationToken
            );
            var identifiers = new List<BindingIdentifier>();
            await using (
                var command = new NpgsqlCommand(
                    "SELECT employee_id, source, external_id, valid_from, valid_to FROM ktm.employee_identifiers",
                    connection,
                    transaction
                )
            )
            await using (var reader = await command.ExecuteReaderAsync(cancellationToken))
            {
                while (await reader.ReadAsync(cancellationToken))
                    identifiers.Add(
                        new BindingIdentifier(
                            reader.GetGuid(0),
                            reader.GetString(1),
                            reader.GetString(2),
                            ToUtc(reader.GetDateTime(3)),
                            reader.IsDBNull(4) ? null : ToUtc(reader.GetDateTime(4))
                        )
                    );
            }

            var rules = new List<BindingDeviceRule>();
            await using (
                var command = new NpgsqlCommand(
                    """
                    SELECT r.rule_id, r.source, r.device_id, r.is_active, r.valid_from, r.valid_to,
                           COALESCE(array_agg(e.employee_id ORDER BY e.employee_id) FILTER (WHERE e.employee_id IS NOT NULL), ARRAY[]::uuid[])
                    FROM ktm.binding_rules r LEFT JOIN ktm.binding_rule_employees e ON e.rule_id = r.rule_id
                    GROUP BY r.rule_id
                    """,
                    connection,
                    transaction
                )
            )
            await using (var reader = await command.ExecuteReaderAsync(cancellationToken))
            {
                while (await reader.ReadAsync(cancellationToken))
                    rules.Add(
                        new BindingDeviceRule(
                            reader.GetGuid(0),
                            reader.GetString(1),
                            reader.GetString(2),
                            reader.GetBoolean(3),
                            ToUtc(reader.GetDateTime(4)),
                            reader.IsDBNull(5) ? null : ToUtc(reader.GetDateTime(5)),
                            reader.GetFieldValue<Guid[]>(6)
                        )
                    );
            }

            var employees = new List<BindingEmployee>();
            await using (
                var command = new NpgsqlCommand(
                    "SELECT id, tab_number FROM ktm.employees WHERE tab_number IS NOT NULL",
                    connection,
                    transaction
                )
            )
            await using (var reader = await command.ExecuteReaderAsync(cancellationToken))
            {
                while (await reader.ReadAsync(cancellationToken))
                    employees.Add(new BindingEmployee(reader.GetGuid(0), reader.GetString(1)));
            }

            await transaction.CommitAsync(cancellationToken);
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
