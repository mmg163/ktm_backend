using Ktm.Directory.Application;
using Microsoft.EntityFrameworkCore;

namespace Ktm.Directory.Infrastructure;

internal sealed class EmployeeIdentifierService(DirectoryDbContext db, TimeProvider time) : IEmployeeIdentifierService
{
    public async Task<Guid> AssignAsync(Guid employeeId, string source, string externalId, DateTimeOffset at, CancellationToken cancellationToken)
    {
        var normalized = DirectoryNormalization.ExternalId(externalId);
        if (!DirectoryNormalization.IsIdentifierSource(source) || string.IsNullOrEmpty(normalized))
            throw new ArgumentException("A supported source and a non-empty external identifier are required.");

        var validFrom = DirectoryTransactions.ToDatabaseTime(at);
        await using var transaction = db.Database.CurrentTransaction is null
            ? await db.Database.BeginTransactionAsync(cancellationToken)
            : null;
        await DirectoryTransactions.AcquireAsync(db, DirectoryTransactions.IdentifiersLock, cancellationToken);

        var existing = await db.EmployeeIdentifiers
            .Where(item => item.Source == source && item.ExternalId == normalized && (item.ValidTo == null || item.ValidTo > validFrom))
            .OrderBy(item => item.ValidFrom)
            .Select(item => new { item.Id, item.EmployeeId, item.ValidFrom, item.ValidTo })
            .FirstOrDefaultAsync(cancellationToken);
        if (existing is not null && (existing.EmployeeId != employeeId || existing.ValidTo is not null || existing.ValidFrom > validFrom))
            throw new IdentifierAlreadyAssignedException(existing.EmployeeId);

        if (existing is not null)
            return existing.Id;

        var id = Guid.NewGuid();
        var createdAt = DirectoryTransactions.ToDatabaseTime(time.GetUtcNow());

        // Execute inside the caller's transaction without flushing its tracked entities.
        await db.Database.ExecuteSqlInterpolatedAsync($"""
            INSERT INTO ktm.employee_identifiers(id, employee_id, source, external_id, valid_from, created_at)
            VALUES ({id}, {employeeId}, {source}, {normalized}, {DirectoryTransactions.Timestamp(validFrom)}, {DirectoryTransactions.Timestamp(createdAt)})
            """, cancellationToken);
        if (transaction is not null)
            await transaction.CommitAsync(cancellationToken);
        return id;
    }

    public async Task<bool> CloseAsync(Guid employeeId, Guid identifierId, DateTimeOffset at, CancellationToken cancellationToken)
    {
        var validTo = DirectoryTransactions.ToDatabaseTime(at);
        await using var transaction = db.Database.CurrentTransaction is null
            ? await db.Database.BeginTransactionAsync(cancellationToken)
            : null;
        await DirectoryTransactions.AcquireAsync(db, DirectoryTransactions.IdentifiersLock, cancellationToken);

        var identifier = db.EmployeeIdentifiers.Where(item => item.Id == identifierId && item.EmployeeId == employeeId);
        var existing = await identifier.Select(item => new { item.ValidFrom, item.ValidTo }).SingleOrDefaultAsync(cancellationToken);
        if (existing is null || existing.ValidTo is not null)
            return false;
        if (validTo < existing.ValidFrom)
            throw new ArgumentOutOfRangeException(nameof(at), "The closing time precedes the identifier assignment.");

        await identifier.ExecuteUpdateAsync(update => update.SetProperty(item => item.ValidTo, validTo), cancellationToken);
        if (transaction is not null)
            await transaction.CommitAsync(cancellationToken);
        return true;
    }
}
