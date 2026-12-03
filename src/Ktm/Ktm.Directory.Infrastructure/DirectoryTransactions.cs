using Microsoft.EntityFrameworkCore;
using Npgsql;
using NpgsqlTypes;

namespace Ktm.Directory.Infrastructure;

public static class DirectoryTransactions
{
    internal static readonly long OrganizationLock = 0x4B544D4449520001;
    internal static readonly long IdentifiersLock = 0x4B544D4449520002;

    public static Task AcquireIdentifierWriteLockAsync(DirectoryDbContext db, CancellationToken cancellationToken) =>
        AcquireAsync(db, IdentifiersLock, cancellationToken);

    internal static Task AcquireAsync(DirectoryDbContext db, long key, CancellationToken cancellationToken) =>
        db.Database.ExecuteSqlInterpolatedAsync($"SELECT pg_advisory_xact_lock({key})", cancellationToken);

    internal static NpgsqlParameter Timestamp(DateTime value) => new() { NpgsqlDbType = NpgsqlDbType.Timestamp, Value = value };

    internal static DateTime ToDatabaseTime(DateTimeOffset value) =>
        DateTime.SpecifyKind(value.UtcDateTime, DateTimeKind.Unspecified);
}
