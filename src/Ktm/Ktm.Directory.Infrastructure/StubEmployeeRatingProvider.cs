using System.Buffers.Binary;
using System.Security.Cryptography;
using Ktm.Directory.Application;

namespace Ktm.Directory.Infrastructure;

public sealed class StubEmployeeRatingProvider(bool deterministic) : IEmployeeRatingProvider
{
    public Task<IReadOnlyDictionary<Guid, EmployeeRating>> GetRatingsAsync(
        IReadOnlyCollection<Guid> employeeIds, DateTime fromUtc, DateTime toUtc, CancellationToken cancellationToken)
    {
        var ratings = new Dictionary<Guid, EmployeeRating>(employeeIds.Count);
        foreach (var employeeId in employeeIds)
        {
            cancellationToken.ThrowIfCancellationRequested();
            ratings[employeeId] = deterministic && fromUtc < toUtc
                ? CreateRating(employeeId)
                : EmployeeRating.WithoutData;
        }

        return Task.FromResult<IReadOnlyDictionary<Guid, EmployeeRating>>(ratings);
    }

    private static EmployeeRating CreateRating(Guid employeeId)
    {
        Span<byte> id = stackalloc byte[16];
        employeeId.TryWriteBytes(id);
        Span<byte> hash = stackalloc byte[32];
        SHA256.HashData(id, hash);
        var score = 55m + BinaryPrimitives.ReadUInt16LittleEndian(hash) % 46;
        var previousScore = 55m + BinaryPrimitives.ReadUInt16LittleEndian(hash[2..]) % 46;
        return new EmployeeRating(score, previousScore, score - previousScore, RatingDataStatus.Ok, 1, 1);
    }
}

public sealed class StubEmployeePresenceStatusProvider : IEmployeePresenceStatusProvider
{
    public Task<EmployeePresenceStatus> GetAsync(Guid employeeId, CancellationToken cancellationToken)
    {
        cancellationToken.ThrowIfCancellationRequested();
        return Task.FromResult(new EmployeePresenceStatus(null, null));
    }
}
