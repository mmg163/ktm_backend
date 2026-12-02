namespace Ktm.Directory.Application;

public interface IEmployeeRatingProvider
{
    Task<IReadOnlyDictionary<Guid, EmployeeRating>> GetRatingsAsync(
        IReadOnlyCollection<Guid> employeeIds, DateTime fromUtc, DateTime toUtc, CancellationToken cancellationToken);
}

public enum RatingDataStatus { Ok, NoData, NoPreviousData }

public sealed record EmployeeRating(decimal? Value, decimal? PreviousValue, decimal? Change,
    RatingDataStatus Status, int DaysUsed, int PreviousDaysUsed)
{
    public static EmployeeRating WithoutData { get; } = new(null, null, null, RatingDataStatus.NoData, 0, 0);
}

public interface IEmployeePresenceStatusProvider
{
    Task<EmployeePresenceStatus> GetAsync(Guid employeeId, CancellationToken cancellationToken);
}

public sealed record EmployeePresenceStatus(bool? AtWork, DateTimeOffset? UpdatedAt);
