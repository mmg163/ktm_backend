using Ktm.Directory.Application;
using Ktm.Shared;
using Microsoft.Extensions.Caching.Memory;

namespace Ktm.Api.Access;

internal sealed class EmployeeSearchRatingService(
    IEmployeeRatingProvider provider, EmployeeHighlightService highlights, IMemoryCache cache)
{
    public async Task<EmployeeSearchRatings> GetAsync(
        RatingPeriod period,
        IReadOnlyCollection<Guid> employeeIds,
        Func<CancellationToken, Task<IReadOnlyCollection<Guid>>> loadCohort,
        CancellationToken cancellationToken)
    {
        if (employeeIds.Count == 0)
            return new EmployeeSearchRatings(new Dictionary<Guid, EmployeeRating>(), new EmployeeHighlightBoundaries(null, null));

        try
        {
            var from = period.From.UtcDateTime;
            var to = period.To.UtcDateTime;
            var ratings = await provider.GetRatingsAsync(employeeIds, from, to, cancellationToken);
            var boundaries = await cache.GetOrCreateAsync(new CohortKey(from, to), async entry =>
            {
                entry.AbsoluteExpirationRelativeToNow = TimeSpan.FromSeconds(60);
                var cohort = await loadCohort(cancellationToken);
                if (cohort.Count == 0)
                    return new EmployeeHighlightBoundaries(null, null);

                var cohortRatings = await provider.GetRatingsAsync(cohort, from, to, cancellationToken);
                return highlights.GetBoundaries(cohortRatings.Values);
            });
            return new EmployeeSearchRatings(ratings, boundaries);
        }
        catch (EmployeeRatingUnavailableException)
        {
            return new EmployeeSearchRatings(new Dictionary<Guid, EmployeeRating>(), null);
        }
    }

    private sealed record CohortKey(DateTime From, DateTime To);
}

internal sealed record EmployeeSearchRatings(
    IReadOnlyDictionary<Guid, EmployeeRating> Ratings, EmployeeHighlightBoundaries? Boundaries)
{
    public bool SourceUnavailable => Boundaries is null;

    public EmployeeRating Get(Guid employeeId) => Ratings.GetValueOrDefault(employeeId, EmployeeRating.WithoutData);

    public EmployeeRatingResponse? GetResponse(Guid employeeId, EmployeeHighlightService highlights)
    {
        if (Boundaries is null)
            return null;

        var rating = Get(employeeId);
        return EmployeeRatingResponse.From(rating, highlights.GetHighlight(rating, Boundaries));
    }
}
