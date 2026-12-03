using Ktm.Api.Access;
using Ktm.Directory.Application;
using Ktm.Shared;
using Microsoft.Extensions.Caching.Memory;
using Xunit;

namespace Ktm.Api.IntegrationTests;

public sealed class EmployeeSearchRatingTests
{
    private static readonly Guid Employee = new("cea5fcc8-8333-4354-8d55-7dca93720206");
    private static readonly Guid Outside = new("f70bcd4f-be7d-431a-b197-a73d8a547a50");
    private static readonly Guid SecondPage = new("aebb49d3-cae3-464d-b8ea-9735c1a6aeb2");

    [Fact]
    public async Task CachedGlobalBoundariesKeepHighlightStableAcrossScopedSelections()
    {
        using var cache = new MemoryCache(new MemoryCacheOptions());
        var provider = new TestProvider(new Dictionary<Guid, EmployeeRating>
        {
            [Employee] = Rated(91),
            [Outside] = Rated(99),
            [SecondPage] = Rated(60)
        });
        var highlights = new EmployeeHighlightService(new EmployeeHighlightOptions());
        var service = new EmployeeSearchRatingService(provider, highlights, cache);
        var period = GetPeriod();
        var cohortLoads = 0;

        Task<IReadOnlyCollection<Guid>> Load(CancellationToken token)
        {
            cohortLoads++;
            return Task.FromResult<IReadOnlyCollection<Guid>>([Employee, Outside, SecondPage]);
        }

        var first = await service.GetAsync(period, [Employee], Load, default);
        var second = await service.GetAsync(period, [Employee, SecondPage], Load, default);

        Assert.Equal(1, cohortLoads);
        Assert.Equal(3, provider.Calls);
        Assert.Equal("warning", first.GetResponse(Employee, highlights)?.Highlight);
        Assert.Equal("warning", second.GetResponse(Employee, highlights)?.Highlight);
        Assert.Equal("negative", second.GetResponse(SecondPage, highlights)?.Highlight);
        Assert.DoesNotContain(Outside, first.Ratings.Keys);
    }

    [Fact]
    public async Task UnavailableSourceSuppressesRatingsWithoutConvertingScoresToZero()
    {
        using var cache = new MemoryCache(new MemoryCacheOptions());
        var highlights = new EmployeeHighlightService(new EmployeeHighlightOptions());
        var service = new EmployeeSearchRatingService(new TestProvider(null), highlights, cache);

        var result = await service.GetAsync(GetPeriod(), [Employee], _ => throw new InvalidOperationException(), default);

        Assert.True(result.SourceUnavailable);
        Assert.Null(result.GetResponse(Employee, highlights));
    }

    [Fact]
    public async Task RequestCancellationIsPropagatedByTheRatingService()
    {
        using var cache = new MemoryCache(new MemoryCacheOptions());
        using var cancelled = new CancellationTokenSource();
        await cancelled.CancelAsync();
        var highlights = new EmployeeHighlightService(new EmployeeHighlightOptions());
        var service = new EmployeeSearchRatingService(new TestProvider(new Dictionary<Guid, EmployeeRating>()), highlights, cache);

        await Assert.ThrowsAnyAsync<OperationCanceledException>(() =>
            service.GetAsync(GetPeriod(), [Employee], _ => throw new InvalidOperationException(), cancelled.Token));
    }

    private static RatingPeriod GetPeriod()
    {
        Assert.True(RatingPeriod.TryParse("custom", "2020-01-01T00:00:00Z", "2020-01-02T00:00:00Z",
            TimeProvider.System, out var period, out _));
        return Assert.IsType<RatingPeriod>(period);
    }

    private static EmployeeRating Rated(decimal score) => new(score, null, null, RatingDataStatus.NoPreviousData, 1, 0);

    private sealed class TestProvider(IReadOnlyDictionary<Guid, EmployeeRating>? values) : IEmployeeRatingProvider
    {
        public int Calls { get; private set; }

        public Task<IReadOnlyDictionary<Guid, EmployeeRating>> GetRatingsAsync(
            IReadOnlyCollection<Guid> employeeIds, DateTime fromUtc, DateTime toUtc, CancellationToken cancellationToken)
        {
            cancellationToken.ThrowIfCancellationRequested();
            Calls++;
            if (values is null)
                throw new EmployeeRatingUnavailableException();
            return Task.FromResult<IReadOnlyDictionary<Guid, EmployeeRating>>(
                values.Where(item => employeeIds.Contains(item.Key)).ToDictionary());
        }
    }
}
