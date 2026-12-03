using Ktm.Directory.Application;
using Ktm.Directory.Infrastructure;
using Xunit;

namespace Ktm.Directory.Tests;

public sealed class EmployeeRatingProviderTests
{
    private static readonly DateTime To = new(2026, 12, 2, 12, 0, 0, DateTimeKind.Utc);
    private static readonly Guid Employee = new("43b30790-fd8f-4799-b481-080d8f37fb48");
    private static readonly Guid SecondEmployee = new("7774d59d-bbe8-415e-918a-4b1abd86d73f");

    [Fact]
    public async Task DeterministicStubUsesEmployeeIdAndProducesConsistentChange()
    {
        var provider = new StubEmployeeRatingProvider(deterministic: true);
        var first = await provider.GetRatingsAsync([Employee, SecondEmployee], To.AddDays(-7), To, default);
        var second = await provider.GetRatingsAsync([SecondEmployee, Employee], To.AddDays(-30), To, default);

        Assert.Equal(first[Employee], second[Employee]);
        Assert.Equal(first[SecondEmployee], second[SecondEmployee]);
        Assert.NotEqual(first[Employee], first[SecondEmployee]);
        Assert.Equal(RatingDataStatus.Ok, first[Employee].Status);
        Assert.InRange(first[Employee].Value!.Value, 55m, 100m);
        Assert.InRange(first[Employee].PreviousValue!.Value, 55m, 100m);
        Assert.Equal(first[Employee].Value - first[Employee].PreviousValue, first[Employee].Change);
    }

    [Fact]
    public async Task NoneModeAndZeroDurationReturnNoDataPerEmployee()
    {
        var none = await new StubEmployeeRatingProvider(deterministic: false).GetRatingsAsync([Employee], To.AddDays(-1), To, default);
        var empty = await new StubEmployeeRatingProvider(deterministic: true).GetRatingsAsync([Employee], To, To, default);

        Assert.Equal(EmployeeRating.WithoutData, none[Employee]);
        Assert.Equal(EmployeeRating.WithoutData, empty[Employee]);
    }

    [Fact]
    public async Task PresenceStubReportsUnknownWithoutTimestamp()
    {
        var status = await new StubEmployeePresenceStatusProvider().GetAsync(Employee, default);

        Assert.Null(status.AtWork);
        Assert.Null(status.UpdatedAt);
    }
}
