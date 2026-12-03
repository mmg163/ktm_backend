using System.Text.Json;
using Ktm.Api.Access;
using Ktm.Directory.Application;
using Ktm.Shared;
using Xunit;

namespace Ktm.Api.IntegrationTests;

public sealed class EmployeeSearchContractTests
{
    [Fact]
    public void QueryUsesDefaultPaginationCategorySortAndSevenDays()
    {
        Assert.True(new EmployeeSearchRequest().TryValidate(TimeProvider.System, out var query, out var errors));

        Assert.NotNull(query);
        Assert.Empty(errors);
        Assert.Equal(1, query.Page);
        Assert.Equal(20, query.PageSize);
        Assert.Equal("active", query.Category);
        Assert.Equal("fullName", query.Sort);
        Assert.False(query.Descending);
        Assert.False(query.All);
        Assert.False(query.PilotOnly);
        Assert.Equal(TimeSpan.FromDays(7), query.Period.To - query.Period.From);
    }

    [Fact]
    public void QueryPreservesFiltersAndDeduplicatesDepartmentIds()
    {
        var department = Guid.NewGuid();
        var jobRole = Guid.NewGuid();
        var request = new EmployeeSearchRequest
        {
            Query = "  СКУД  ",
            DepartmentIds = [department, department],
            JobRoleId = jobRole,
            Page = 2,
            PageSize = 200,
            Category = "archived",
            Sort = "ratingChange",
            Order = "desc",
            All = true,
            PilotOnly = true
        };

        Assert.True(request.TryValidate(TimeProvider.System, out var query, out _));

        Assert.NotNull(query);
        Assert.Equal("СКУД", query.Query);
        Assert.Equal([department], query.DepartmentIds);
        Assert.Equal(jobRole, query.JobRoleId);
        Assert.Equal("archived", query.Category);
        Assert.Equal("ratingChange", query.Sort);
        Assert.True(query.Descending);
        Assert.True(query.All);
        Assert.True(query.PilotOnly);
    }

    [Fact]
    public void QueryReportsUnknownFiltersInvalidPageAndMissingPeriodBounds()
    {
        var request = new EmployeeSearchRequest
        {
            Query = " X ",
            DepartmentIds = [Guid.Empty],
            JobRoleId = Guid.Empty,
            Page = 0,
            PageSize = 201,
            Category = "retired",
            Sort = "age",
            Order = "up",
            Period = "custom"
        };

        Assert.False(request.TryValidate(TimeProvider.System, out _, out var errors));

        Assert.Equal(new[] { "category", "dateFrom", "dateTo", "departmentIds", "jobRoleId", "order", "page", "pageSize", "q", "sort" },
            errors.Keys.Order(StringComparer.Ordinal));
    }

    [Fact]
    public void QueryRejectsOffsetBeyondIntRangeWhenPaged()
    {
        var request = new EmployeeSearchRequest { Page = int.MaxValue, PageSize = 2 };

        Assert.False(request.TryValidate(TimeProvider.System, out _, out var errors));
        Assert.Contains("page", errors.Keys);
        Assert.True((request with { All = true }).TryValidate(TimeProvider.System, out _, out _));
    }

    [Fact]
    public void ResponseSerializesUtcBoundariesWithZ()
    {
        Assert.True(RatingPeriod.TryParse("custom", "2026-12-01T04:00:00+04:00", "2026-12-01T05:00:00+04:00",
            TimeProvider.System, out var period, out _));
        var response = EmployeeRatingPeriodResponse.FromPeriod(period!);

        using var json = JsonDocument.Parse(JsonSerializer.Serialize(response, JsonSerializerOptions.Web));

        Assert.Equal("2026-12-01T00:00:00Z", json.RootElement.GetProperty("from").GetString());
        Assert.Equal("2026-12-01T01:00:00Z", json.RootElement.GetProperty("to").GetString());
        Assert.Equal("2026-12-01T00:00:00Z", json.RootElement.GetProperty("previousTo").GetString());
    }

    [Fact]
    public void RatingResponseUsesNullForMissingScoresAndSnakeCaseCodes()
    {
        var absent = EmployeeRatingResponse.From(EmployeeRating.WithoutData, EmployeeHighlight.Negative);
        var noPrior = EmployeeRatingResponse.From(
            new EmployeeRating(91, null, null, RatingDataStatus.NoPreviousData, 3, 0), EmployeeHighlight.Positive);

        Assert.Equal(new EmployeeRatingResponse(null, null, null, "no_data", 0, "no_data"), absent);
        Assert.Equal(new EmployeeRatingResponse(91, null, null, "no_previous_data", 3, "positive"), noPrior);
    }
}
