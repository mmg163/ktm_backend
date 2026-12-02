using Ktm.Directory.Application;
using Xunit;

namespace Ktm.Directory.Tests;

public sealed class EmployeeHighlightTests
{
    private readonly EmployeeHighlightService service = new(new EmployeeHighlightOptions());

    [Fact]
    public void RoundsCohortQuotasUpAndIncludesScoresTiedAtBoundary()
    {
        EmployeeRating[] cohort = [Rated(98), Rated(94), Rated(94), Rated(81), Rated(66), Rated(66), Rated(55)];

        var boundaries = service.GetBoundaries(cohort);

        Assert.Equal(new EmployeeHighlightBoundaries(94, 66), boundaries);
        Assert.Equal(EmployeeHighlight.Positive, service.GetHighlight(Rated(94), boundaries));
        Assert.Equal(EmployeeHighlight.Negative, service.GetHighlight(Rated(66), boundaries));
        Assert.Equal(EmployeeHighlight.Warning, service.GetHighlight(Rated(93), boundaries));
        Assert.Equal(EmployeeHighlight.Warning, service.GetHighlight(Rated(67), boundaries));
    }

    [Fact]
    public void AppliesInclusivePositiveAndExclusiveNegativeThresholds()
    {
        var boundaries = new EmployeeHighlightBoundaries(85, 75);

        Assert.Equal(EmployeeHighlight.Positive, service.GetHighlight(Rated(90), boundaries));
        Assert.Equal(EmployeeHighlight.Warning, service.GetHighlight(Rated(89.9m), boundaries));
        Assert.Equal(EmployeeHighlight.Negative, service.GetHighlight(Rated(69.9m), boundaries));
        Assert.Equal(EmployeeHighlight.Warning, service.GetHighlight(Rated(70), boundaries));
    }

    [Fact]
    public void ExcludesNoDataAndKeepsCurrentScoreWhenPriorScoreMissing()
    {
        var absent = new EmployeeRating(100, null, null, RatingDataStatus.NoData, 0, 0);
        var noPrior = new EmployeeRating(91, null, null, RatingDataStatus.NoPreviousData, 1, 0);

        var boundaries = service.GetBoundaries([absent, EmployeeRating.WithoutData, noPrior]);

        Assert.Equal(new EmployeeHighlightBoundaries(91, 91), boundaries);
        Assert.Equal(EmployeeHighlight.NoData, service.GetHighlight(absent, boundaries));
        Assert.Equal(EmployeeHighlight.Positive, service.GetHighlight(noPrior, boundaries));
    }

    [Fact]
    public void EmptyCohortProducesNoBoundaries()
    {
        Assert.Equal(new EmployeeHighlightBoundaries(null, null), service.GetBoundaries([]));
        Assert.Equal(EmployeeHighlight.Warning, service.GetHighlight(Rated(95), new EmployeeHighlightBoundaries(null, null)));
    }

    [Fact]
    public void ConfigurationRequiresOrderedScoreThresholdsAndPositiveShares()
    {
        Assert.True(new EmployeeHighlightOptions().IsValid());
        Assert.False(new EmployeeHighlightOptions { TopShare = 0 }.IsValid());
        Assert.False(new EmployeeHighlightOptions { BottomShare = 1.01m }.IsValid());
        Assert.False(new EmployeeHighlightOptions { PositiveMinScore = 69 }.IsValid());
        Assert.False(new EmployeeHighlightOptions { NegativeMaxScore = -1 }.IsValid());
    }

    private static EmployeeRating Rated(decimal score) => new(score, score, 0, RatingDataStatus.Ok, 1, 1);
}
