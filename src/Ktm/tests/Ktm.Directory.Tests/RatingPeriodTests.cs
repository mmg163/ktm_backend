using Ktm.Shared;
using Microsoft.Extensions.Time.Testing;
using Xunit;

namespace Ktm.Directory.Tests;

public sealed class RatingPeriodTests
{
    private static readonly DateTimeOffset Now = new(2026, 12, 2, 12, 0, 0, TimeSpan.Zero);

    [Theory]
    [InlineData(null, 7)]
    [InlineData("24h", 1)]
    [InlineData("7d", 7)]
    [InlineData("30d", 30)]
    [InlineData("90d", 90)]
    public void PresetUsesUtcClockAndTwoAdjacentIntervals(string? preset, int days)
    {
        Assert.True(RatingPeriod.TryParse(preset, null, null, new FakeTimeProvider(Now), out var value, out var errors));

        Assert.NotNull(value);
        Assert.Empty(errors);
        Assert.Equal(Now, value.To);
        Assert.Equal(Now.AddDays(-days), value.From);
        Assert.Equal(value.From, value.PreviousTo);
        Assert.Equal(Now.AddDays(-2 * days), value.PreviousFrom);
        Assert.Equal(TimeSpan.Zero, value.From.Offset);
    }

    [Fact]
    public void CustomConvertsOffsetsAndPreservesTimePrecision()
    {
        Assert.True(RatingPeriod.TryParse("custom", "2026-12-01T04:00:01.1234567+04:00", "2026-12-01T23:59:59Z",
            new FakeTimeProvider(Now), out var value, out _));

        Assert.NotNull(value);
        Assert.Equal(new DateTimeOffset(2026, 12, 1, 0, 0, 1, TimeSpan.Zero).AddTicks(1234567), value.From);
        Assert.Equal(new DateTimeOffset(2026, 12, 1, 23, 59, 59, TimeSpan.Zero), value.To);
        Assert.Equal(TimeSpan.Zero, value.From.Offset);
        Assert.Equal(value.From, value.PreviousTo);
        Assert.Equal(value.To - value.From, value.PreviousTo - value.PreviousFrom);
    }

    [Theory]
    [InlineData(0, true)]
    [InlineData(365, true)]
    [InlineData(366, false)]
    [InlineData(-1, false)]
    public void CustomValidatesDurationIncludingEndpoints(int days, bool expectedValid)
    {
        Assert.Equal(expectedValid, RatingPeriod.TryParse("custom", Now.AddDays(-days).ToString("O"), Now.ToString("O"),
            new FakeTimeProvider(Now.AddDays(1)), out var value, out var errors));

        Assert.Equal(expectedValid, value is not null);
        if (expectedValid)
        {
            Assert.Empty(errors);
            Assert.Equal(TimeSpan.FromDays(days), value!.To - value.From);
        }
        else
        {
            Assert.Contains("dateTo", errors.Keys);
        }
    }

    [Fact]
    public void CustomReportsMissingOffsetAndFutureBoundaryTogether()
    {
        Assert.False(RatingPeriod.TryParse("custom", "2026-12-01T00:00:00", Now.AddTicks(1).ToString("O"),
            new FakeTimeProvider(Now), out var value, out var errors));

        Assert.Null(value);
        Assert.Equal(["dateFrom", "dateTo"], errors.Keys);
    }

    [Fact]
    public void CustomReportsAbsentBounds()
    {
        Assert.False(RatingPeriod.TryParse("custom", null, null, new FakeTimeProvider(Now), out _, out var errors));

        Assert.Equal(["dateFrom", "dateTo"], errors.Keys);
    }

    [Fact]
    public void CustomRejectsWhenPreviousIntervalWouldUnderflow()
    {
        Assert.False(RatingPeriod.TryParse("custom", "0001-01-01T00:00:00Z", "0001-01-02T00:00:00Z",
            new FakeTimeProvider(Now), out _, out var errors));

        Assert.Contains("dateFrom", errors.Keys);
    }

    [Fact]
    public void UnknownPresetReturnsPeriodFieldError()
    {
        Assert.False(RatingPeriod.TryParse("1h", null, null, new FakeTimeProvider(Now), out _, out var errors));

        Assert.Contains("period", errors.Keys);
    }
}
