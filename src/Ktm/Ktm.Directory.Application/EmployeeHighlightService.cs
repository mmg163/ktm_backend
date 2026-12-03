namespace Ktm.Directory.Application;

public sealed class EmployeeHighlightOptions
{
    public decimal PositiveMinScore { get; init; } = 90;
    public decimal NegativeMaxScore { get; init; } = 70;
    public decimal TopShare { get; init; } = 0.2m;
    public decimal BottomShare { get; init; } = 0.2m;

    public bool IsValid() =>
        PositiveMinScore is >= 0 and <= 100 && NegativeMaxScore is >= 0 and <= 100 &&
        NegativeMaxScore <= PositiveMinScore && TopShare is > 0 and <= 1 && BottomShare is > 0 and <= 1;
}

public sealed record EmployeeHighlightBoundaries(decimal? Top, decimal? Bottom);

public enum EmployeeHighlight { Positive, Negative, Warning, NoData }

public sealed class EmployeeHighlightService(EmployeeHighlightOptions options)
{
    public EmployeeHighlightBoundaries GetBoundaries(IEnumerable<EmployeeRating> cohort)
    {
        var scores = cohort
            .Where(item => item.Status != RatingDataStatus.NoData && item.Value.HasValue)
            .Select(item => item.Value!.Value)
            .Order()
            .ToArray();

        if (scores.Length == 0)
            return new EmployeeHighlightBoundaries(null, null);

        var topCount = (int)Math.Ceiling(options.TopShare * scores.Length);
        var bottomCount = (int)Math.Ceiling(options.BottomShare * scores.Length);
        return new EmployeeHighlightBoundaries(scores[^topCount], scores[bottomCount - 1]);
    }

    public EmployeeHighlight GetHighlight(EmployeeRating rating, EmployeeHighlightBoundaries boundaries)
    {
        if (rating.Status == RatingDataStatus.NoData || rating.Value is not decimal value)
            return EmployeeHighlight.NoData;

        if (value >= options.PositiveMinScore && boundaries.Top is decimal top && value >= top)
            return EmployeeHighlight.Positive;

        return value < options.NegativeMaxScore && boundaries.Bottom is decimal bottom && value <= bottom
            ? EmployeeHighlight.Negative
            : EmployeeHighlight.Warning;
    }
}
