using System.Globalization;
using System.Text.RegularExpressions;

namespace Ktm.Shared;

/// <summary>Текущий и предыдущий полуоткрытые интервалы для сравнения рейтинга.</summary>
public sealed partial record RatingPeriod
{
    private RatingPeriod(DateTimeOffset from, DateTimeOffset to)
    {
        From = from;
        To = to;
        PreviousFrom = from - (to - from);
    }

    public DateTimeOffset From { get; }
    public DateTimeOffset To { get; }
    public DateTimeOffset PreviousFrom { get; }
    public DateTimeOffset PreviousTo => From;

    public static bool TryParse(
        string? period,
        string? dateFrom,
        string? dateTo,
        TimeProvider timeProvider,
        out RatingPeriod? value,
        out IReadOnlyDictionary<string, string[]> errors)
    {
        var problems = new Dictionary<string, string[]>();
        errors = problems;
        value = null;
        var now = timeProvider.GetUtcNow().ToUniversalTime();

        if (period != "custom")
        {
            var duration = period switch
            {
                "24h" => TimeSpan.FromDays(1),
                null or "7d" => TimeSpan.FromDays(7),
                "30d" => TimeSpan.FromDays(30),
                "90d" => TimeSpan.FromDays(90),
                _ => TimeSpan.Zero
            };

            if (duration == TimeSpan.Zero)
            {
                problems["period"] = ["Допустимые значения: 24h, 7d, 30d, 90d, custom."];
                return false;
            }

            value = new RatingPeriod(now - duration, now);
            return true;
        }

        ValidateBoundary(dateFrom, "dateFrom", now, problems, out var from);
        ValidateBoundary(dateTo, "dateTo", now, problems, out var to);
        if (problems.Count != 0)
            return false;

        var length = to - from;
        if (length < TimeSpan.Zero)
            problems["dateTo"] = ["Конец периода не может предшествовать началу."];
        else if (length > TimeSpan.FromDays(365))
            problems["dateTo"] = ["Период не может быть дольше 365 суток."];
        else if (from - DateTimeOffset.MinValue < length)
            problems["dateFrom"] = ["Предыдущий период выходит за допустимые границы даты."];
        else
            value = new RatingPeriod(from, to);

        return value is not null;
    }

    private static void ValidateBoundary(
        string? text, string field, DateTimeOffset now, Dictionary<string, string[]> problems, out DateTimeOffset value)
    {
        value = default;
        if (text is null || !IsoDateTime().IsMatch(text) ||
            !DateTimeOffset.TryParse(text, CultureInfo.InvariantCulture, DateTimeStyles.AdjustToUniversal, out value))
        {
            problems[field] = ["Требуется дата и время ISO 8601 со смещением или Z."];
        }
        else if (value > now)
        {
            problems[field] = ["Дата не может быть в будущем."];
        }
    }

    [GeneratedRegex(@"^\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2}(?:\.\d{1,7})?(?:Z|[+-]\d{2}:\d{2})\z", RegexOptions.CultureInvariant)]
    private static partial Regex IsoDateTime();
}
