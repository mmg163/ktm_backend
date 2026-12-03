using System.Text.Json.Serialization;
using Ktm.Directory.Application;
using Ktm.Shared;

namespace Ktm.Api.Access;

/// <summary>Краткая ссылка на справочную запись.</summary>
public sealed record EmployeeNamedEntity(Guid Id, string Name);

/// <summary>Подразделение и цепочка от корня оргструктуры.</summary>
public sealed record EmployeeDepartmentResponse(Guid Id, string Name, IReadOnlyList<EmployeeNamedEntity> Path, string PathText)
{
    public static EmployeeDepartmentResponse From(Guid id, string name, IReadOnlyList<EmployeeNamedEntity> path) =>
        new(id, name, path, string.Join("\\", path.Select(item => item.Name)));
}

/// <summary>Дата и время границ двух сопоставимых периодов рейтинга в UTC.</summary>
public sealed record EmployeeRatingPeriodResponse(DateTime From, DateTime To, DateTime PreviousFrom, DateTime PreviousTo)
{
    public static EmployeeRatingPeriodResponse FromPeriod(RatingPeriod period) =>
        new(period.From.UtcDateTime, period.To.UtcDateTime, period.PreviousFrom.UtcDateTime, period.PreviousTo.UtcDateTime);
}

/// <summary>Сводка рейтинга и код подсветки для строки поиска.</summary>
public sealed record EmployeeRatingResponse(decimal? Value, decimal? PreviousValue, decimal? Change,
    string DataStatus, int DaysUsed, string Highlight)
{
    public static EmployeeRatingResponse From(EmployeeRating rating, EmployeeHighlight highlight)
    {
        if (rating.Status == RatingDataStatus.NoData)
            return new EmployeeRatingResponse(null, null, null, "no_data", 0, "no_data");

        var code = highlight switch
        {
            EmployeeHighlight.Positive => "positive",
            EmployeeHighlight.Negative => "negative",
            EmployeeHighlight.Warning => "warning",
            EmployeeHighlight.NoData => "no_data",
            _ => throw new ArgumentOutOfRangeException(nameof(highlight))
        };

        return rating.Status switch
        {
            RatingDataStatus.Ok => new EmployeeRatingResponse(rating.Value, rating.PreviousValue, rating.Change, "ok", rating.DaysUsed, code),
            RatingDataStatus.NoPreviousData => new EmployeeRatingResponse(rating.Value, null, null, "no_previous_data", rating.DaysUsed, code),
            _ => throw new ArgumentOutOfRangeException(nameof(rating))
        };
    }
}

/// <summary>Строка поисковой выдачи со справочными полями и рейтингом.</summary>
public sealed record EmployeeSearchItemResponse(Guid Id, string FullName, string? TabNumber,
    EmployeeDepartmentResponse? Department, EmployeeNamedEntity? JobRole, string? PositionTitle,
    string EmploymentStatus, bool IsPilot, bool HasThinClient, EmployeeRatingResponse? Rating);

/// <summary>Страница сотрудников и границы расчёта рейтинга.</summary>
public sealed record EmployeeSearchResponse(IReadOnlyList<EmployeeSearchItemResponse> Items, int Total, int Page,
    int PageSize, int TotalPages, EmployeeRatingPeriodResponse Period,
    [property: JsonIgnore(Condition = JsonIgnoreCondition.WhenWritingNull)] string? RatingSource = null);

/// <summary>Текущая индикация статуса сотрудника.</summary>
public sealed record EmployeeStatusResponse(string Code, string Label, DateTime? UpdatedAt, string? Source)
{
    public static EmployeeStatusResponse From(EmployeeStatus status) =>
        new(status.Code, status.Label, status.UpdatedAt?.UtcDateTime, status.Source);
}

/// <summary>Назначенный график работы.</summary>
public sealed record EmployeeScheduleResponse(Guid Id, string Name, string Kind);

/// <summary>Доступность трансляции камеры для карточки.</summary>
public sealed record EmployeeCameraResponse(bool Available,
    [property: JsonIgnore(Condition = JsonIgnoreCondition.WhenWritingNull)] string? StreamUrl = null,
    [property: JsonIgnore(Condition = JsonIgnoreCondition.WhenWritingDefault)] bool SourceUnavailable = false);

/// <summary>Кадровая анкета со служебным комментарием при наличии права.</summary>
public sealed record EmployeeProfileResponse(DateOnly? HireDate, string? WorkEmail, string? WorkPhone, string? Workplace,
    Guid? SupervisorEmployeeId, IReadOnlyDictionary<string, string> Extra,
    [property: JsonIgnore(Condition = JsonIgnoreCondition.WhenWritingNull)] string? Note = null);

/// <summary>Связанный пользователь системы.</summary>
public sealed record EmployeeLinkedUserResponse(Guid Id, string Login, bool Active);

/// <summary>Внешний идентификатор и интервал его действия в UTC.</summary>
public sealed record EmployeeIdentifierResponse(Guid Id, string Source, string ExternalId, DateTime ValidFrom, DateTime? ValidTo);

/// <summary>Карточка сотрудника, ограниченная правами запрашивающего пользователя.</summary>
public sealed record EmployeeCardResponse(Guid Id, string FullName, string LastName, string FirstName,
    string? MiddleName, string? TabNumber, string? PositionTitle, EmployeeDepartmentResponse? Department,
    EmployeeNamedEntity? JobRole, string EmploymentStatus, bool IsPilot, string ClientType,
    EmployeeStatusResponse Status, EmployeeScheduleResponse? Schedule, EmployeeCameraResponse Camera,
    EmployeeProfileResponse Profile, EmployeeProfileCompleteness ProfileCompleteness,
    DateTime CreatedAt, DateTime UpdatedAt,
    [property: JsonIgnore(Condition = JsonIgnoreCondition.WhenWritingNull)] IReadOnlyList<EmployeeIdentifierResponse>? Identifiers = null,
    [property: JsonIgnore(Condition = JsonIgnoreCondition.WhenWritingNull)] EmployeeLinkedUserResponse? LinkedUser = null,
    [property: JsonIgnore(Condition = JsonIgnoreCondition.WhenWritingNull)] IReadOnlyList<string>? Warnings = null);

/// <summary>Краткая информация о сотруднике при подтверждении возможного дубля.</summary>
public sealed record EmployeeDuplicateCandidate(Guid Id, string FullName, string? TabNumber,
    EmployeeDepartmentResponse? Department, bool IsPilot);

/// <summary>Одна запись в списке возможных дублей.</summary>
public sealed record EmployeeDuplicateItem(Guid Id, string FullName, string? TabNumber, EmployeeDepartmentResponse? Department,
    string Source, bool HasSkudIdentifier, DateTime? LastSkudEventAt, string Status, bool SuggestedPrimary);

/// <summary>Записи с совпадающим нормализованным именем.</summary>
public sealed record EmployeeDuplicateGroup(string Key, IReadOnlyList<EmployeeDuplicateItem> Employees);

/// <summary>Группы возможных дубликатов сотрудников.</summary>
public sealed record EmployeeDuplicateGroupsResponse(IReadOnlyList<EmployeeDuplicateGroup> Groups);
