using Ktm.Shared;
using Microsoft.AspNetCore.Mvc;

namespace Ktm.Api.Access;

/// <summary>Фильтры, сортировка и период поиска сотрудников.</summary>
public sealed record EmployeeSearchRequest
{
    [FromQuery(Name = "q")]
    public string? Query { get; init; }

    [FromQuery(Name = "departmentIds")]
    public Guid[]? DepartmentIds { get; init; }

    [FromQuery(Name = "jobRoleId")]
    public Guid? JobRoleId { get; init; }

    [FromQuery(Name = "category")]
    public string? Category { get; init; }

    [FromQuery(Name = "period")]
    public string? Period { get; init; }

    [FromQuery(Name = "dateFrom")]
    public string? DateFrom { get; init; }

    [FromQuery(Name = "dateTo")]
    public string? DateTo { get; init; }

    [FromQuery(Name = "sort")]
    public string? Sort { get; init; }

    [FromQuery(Name = "order")]
    public string? Order { get; init; }

    [FromQuery(Name = "page")]
    public int? Page { get; init; }

    [FromQuery(Name = "pageSize")]
    public int? PageSize { get; init; }

    [FromQuery(Name = "all")]
    public bool? All { get; init; }

    [FromQuery(Name = "pilotOnly")]
    public bool? PilotOnly { get; init; }

    public bool TryValidate(TimeProvider timeProvider, out EmployeeSearchCriteria? criteria,
        out Dictionary<string, string[]> errors)
    {
        errors = new Dictionary<string, string[]>();
        criteria = null;

        var query = Query?.Trim();
        if (query is { Length: < 2 })
            errors["q"] = ["Поисковая строка должна содержать не менее двух символов."];
        if (DepartmentIds?.Contains(Guid.Empty) == true)
            errors["departmentIds"] = ["Идентификаторы подразделений должны быть непустыми UUID."];
        if (JobRoleId == Guid.Empty)
            errors["jobRoleId"] = ["Идентификатор должностной роли должен быть непустым UUID."];

        var category = Category ?? "active";
        var sort = Sort ?? "fullName";
        var order = Order ?? "asc";
        if (category is not ("all" or "active" or "archived"))
            errors["category"] = ["Допустимы all, active и archived."];
        if (sort is not ("fullName" or "department" or "jobRole" or "rating" or "ratingChange"))
            errors["sort"] = ["Неизвестный параметр сортировки."];
        if (order is not ("asc" or "desc"))
            errors["order"] = ["Допустимы asc и desc."];

        var page = Page ?? 1;
        var pageSize = PageSize ?? 20;
        if (page < 1)
            errors["page"] = ["Номер страницы должен быть положительным."];
        if (pageSize is < 1 or > 200)
            errors["pageSize"] = ["Допустимый размер страницы от 1 до 200."];
        if (All != true && page >= 1 && pageSize is >= 1 and <= 200 && (page - 1L) * pageSize > int.MaxValue)
            errors["page"] = ["Номер страницы слишком велик для выбранного размера страницы."];

        if (!RatingPeriod.TryParse(Period, DateFrom, DateTo, timeProvider, out var period, out var periodErrors))
        {
            foreach (var error in periodErrors)
                errors.Add(error.Key, error.Value);
        }
        if (errors.Count != 0)
            return false;

        criteria = new EmployeeSearchCriteria(query, DepartmentIds?.Distinct().ToArray() ?? [], JobRoleId,
            category, period!, sort, order == "desc", page, pageSize, All == true, PilotOnly == true);
        return true;
    }
}

public sealed record EmployeeSearchCriteria(
    string? Query, IReadOnlyList<Guid> DepartmentIds, Guid? JobRoleId, string Category,
    RatingPeriod Period, string Sort, bool Descending, int Page, int PageSize, bool All, bool PilotOnly)
{
    public const int AllLimit = 1000;
}
