using System.Linq.Expressions;
using Ktm.Directory.Application;
using Ktm.Directory.Infrastructure;
using Ktm.Shared;
using Microsoft.EntityFrameworkCore;

namespace Ktm.Api.Access;

internal interface IEmployeeSearchService
{
    Task<EmployeeSearchResponse?> SearchAsync(EmployeeSearchCriteria criteria, IAccessScope scope, CancellationToken cancellationToken);
}

internal sealed class EmployeeSearchService(
    DirectoryDbContext directory, EmployeeSearchRatingService ratings, EmployeeHighlightService highlights) : IEmployeeSearchService
{
    public async Task<EmployeeSearchResponse?> SearchAsync(
        EmployeeSearchCriteria criteria, IAccessScope scope, CancellationToken cancellationToken)
    {
        var query = Candidates(criteria, scope);
        var ratingSort = criteria.Sort is "rating" or "ratingChange";
        var offset = criteria.All ? 0 : checked((criteria.Page - 1) * criteria.PageSize);
        List<EmployeeSearchRow> rows;
        int total;

        if (criteria.All || ratingSort)
        {
            rows = await ApplySort(query, criteria).Take(criteria.All ? EmployeeSearchCriteria.AllLimit + 1 : int.MaxValue)
                .ToListAsync(cancellationToken);
            total = rows.Count;
            if (criteria.All && total > EmployeeSearchCriteria.AllLimit)
                return null;
        }
        else
        {
            total = await query.CountAsync(cancellationToken);
            rows = await ApplySort(query, criteria).Skip(offset).Take(criteria.PageSize).ToListAsync(cancellationToken);
        }

        var ratingResult = await ratings.GetAsync(criteria.Period, rows.Select(row => row.Id).ToArray(),
            LoadActiveCohortAsync, cancellationToken);
        IEnumerable<EmployeeSearchRow> page = rows;
        if (ratingSort)
        {
            decimal? Score(EmployeeSearchRow row) => criteria.Sort == "ratingChange"
                ? ratingResult.Get(row.Id).Change
                : ratingResult.Get(row.Id).Value;

            var withScoresFirst = rows.OrderBy(row => Score(row) is null);
            var ordered = criteria.Descending ? withScoresFirst.ThenByDescending(Score) : withScoresFirst.ThenBy(Score);
            page = ordered.ThenBy(row => row.NameKey, StringComparer.Ordinal).ThenBy(row => row.Id);
            if (!criteria.All)
                page = page.Skip(offset).Take(criteria.PageSize);
        }

        var items = page.Select(row => new EmployeeSearchItemResponse(row.Id, row.FullName, row.TabNumber,
            row.DepartmentId is Guid departmentId
                ? MapDepartment(departmentId, row.DepartmentName!, row.PathIds, row.PathNames)
                : null,
            row.JobRoleId is Guid jobRoleId ? new EmployeeNamedEntity(jobRoleId, row.JobRoleName!) : null,
            row.PositionTitle, row.EmploymentStatus, row.IsPilot, row.HasThinClient,
            ratingResult.GetResponse(row.Id, highlights))).ToArray();

        return new EmployeeSearchResponse(items, total, criteria.All ? 1 : criteria.Page,
            criteria.All ? Math.Max(1, total) : criteria.PageSize,
            criteria.All ? (total == 0 ? 0 : 1) : (int)((total + (long)criteria.PageSize - 1) / criteria.PageSize),
            EmployeeRatingPeriodResponse.FromPeriod(criteria.Period),
            ratingResult.SourceUnavailable ? "unavailable" : null);
    }

    private IQueryable<EmployeeSearchRow> Candidates(EmployeeSearchCriteria criteria, IAccessScope scope)
    {
        var departmentIds = criteria.DepartmentIds.ToArray();
        var scopePaths = scope.Kind == ScopeKind.Departments ? scope.DepartmentPaths?.ToArray() ?? [] : [];
        var unrestricted = scope.Kind == ScopeKind.All;
        var onlyEmployeeId = scope.Kind == ScopeKind.Self ? scope.OnlyEmployeeId : null;
        var hasText = criteria.Query is not null;
        var text = ToContainsPattern((criteria.Query ?? "").ToLowerInvariant().Replace('ё', 'е'));
        var words = criteria.Query is null ? [] : DirectoryNormalization.FullName(criteria.Query)
            .Split(' ', StringSplitOptions.RemoveEmptyEntries).Select(ToContainsPattern).ToArray();

        return directory.Database.SqlQuery<EmployeeSearchRow>($"""
            SELECT employee.id AS "Id", employee.full_name AS "FullName", employee.full_name_norm AS "NameKey",
                   employee.tab_number AS "TabNumber", employee.position_title AS "PositionTitle",
                   employee.status AS "EmploymentStatus", employee.is_pilot AS "IsPilot",
                   employee.has_thin_client AS "HasThinClient", department.id AS "DepartmentId",
                   department.name AS "DepartmentName", role.id AS "JobRoleId", role.name AS "JobRoleName",
                   COALESCE(ancestors.ids, ARRAY[]::uuid[]) AS "PathIds",
                   COALESCE(ancestors.names, ARRAY[]::text[]) AS "PathNames",
                   COALESCE(ancestors.sort_key, ARRAY[]::text[]) AS "DepartmentSort"
              FROM ktm.employees employee
              LEFT JOIN ktm.departments department ON department.id = employee.department_id
              LEFT JOIN ktm.job_roles role ON role.id = employee.job_role_id
              LEFT JOIN LATERAL (
                  SELECT array_agg(ancestor.id ORDER BY ancestor.depth) AS ids,
                         array_agg(ancestor.name ORDER BY ancestor.depth) AS names,
                         array_agg(lower(ancestor.name) || chr(31) || ancestor.id::text ORDER BY ancestor.depth) AS sort_key,
                         bool_or(replace(lower(ancestor.name), 'ё', 'е') LIKE {text}) AS name_matches
                    FROM ktm.departments ancestor
                   WHERE department.path LIKE ancestor.path || '%'
              ) ancestors ON TRUE
             WHERE employee.duplicate_of IS NULL
               AND ({unrestricted} OR employee.id = CAST({onlyEmployeeId} AS uuid) OR EXISTS (
                   SELECT 1 FROM unnest({scopePaths}) AS path(value)
                    WHERE department.path LIKE path.value || '%'))
               AND (cardinality({departmentIds}) = 0 OR EXISTS (
                   SELECT 1 FROM ktm.departments root
                    WHERE root.id = ANY({departmentIds}) AND department.path LIKE root.path || '%'))
               AND ({criteria.JobRoleId.HasValue} IS FALSE OR employee.job_role_id = CAST({criteria.JobRoleId} AS uuid))
               AND ({criteria.Category} = 'all' OR employee.status = {criteria.Category})
               AND ({criteria.Category} <> 'active' OR department.is_active)
               AND ({criteria.PilotOnly} IS FALSE OR employee.is_pilot)
               AND ({hasText} IS FALSE OR (cardinality({words}) > 0 AND NOT EXISTS (
                   SELECT 1 FROM unnest({words}) AS word(pattern)
                    WHERE employee.full_name_norm NOT LIKE word.pattern))
                   OR replace(lower(employee.tab_number), 'ё', 'е') LIKE {text}
                   OR replace(lower(employee.position_title), 'ё', 'е') LIKE {text}
                   OR replace(lower(role.name), 'ё', 'е') LIKE {text}
                   OR ancestors.name_matches)
            """);
    }

    private static IOrderedQueryable<EmployeeSearchRow> ApplySort(IQueryable<EmployeeSearchRow> rows, EmployeeSearchCriteria criteria)
    {
        IOrderedQueryable<EmployeeSearchRow> By<TKey>(Expression<Func<EmployeeSearchRow, TKey>> key) =>
            criteria.Descending ? rows.OrderByDescending(key) : rows.OrderBy(key);

        var sorted = criteria.Sort switch
        {
            "department" => By(row => row.DepartmentSort).ThenBy(row => row.NameKey),
            "jobRole" => By(row => row.JobRoleName).ThenBy(row => row.NameKey),
            "fullName" => By(row => row.NameKey),
            _ => rows.OrderBy(row => row.NameKey)
        };
        return sorted.ThenBy(row => row.Id);
    }

    private async Task<IReadOnlyCollection<Guid>> LoadActiveCohortAsync(CancellationToken cancellationToken) =>
        await directory.Employees.Where(employee => employee.Status == "active").Select(employee => employee.Id)
            .ToArrayAsync(cancellationToken);

    internal static EmployeeDepartmentResponse MapDepartment(Guid id, string name, Guid[] pathIds, string[] pathNames) =>
        EmployeeDepartmentResponse.From(id, name, pathIds.Zip(pathNames, (pathId, pathName) => new EmployeeNamedEntity(pathId, pathName)).ToArray());

    private static string ToContainsPattern(string text) => "%" + text.Replace(@"\", @"\\").Replace("%", @"\%").Replace("_", @"\_") + "%";

    private sealed class EmployeeSearchRow
    {
        public Guid Id { get; set; }
        public string FullName { get; set; } = "";
        public string NameKey { get; set; } = "";
        public string? TabNumber { get; set; }
        public string? PositionTitle { get; set; }
        public string EmploymentStatus { get; set; } = "";
        public bool IsPilot { get; set; }
        public bool HasThinClient { get; set; }
        public Guid? DepartmentId { get; set; }
        public string? DepartmentName { get; set; }
        public Guid? JobRoleId { get; set; }
        public string? JobRoleName { get; set; }
        public Guid[] PathIds { get; set; } = [];
        public string[] PathNames { get; set; } = [];
        public string[] DepartmentSort { get; set; } = [];
    }
}
