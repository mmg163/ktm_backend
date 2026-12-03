using System.Text.Json.Nodes;
using Ktm.Api.Authentication;
using Ktm.Directory.Infrastructure;
using Ktm.Shared;
using Microsoft.OpenApi;
using static Ktm.Api.Access.OrgDirectoryQueries;

namespace Ktm.Api.Access;

internal static class OrgDirectoryEndpoints
{
    private static readonly HashSet<string> JobRoleCategories = new(StringComparer.Ordinal)
    {
        "production", "itr", "warehouse", "support", "master", "aup", "security", "it"
    };

    internal static void MapOrgDirectoryEndpoints(this IEndpointRouteBuilder endpoints)
    {
        var group = endpoints.MapGroup("/api/v1").WithTags("directory").RequireAuthorization(Policies.OrgRead);
        group.ProducesProblem(401).ProducesProblem(403);
        group.MapGet("/departments", ListDepartmentsAsync).WithName("ListDepartments")
            .WithSummary("Получить оргструктуру")
            .WithDescription("Возвращает доступные подразделения деревом или плоским списком. Можно выбрать поддерево по `parentId` и включить неактивные подразделения.")
            .Produces<DepartmentTreeCollection>().ProducesProblem(400)
            .AddOpenApiOperationTransformer(async (operation, context, cancellationToken) =>
            {
                var tree = await context.GetOrCreateSchemaAsync(typeof(DepartmentTreeCollection), cancellationToken: cancellationToken);
                var flat = await context.GetOrCreateSchemaAsync(typeof(DepartmentFlatCollection), cancellationToken: cancellationToken);
                if (operation.Responses?["200"].Content?["application/json"] is { } content)
                {
                    content.Schema = new OpenApiSchema { OneOf = [tree, flat] };
                }

                SetParameterSchema(operation, "format", new OpenApiSchema
                {
                    Type = JsonSchemaType.String, Enum = [JsonValue.Create("tree"), JsonValue.Create("flat")],
                    Default = JsonValue.Create("tree")
                });
                SetParameterSchema(operation, "includeInactive", new OpenApiSchema
                {
                    Type = JsonSchemaType.Boolean, Default = JsonValue.Create(false)
                });
                SetParameterSchema(operation, "parentId", new OpenApiSchema { Type = JsonSchemaType.String, Format = "uuid" });
            });
        group.MapGet("/departments/{id}", GetDepartmentAsync).WithName("GetDepartment")
            .WithSummary("Получить карточку подразделения")
            .WithDescription("Возвращает сведения о подразделении по UUID, включая существующие сопоставления с подразделениями СКУД.")
            .Produces<DepartmentDetail>().ProducesProblem(400).ProducesProblem(404)
            .AddOpenApiOperationTransformer((operation, _, _) =>
            {
                SetParameterSchema(operation, "id", new OpenApiSchema { Type = JsonSchemaType.String, Format = "uuid" });
                return Task.CompletedTask;
            });
        group.MapGet("/job-roles", GetJobRolesAsync).WithName("ListJobRoles")
            .WithSummary("Получить справочник должностных ролей")
            .WithDescription("Возвращает страницу должностных ролей. Поддерживает фильтр по категории и поиск `q` по коду и названию.")
            .Produces<JobRolePage>().ProducesProblem(400)
            .AddOpenApiOperationTransformer((operation, _, _) =>
            {
                SetParameterSchema(operation, "category", new OpenApiSchema
                {
                    Type = JsonSchemaType.String,
                    Enum = JobRoleCategories.Select(category => (JsonNode)JsonValue.Create(category)!).ToArray()
                });
                SetParameterSchema(operation, "page", new OpenApiSchema
                {
                    Type = JsonSchemaType.Integer, Minimum = "1", Default = JsonValue.Create(1)
                });
                SetParameterSchema(operation, "pageSize", new OpenApiSchema
                {
                    Type = JsonSchemaType.Integer, Minimum = "1", Maximum = "100", Default = JsonValue.Create(50)
                });
                return Task.CompletedTask;
            });
        group.MapGet("/work-schedules", async (DirectoryDbContext directory, CancellationToken cancellationToken) =>
                TypedResults.Ok(await ListWorkSchedulesAsync(directory, cancellationToken)))
            .WithName("ListWorkSchedules")
            .WithSummary("Получить список рабочих графиков")
            .WithDescription("Возвращает активные шаблоны графиков, которые можно назначать сотрудникам.");
    }

    private static async Task<IResult> ListDepartmentsAsync(string? format, string? includeInactive, string? parentId,
        HttpContext http, IAccessScopeAccessor scopes, DirectoryDbContext directory, CancellationToken cancellationToken)
    {
        format ??= "tree";
        if (format is not ("tree" or "flat")) return Invalid(http, "format", "Use tree or flat.");
        var showInactive = false;
        if (includeInactive is not null && !bool.TryParse(includeInactive, out showInactive))
            return Invalid(http, "includeInactive", "Use true or false.");
        Guid? parent = null;
        if (parentId is not null)
        {
            if (!Guid.TryParse(parentId, out var parsedParent))
                return Invalid(http, "parentId", "A UUID is required.");
            parent = parsedParent;
        }

        var scope = await scopes.GetAsync(cancellationToken);
        if (scope is null) return Problem(http, 403, "Forbidden");
        var rows = await ReadDepartmentsAsync(directory, scope, showInactive, parent, includeParentDescendants: format == "tree",
            detailId: null, cancellationToken);
        if (format == "flat")
        {
            return Results.Ok(new DepartmentFlatCollection(rows.Select(row => row.ToResponse()).ToArray(), rows.Length));
        }

        var ids = rows.Select(row => row.Id).ToHashSet();
        var children = rows.Where(row => row.ParentId.HasValue).ToLookup(row => row.ParentId!.Value);
        var roots = rows.Where(row => row.ParentId is null || !ids.Contains(row.ParentId.Value));
        return Results.Ok(new DepartmentTreeCollection(roots.Select(ToTree).ToArray()));

        DepartmentTree ToTree(DepartmentReadRow node) =>
            new(node.ToResponse(), children[node.Id].Select(ToTree).ToArray());
    }

    private static async Task<IResult> GetDepartmentAsync(string id, HttpContext http, IAccessScopeAccessor scopes,
        DirectoryDbContext directory, CancellationToken cancellationToken)
    {
        if (!Guid.TryParse(id, out var departmentId)) return Invalid(http, "id", "A UUID is required.");
        var scope = await scopes.GetAsync(cancellationToken);
        if (scope is null) return Problem(http, 403, "Forbidden");
        var rows = await ReadDepartmentsAsync(directory, scope, includeInactive: true, parentId: null,
            includeParentDescendants: false, departmentId, cancellationToken);
        var department = rows.SingleOrDefault(row => row.Id == departmentId);
        if (department is null) return Problem(http, 404, "Department not found");

        var children = rows.Where(row => row.ParentId == departmentId).Select(row => row.ToResponse()).ToArray();
        var breadcrumbs = department.PathIds.Zip(department.PathNames,
            (ancestorId, name) => new DepartmentBreadcrumb(ancestorId, name)).ToArray();
        var skud = await ReadSkudLinksAsync(directory, departmentId, cancellationToken);
        return Results.Ok(new DepartmentDetail(department.ToResponse(), children, breadcrumbs, skud));
    }

    private static async Task<IResult> GetJobRolesAsync(string? category, string? q, string? page, string? pageSize,
        HttpContext http, DirectoryDbContext directory, CancellationToken cancellationToken)
    {
        if (category is not null && !JobRoleCategories.Contains(category))
            return Invalid(http, "category", "Unknown job role category.");
        if (!TryPositiveInteger(pageSize, 50, out var size) || size > 100)
            return Invalid(http, "pageSize", "Use an integer between 1 and 100.");
        if (!TryPositiveInteger(page, 1, out var number) || (number - 1L) * size > int.MaxValue)
            return Invalid(http, "page", "Use a positive integer within the supported page range.");

        return Results.Ok(await ListJobRolesAsync(directory, category, q, number, size, cancellationToken));
    }

    private static void SetParameterSchema(OpenApiOperation operation, string name, OpenApiSchema schema)
    {
        if (operation.Parameters?.OfType<OpenApiParameter>().FirstOrDefault(parameter => parameter.Name == name) is { } parameter)
        {
            parameter.Schema = schema;
        }
    }

    private static bool TryPositiveInteger(string? input, int defaultValue, out int value)
    {
        value = defaultValue;
        return input is null || int.TryParse(input, System.Globalization.NumberStyles.None,
            System.Globalization.CultureInfo.InvariantCulture, out value) && value > 0;
    }

    private static IResult Invalid(HttpContext http, string parameter, string detail) =>
        Results.ValidationProblem(new Dictionary<string, string[]> { [parameter] = [detail] },
            extensions: Trace(http));

    private static IResult Problem(HttpContext http, int status, string title) =>
        Results.Problem(statusCode: status, title: title, extensions: Trace(http));

    private static Dictionary<string, object?> Trace(HttpContext http) => new() { ["traceId"] = AuthEndpoints.TraceId(http) };
}

/// <summary>Подразделение, его навигационный путь и число действующих сотрудников.</summary>
internal record DepartmentResponse(Guid Id, int Num, Guid? ParentId, string Name, string Type, short Depth, string Path,
    IReadOnlyList<string> PathNames, DepartmentManager Manager, int EmployeesCount, int EmployeesCountTotal, bool IsActive);

/// <summary>Узел дерева подразделений.</summary>
internal sealed record DepartmentTree : DepartmentResponse
{
    public DepartmentTree(DepartmentResponse department, IReadOnlyList<DepartmentTree> children) : base(department) =>
        Children = children;

    public IReadOnlyList<DepartmentTree> Children { get; }
}

/// <summary>Карточка подразделения с прямыми дочерними узлами и внешними связями.</summary>
internal sealed record DepartmentDetail : DepartmentResponse
{
    public DepartmentDetail(DepartmentResponse department, IReadOnlyList<DepartmentResponse> children,
        IReadOnlyList<DepartmentBreadcrumb> breadcrumbs, IReadOnlyList<SkudDepartment> skudDepartments) : base(department)
    {
        Children = children;
        Breadcrumbs = breadcrumbs;
        SkudDepartments = skudDepartments;
    }

    public IReadOnlyList<DepartmentResponse> Children { get; }
    public IReadOnlyList<DepartmentBreadcrumb> Breadcrumbs { get; }
    public IReadOnlyList<SkudDepartment> SkudDepartments { get; }
}

internal sealed record DepartmentManager(Guid? EmployeeId, string? NameRaw);
internal sealed record DepartmentBreadcrumb(Guid Id, string Name);
internal sealed record SkudDepartment(int SkudDepartmentId, string Name, string Status);
internal sealed record DepartmentTreeCollection(IReadOnlyList<DepartmentTree> Items);
internal sealed record DepartmentFlatCollection(IReadOnlyList<DepartmentResponse> Items, int Total);
internal sealed record JobRoleResponse(Guid Id, string Code, string Name, string? Category, bool IsActive);
internal sealed record JobRolePage(IReadOnlyList<JobRoleResponse> Items, int Total, int Page, int PageSize);
internal sealed record WorkScheduleResponse(Guid Id, string Code, string Name, string Kind, TimeOnly? StartTime,
    TimeOnly? EndTime, short[]? Workdays, string? Pattern, bool NeedsReview);
internal sealed record WorkScheduleCollection(IReadOnlyList<WorkScheduleResponse> Items);
