using Ktm.Shared;
using Microsoft.Extensions.Options;
using Ktm.Directory.Infrastructure;
using Ktm.Binding.Infrastructure;
using Ktm.Identity.Infrastructure;
using Ktm.HostedServices;
using Ktm.Api.Authentication;
using Ktm.Api.Access;
using Ktm.Api.Rules;
using Ktm.Interpretation.Application.Rules;
using Ktm.Interpretation.Infrastructure;
using Ktm.Api;
using Ktm.Directory.Infrastructure.Import;
using Microsoft.AspNetCore.Authorization;
using Microsoft.OpenApi;

var directoryImport = args.FirstOrDefault() == "import-directory";
var directoryLink = args.FirstOrDefault() == "--link-skud";
var builder = WebApplication.CreateBuilder(directoryImport || directoryLink ? [] : args);

// Фиксированное смещение используется только для местных календарных дат.
builder.Services.AddOptions<TimeOptions>()
    .Bind(builder.Configuration.GetSection("Time"))
    .Validate(options => options.UtcOffsetMinutes is >= -840 and <= 840,
        "Time:UtcOffsetMinutes must be between -840 and 840.")
    .ValidateOnStart();

// Add services to the container.
// Learn more about configuring OpenAPI at https://aka.ms/aspnet/openapi
var providerSection = builder.Configuration.GetSection("Identity:Providers");
var identityEnabled = providerSection.Value is not null || providerSection.GetChildren().Any();
builder.Services.AddOpenApi(options =>
{
    if (!identityEnabled) return;

    options.AddDocumentTransformer((document, _, _) =>
    {
        document.Components ??= new OpenApiComponents();
        document.Components.SecuritySchemes ??= new Dictionary<string, IOpenApiSecurityScheme>();
        document.Components.SecuritySchemes["Bearer"] = new OpenApiSecurityScheme
        {
            Type = SecuritySchemeType.Http,
            Scheme = "bearer",
            BearerFormat = "JWT"
        };
        return Task.CompletedTask;
    });
    options.AddOperationTransformer((operation, context, _) =>
    {
        var metadata = context.Description.ActionDescriptor.EndpointMetadata;
        var adminOperation = metadata.OfType<AdminOperation>().FirstOrDefault();
        if (adminOperation?.Action is "audit.list" or "directory.employee.list" or "user.list" && operation.Parameters is not null)
        {
            foreach (var parameter in operation.Parameters)
            {
                if (parameter is not OpenApiParameter mutableParameter) continue;
                if (parameter.Name is "page" or "pageSize")
                    mutableParameter.Schema = new OpenApiSchema { Type = JsonSchemaType.Integer, Format = "int32", Minimum = "1", Maximum = parameter.Name == "pageSize" ? "100" : null };
                else if (parameter.Name == "eventId")
                    mutableParameter.Schema = new OpenApiSchema { Type = JsonSchemaType.String, Format = "uuid" };
            }
        }
        if (metadata.OfType<IAuthorizeData>().Any() && !metadata.OfType<IAllowAnonymous>().Any())
        {
            operation.Security ??= [];
            operation.Security.Add(new OpenApiSecurityRequirement
            {
                [new OpenApiSecuritySchemeReference("Bearer", context.Document)] = []
            });
        }
        return Task.CompletedTask;
    });
});
builder.Services.AddProblemDetails();
builder.Services.AddSingleton(TimeProvider.System);
builder.AddEmployeeRating();

if (builder.Configuration.GetSection("Ktm:Api:Postgres").Exists())
{
    builder.Services.AddModuleDatabase<DirectoryDbContext>(builder.Configuration, "Ktm:Api:Postgres");
    builder.Services.AddModuleDatabase<BindingAdminDbContext>(builder.Configuration, "Ktm:Api:Postgres");
    builder.Services.AddScoped<BindingApiService>();
    builder.Services.AddScoped<BindingQueueService>();
    builder.Services.AddDirectoryServices(options => builder.Configuration.GetSection("Directory:DefaultSchedule").Bind(options));
    builder.Services.AddScoped<DirectoryImportService>();
    builder.Services.AddSkudDirectoryLinker(builder.Configuration);
    builder.Services.AddModuleDatabase<IdentityDbContext>(builder.Configuration, "Ktm:Api:Postgres");
    builder.Services.AddModuleDatabase<InterpretationDbContext>(builder.Configuration, "Ktm:Api:Postgres");
}

if (identityEnabled)
{
    if (!builder.Configuration.GetSection("Ktm:Api:Postgres").Exists())
    {
        throw new InvalidOperationException("Ktm:Api:Postgres is required when Identity is enabled.");
    }

    builder.Services.AddIdentityInfrastructure(builder.Configuration, builder.Environment.EnvironmentName);
    builder.Services.AddLocalIdentityProvider();
    builder.Services.AddKtmBearerAuthentication();
    builder.AddEmployeeProfiles();
    builder.Services.AddScoped<InterpretationRuleRepository>();
    builder.Services.AddScoped<RuleReadService>();
    builder.Services.AddScoped<IRuleMutationStore, RuleMutationStore>();
    builder.Services.AddScoped<IRuleDirectoryLookup, RuleDirectoryLookup>();
    builder.Services.AddScoped<RuleValidator>();
    builder.Services.AddScoped<RuleMutationService>();
    builder.Services.AddScoped<IRuleAuditWriter, RuleAuditWriter>();
    builder.Services.AddScoped<IRuleRecalcScheduler, UnavailableRuleRecalcScheduler>();
    builder.Services.AddScoped<IRuleRecalcWaiter, UnavailableRuleRecalcWaiter>();
}

var app = builder.Build();

if (args.Length > 0 && args[0] == "access-policy")
{
    await AccessPolicyOperator.RunAsync(app.Services, args, CancellationToken.None);
    return;
}

if (args.Length == 1 && args[0] == "seed-identity")
{
    if (!identityEnabled) throw new InvalidOperationException("The seed-identity command requires Identity:Providers=local.");
    await app.Services.GetRequiredService<LocalAdminSeedService>().SeedIdentityAsync(CancellationToken.None);
    await app.Services.GetRequiredService<LocalDemoSeedService>().SeedIdentityAsync(CancellationToken.None);
    return;
}

if (directoryImport || directoryLink)
{
    if (!builder.Configuration.GetSection("Ktm:Api:Postgres").Exists())
        throw new InvalidOperationException("Ktm:Api:Postgres is required for Directory operations.");

    if (directoryImport)
        await DirectoryOperator.RunImportAsync(app.Services, app.Configuration, args, CancellationToken.None);
    else
        await DirectoryOperator.RunLinkAsync(app.Services, app.Configuration, app.Environment, args, CancellationToken.None);
    return;
}

// Configure the HTTP request pipeline.
if (app.Environment.IsDevelopment() || app.Configuration.GetValue<bool>("OpenApi:Enabled"))
{
    app.MapOpenApi().AllowAnonymous();
    app.UseSwaggerUI(options => options.SwaggerEndpoint("/openapi/v1.json", "KTM API v1"));
}

app.UseExceptionHandler();
app.UseHttpsRedirection();
if (identityEnabled)
{
    app.UseAuthentication();
    app.Use(async (context, next) =>
    {
        try
        {
            await next(context);
        }
        catch (BadHttpRequestException exception) when (exception.StatusCode == 400 &&
            (context.GetEndpoint()?.Metadata.GetMetadata<AdminOperation>() is not null ||
             context.GetEndpoint()?.Metadata.GetMetadata<EmployeeEndpointMetadata>() is not null) && !context.Response.HasStarted)
        {
            context.Response.StatusCode = StatusCodes.Status400BadRequest;
        }
        if (context.Response.StatusCode == 400 && !context.Response.HasStarted &&
            context.GetEndpoint()?.Metadata.GetMetadata<AdminOperation>() is not null)
        {
            await Results.ValidationProblem(new Dictionary<string, string[]>(),
                extensions: new Dictionary<string, object?>
                {
                    ["code"] = "validation_failed",
                    ["traceId"] = AuthEndpoints.TraceId(context)
                }).ExecuteAsync(context);
        }
        if (context.Response.StatusCode == 400 && !context.Response.HasStarted &&
            context.GetEndpoint()?.Metadata.GetMetadata<EmployeeEndpointMetadata>() is not null)
        {
            await EmployeeEndpoints.Validation(context, new Dictionary<string, string[]>()).ExecuteAsync(context);
        }
        if (!context.Items.ContainsKey("AdminAuditFailureRecorded") && context.Response.StatusCode is 400 or 401)
            await AdminEndpoints.RecordFailureAsync(context, context.Response.StatusCode == 401 ? "unauthorized" : "validation_failed");
    });
    app.UseAuthorization();
    app.MapAuthEndpoints();
    app.MapAdminEndpoints();
    app.MapUsersEndpoints();
    app.MapDirectoryAndAuditEndpoints();
    app.MapOrgDirectoryEndpoints();
    app.MapEmployeeEndpoints();
    app.MapBindingEndpoints();
    app.MapRulesReadEndpoints();
    app.MapRulesWriteEndpoints();
}

app.Run();

public partial class Program;
