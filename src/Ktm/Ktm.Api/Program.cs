using Ktm.Shared;
using Microsoft.Extensions.Options;
using Ktm.Directory.Infrastructure;
using Ktm.Identity.Infrastructure;
using Ktm.HostedServices;
using Ktm.Api.Authentication;
using Microsoft.AspNetCore.Authorization;
using Microsoft.OpenApi;

var builder = WebApplication.CreateBuilder(args);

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
if (builder.Configuration.GetSection("Ktm:Api:Postgres").Exists())
{
    builder.Services.AddModuleDatabase<DirectoryDbContext>(builder.Configuration, "Ktm:Api:Postgres");
    builder.Services.AddModuleDatabase<IdentityDbContext>(builder.Configuration, "Ktm:Api:Postgres");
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
}

var app = builder.Build();

// Configure the HTTP request pipeline.
if (app.Environment.IsDevelopment())
{
    app.MapOpenApi();
    app.UseSwaggerUI(options => options.SwaggerEndpoint("/openapi/v1.json", "KTM API v1"));
}

app.UseExceptionHandler();
app.UseHttpsRedirection();
if (identityEnabled)
{
    app.UseAuthentication();
    app.UseAuthorization();
    app.MapAuthEndpoints();
}

app.Run();

public partial class Program;
