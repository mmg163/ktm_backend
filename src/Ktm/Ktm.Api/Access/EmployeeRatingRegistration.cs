using Ktm.Directory.Application;
using Ktm.Directory.Infrastructure;
using Microsoft.Extensions.DependencyInjection.Extensions;
using Microsoft.Extensions.Options;

namespace Ktm.Api.Access;

internal static class EmployeeRatingRegistration
{
    public static void AddEmployeeRating(this WebApplicationBuilder builder)
    {
        builder.Services.AddOptions<EmployeeHighlightOptions>()
            .BindConfiguration("Employees:Highlight")
            .Validate(options => options.IsValid(), "Employees:Highlight has invalid score thresholds or cohort shares.")
            .ValidateOnStart();

        var allowsDeterministic = builder.Environment.IsDevelopment() || builder.Environment.IsEnvironment("Test");
        builder.Services.AddOptions<EmployeeRatingOptions>()
            .BindConfiguration("Employees:Rating")
            .Validate(options => options.Stub == "none" || (allowsDeterministic && options.Stub == "deterministic"),
                "Employees:Rating:Stub must be none, or deterministic in Development and Test.")
            .ValidateOnStart();

        builder.Services.TryAddSingleton<IEmployeeRatingProvider>(services =>
            new StubEmployeeRatingProvider(services.GetRequiredService<IOptions<EmployeeRatingOptions>>().Value.Stub == "deterministic"));
        builder.Services.TryAddSingleton<IEmployeePresenceStatusProvider, StubEmployeePresenceStatusProvider>();
        builder.Services.TryAddSingleton(services =>
            new EmployeeHighlightService(services.GetRequiredService<IOptions<EmployeeHighlightOptions>>().Value));
    }

    private sealed class EmployeeRatingOptions
    {
        public string Stub { get; init; } = "none";
    }
}
