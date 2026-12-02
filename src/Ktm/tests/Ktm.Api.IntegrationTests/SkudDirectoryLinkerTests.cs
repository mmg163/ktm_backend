using System.Net;
using System.Net.Http.Json;
using Ktm.Directory.Application;
using Ktm.Directory.Infrastructure;
using Ktm.Directory.Infrastructure.Import;
using Microsoft.EntityFrameworkCore;
using Microsoft.Extensions.DependencyInjection;
using Xunit;

namespace Ktm.Api.IntegrationTests;

public sealed class SkudDirectoryLinkerTests(IdentityFixture fixture) : IClassFixture<IdentityFixture>
{
    [Fact]
    public async Task Linker_matches_tabs_and_names_creates_when_enabled_and_archives_only_skud_records()
    {
        await using var scope = fixture.Factory.Services.CreateAsyncScope();
        var db = scope.ServiceProvider.GetRequiredService<DirectoryDbContext>();
        var officials = scope.ServiceProvider.GetRequiredService<IEmployeeIdentifierService>();
        var byTab = Employee("Синтетический Первый", "000581");
        var byName = Employee("Синтетический Второй", null);
        db.Employees.AddRange(byTab, byName, Employee("Совпадающий Сотрудник", null), Employee("Совпадающий Сотрудник", null));
        await db.SaveChangesAsync();

        var replay = false;
        using var handler = new SkudHandler((offset, _) => offset switch
        {
            0 => Page(0, 4, Person(1101, "581", "Другое Имя", replay), Person(1102, null, byName.FullName)),
            2 => Page(2, 4, Person(1103, null, "Новый Сотрудник", replay), Person(1104, null, "Совпадающий Сотрудник")),
            _ => throw new InvalidOperationException("Unexpected SKUD offset.")
        });
        using var http = new HttpClient(handler) { BaseAddress = new Uri("http://skud.test/") };
        var linker = new SkudDirectoryLinker(db, new SkudDirectoryClient(http), officials, TimeProvider.System);

        var first = await linker.LinkAsync(autoCreate: true, default);
        Assert.Equal(3, first.Stats["linked"]);
        Assert.Equal(1, first.Stats["created"]);
        Assert.Contains(first.Issues, issue => issue.Kind == "ambiguous_skud_person");
        Assert.Equal(byTab.Id, await OwnerAsync(db, "1101"));
        Assert.Equal(byName.Id, await OwnerAsync(db, "1102"));
        var newId = await OwnerAsync(db, "1103");
        Assert.Equal("skud_sync", await db.Employees.Where(item => item.Id == newId).Select(item => item.Source).SingleAsync());

        db.ChangeTracker.Clear();
        replay = true;
        var second = await linker.LinkAsync(autoCreate: true, default);
        Assert.Equal(0, second.Stats["linked"]);
        Assert.Equal(0, second.Stats["created"]);
        Assert.Equal(1, second.Stats["archived"]);
        Assert.Equal(newId, await OwnerAsync(db, "1103"));
        Assert.Equal("active", await db.Employees.Where(item => item.Id == byTab.Id).Select(item => item.Status).SingleAsync());
        Assert.Equal("archived", await db.Employees.Where(item => item.Id == newId).Select(item => item.Status).SingleAsync());
        Assert.Equal(new[] { 0, 2, 0, 2 }, handler.Offsets);
    }

    [Fact]
    public async Task Failed_second_page_records_error_without_partial_employee_updates()
    {
        await using var scope = fixture.Factory.Services.CreateAsyncScope();
        var db = scope.ServiceProvider.GetRequiredService<DirectoryDbContext>();
        var identifiers = scope.ServiceProvider.GetRequiredService<IEmployeeIdentifierService>();
        using var handler = new SkudHandler((offset, _) => offset == 0
            ? Page(0, 2, Person(1201, null, "Не должен создаться"))
            : new HttpResponseMessage(HttpStatusCode.ServiceUnavailable));
        using var http = new HttpClient(handler) { BaseAddress = new Uri("http://skud.test/") };
        var linker = new SkudDirectoryLinker(db, new SkudDirectoryClient(http), identifiers, TimeProvider.System);

        var report = await linker.LinkAsync(autoCreate: true, default);

        Assert.Contains(report.Issues, issue => issue.Kind == "skud_fetch_failed" && issue.Details == "HTTP 503");
        Assert.Equal(new[] { 0, 1, 1, 1 }, handler.Offsets);
        Assert.False(await db.EmployeeIdentifiers.AnyAsync(item => item.ExternalId == "1201"));
        Assert.False(await db.Employees.AnyAsync(item => item.FullName == "Не должен создаться"));
        Assert.True(await db.ImportRuns.AnyAsync(item => item.Id == report.Id && item.Kind == "skud_link"));
    }

    private static Task<Guid> OwnerAsync(DirectoryDbContext db, string personId) => db.EmployeeIdentifiers
        .Where(item => item.ExternalId == personId && item.Source == "skud").Select(item => item.EmployeeId).SingleAsync();

    private static EmployeeEntity Employee(string name, string? tabNumber) => new()
    {
        Id = Guid.NewGuid(), Source = "seed", FullName = name, LastName = name,
        FullNameNorm = DirectoryNormalization.FullName(name), TabNumber = tabNumber,
        CreatedAt = new DateTime(2025, 1, 1), UpdatedAt = new DateTime(2025, 1, 1),
    };

    private static object Person(int id, string? tab, string name, bool dismissed = false) => new
    {
        employee_id = id, tab_number = tab, full_name = name, is_dismissed = dismissed,
    };

    private static HttpResponseMessage Page(int offset, int total, params object[] items) =>
        new(HttpStatusCode.OK) { Content = JsonContent.Create(new { items, pagination = new { offset, total } }) };

    private sealed class SkudHandler(Func<int, int, HttpResponseMessage> respond) : HttpMessageHandler
    {
        internal List<int> Offsets { get; } = [];

        protected override Task<HttpResponseMessage> SendAsync(HttpRequestMessage request, CancellationToken cancellationToken)
        {
            var query = request.RequestUri?.Query ?? throw new InvalidOperationException("Missing SKUD query.");
            Assert.Contains("include_dismissed=true", query);
            Assert.Contains("sort=employee_id", query);
            var offsetParameter = query.Split('&').Single(part => part.StartsWith("offset=", StringComparison.Ordinal));
            var offset = int.Parse(offsetParameter.AsSpan("offset=".Length), System.Globalization.CultureInfo.InvariantCulture);
            Offsets.Add(offset);
            return Task.FromResult(respond(offset, Offsets.Count));
        }
    }
}
