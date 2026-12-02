using Ktm.Directory.Infrastructure;
using Ktm.Directory.Infrastructure.Import;
using Microsoft.EntityFrameworkCore;
using Microsoft.Extensions.DependencyInjection;
using Xunit;

namespace Ktm.Api.IntegrationTests;

public sealed class DirectoryImportTests(IdentityFixture fixture) : IClassFixture<IdentityFixture>
{
    [Fact]
    public async Task Directory_import_dry_run_and_replay_preserve_ids_links_and_schedules()
    {
        using var source = new ImportSource();
        await using var scope = fixture.Factory.Services.CreateAsyncScope();
        var db = scope.ServiceProvider.GetRequiredService<DirectoryDbContext>();
        var importer = scope.ServiceProvider.GetRequiredService<DirectoryImportService>();
        var accountId = Guid.NewGuid();
        await db.Database.ExecuteSqlInterpolatedAsync($"""
            INSERT INTO ktm.users(id, login, provider, external_id, display_name)
            VALUES ({accountId}, 'demo.employee', 'local', 'test-import', 'Synthetic')
            """);
        var demo = new Dictionary<string, string> { ["demo.employee"] = "00058" };

        var dryRun = await importer.ImportAsync(source.Path, source.PilotFile, true, TimeSpan.Zero, demo, default);
        Assert.Equal(2, dryRun.Stats["departmentsCreated"]);
        Assert.Equal(2, dryRun.Stats["employeesCreated"]);
        Assert.Equal(1, dryRun.Stats["employeesSkipped"]);
        Assert.Equal(1, dryRun.Stats["demoEmployeesLinked"]);
        Assert.Contains(dryRun.Issues, issue => issue.Kind == "duplicate_tab_number");
        Assert.Contains(dryRun.Issues, issue => issue.Kind == "schedule_review");
        Assert.Contains(dryRun.Issues, issue => issue.Kind == "unknown_state");
        Assert.False(await db.Departments.AnyAsync());
        Assert.False(await db.ImportRuns.AnyAsync());

        var imported = await importer.ImportAsync(source.Path, source.PilotFile, false, TimeSpan.Zero, demo, default);
        Assert.Equal(1, imported.Stats["demoEmployeesLinked"]);
        var employee = await db.Employees.AsNoTracking().SingleAsync(item => item.TabNumber == "00058");
        Assert.True(employee.IsPilot);
        Assert.True(employee.HasThinClient);
        var child = await db.Departments.AsNoTracking().SingleAsync(item => item.Num == 2);
        Assert.Equal("/1/2/", child.Path);
        Assert.Equal(employee.Id, child.ManagerEmployeeId);
        Assert.Equal(employee.Id, await db.Database.SqlQuery<Guid>($"""
            SELECT employee_id AS "Value" FROM ktm.users WHERE id = {accountId}
            """).SingleAsync());
        Assert.Equal(2, await db.EmployeeIdentifiers.CountAsync(item => item.EmployeeId == employee.Id));
        var schedule = await db.EmployeeSchedules.AsNoTracking().SingleAsync(item => item.EmployeeId == employee.Id);
        var pilotSchedule = await db.WorkSchedules.AsNoTracking().SingleAsync(item => item.Id == schedule.ScheduleId);
        Assert.Equal(new TimeOnly(8, 0), pilotSchedule.StartTime);
        Assert.False(pilotSchedule.NeedsReview);

        db.ChangeTracker.Clear();
        var repeated = await importer.ImportAsync(source.Path, source.PilotFile, false, TimeSpan.Zero, demo, default);
        Assert.Equal(0, repeated.Stats["departmentsCreated"]);
        Assert.Equal(0, repeated.Stats["employeesCreated"]);
        Assert.Equal(0, repeated.Stats["pilotUpdated"]);
        Assert.Equal(0, repeated.Stats["demoEmployeesLinked"]);
        Assert.Equal(2, await db.EmployeeIdentifiers.CountAsync(item => item.EmployeeId == employee.Id));
        var repeatedSchedule = await db.EmployeeSchedules.AsNoTracking().SingleAsync(item => item.EmployeeId == employee.Id);
        Assert.Equal(schedule.ScheduleId, repeatedSchedule.ScheduleId);
        Assert.Equal(schedule.ValidFrom, repeatedSchedule.ValidFrom);

        db.ChangeTracker.Clear();
        await importer.ImportAsync(source.Path, null, false, TimeSpan.Zero, demo, default);
        var persisted = await db.Employees.AsNoTracking().SingleAsync(item => item.TabNumber == "00058");
        Assert.Equal(employee.Id, persisted.Id);
        Assert.True(persisted.IsPilot);
        Assert.True(persisted.HasThinClient);
        Assert.Equal(3, await db.ImportRuns.CountAsync());
    }

    [Fact]
    public async Task Directory_import_rejects_cycles_before_any_change()
    {
        using var source = new ImportSource();
        await File.WriteAllTextAsync(System.IO.Path.Combine(source.Path, "departments.csv"), """
            ID;ID родителя;Наименование подразделения
            999;;Root
            998;997;Cycle one
            997;998;Cycle two
            """);
        await using var scope = fixture.Factory.Services.CreateAsyncScope();
        var db = scope.ServiceProvider.GetRequiredService<DirectoryDbContext>();
        var importer = scope.ServiceProvider.GetRequiredService<DirectoryImportService>();
        var reportsBefore = await db.ImportRuns.CountAsync();
        await Assert.ThrowsAsync<InvalidDataException>(() =>
            importer.ImportAsync(source.Path, null, false, TimeSpan.Zero, new Dictionary<string, string>(), default));
        Assert.False(await db.Departments.AnyAsync(item => item.Num >= 997 && item.Num <= 999));
        Assert.Equal(reportsBefore, await db.ImportRuns.CountAsync());
    }

    private sealed class ImportSource : IDisposable
    {
        internal ImportSource()
        {
            Path = System.IO.Directory.CreateTempSubdirectory("ktm-directory-import-").FullName;
            File.WriteAllText(System.IO.Path.Combine(Path, "departments.csv"), """
                ID;ID родителя;Наименование подразделения;Руководитель
                2;1;"Synthetic; workshop";Тестов Ё. И.
                1;;Synthetic root;
                """);

            File.WriteAllText(System.IO.Path.Combine(Path, "skud_links.csv"),
                "ID СКУД\tНаименование (как в СКУД)\tПризнак\tРаспределено в (КТМ)\n5\tSynthetic SCUD\tСопоставлено\tSynthetic; workshop\n");
            File.WriteAllText(System.IO.Path.Combine(Path, "employees.csv"), """
                Табельный номер;Сотрудник;Должность;ID КТМ;График работы;Состояние
                00058;Тестов Ёгор Иванович;Оператор;2;Обычный график работы;Работа
                00058;Синтетический Дубль Записи;Инженер;2;;Работа
                00059;Синтетическая Другая Запись;Инженер;;2/2;Неизвестный
                """);
            PilotFile = System.IO.Path.Combine(Path, "pilot.csv");
            File.WriteAllText(PilotFile, """
                Сотрудник;Клиент;skud_person_id;schedule
                Тестов (Пробный) Егор Иванович;Да;123;8:00–17:00 5/2
                """);
        }

        internal string Path { get; }
        internal string PilotFile { get; }

        public void Dispose()
        {
            foreach (var file in System.IO.Directory.EnumerateFiles(Path))
                File.Delete(file);
            System.IO.Directory.Delete(Path);
        }
    }
}
