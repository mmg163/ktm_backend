using Ktm.Directory.Application;
using Ktm.Directory.Infrastructure;
using Microsoft.Extensions.DependencyInjection;
using Xunit;

namespace Ktm.Api.IntegrationTests;

public sealed class DirectoryRepositoryTests(IdentityFixture fixture) : IClassFixture<IdentityFixture>
{
    [Fact]
    public async Task Subtree_selection_excludes_similar_prefix_and_move_updates_all_descendants()
    {
        await using var scope = fixture.Factory.Services.CreateAsyncScope();
        var db = scope.ServiceProvider.GetRequiredService<DirectoryDbContext>();
        var repository = scope.ServiceProvider.GetRequiredService<IDepartmentRepository>();
        var root = Department(1, null, "/1/", 0);
        var subtree = Department(2, root.Id, "/1/2/", 1);
        var descendant = Department(3, subtree.Id, "/1/2/3/", 2);
        var neighbor = Department(20, root.Id, "/1/20/", 1);
        db.Departments.AddRange(root, subtree, descendant, neighbor);
        await db.SaveChangesAsync();

        Assert.Equal(new[] { subtree.Id, descendant.Id }, await repository.GetSubtreeIdsAsync(subtree.Id, default));
        Assert.Empty(await repository.GetSubtreeIdsAsync(Guid.NewGuid(), default));
        await Assert.ThrowsAsync<InvalidOperationException>(() => repository.MoveAsync(subtree.Id, descendant.Id, default));

        await repository.MoveAsync(subtree.Id, null, default);
        var tree = await repository.GetTreeAsync(default);
        var movedRoot = Assert.Single(tree, branch => branch.Department.Id == subtree.Id);
        Assert.Equal("/2/", movedRoot.Department.Path);
        Assert.Equal((short)0, movedRoot.Department.Depth);
        var movedChild = Assert.Single(movedRoot.Children);
        Assert.Equal("/2/3/", movedChild.Department.Path);
        Assert.Equal((short)1, movedChild.Department.Depth);
        Assert.Equal(new[] { root.Id, neighbor.Id }, await repository.GetSubtreeIdsAsync(root.Id, default));
    }

    [Fact]
    public async Task Closed_identifier_keeps_its_previous_owner_until_the_exclusive_end()
    {
        await using var scope = fixture.Factory.Services.CreateAsyncScope();
        var db = scope.ServiceProvider.GetRequiredService<DirectoryDbContext>();
        var identifiers = scope.ServiceProvider.GetRequiredService<IEmployeeIdentifierService>();
        var directory = scope.ServiceProvider.GetRequiredService<IEmployeeDirectory>();
        var former = Employee();
        var current = Employee();
        db.Employees.AddRange(former, current);
        await db.SaveChangesAsync();

        var start = new DateTimeOffset(2025, 1, 1, 12, 0, 0, TimeSpan.Zero);
        var end = start.AddDays(1);
        const string externalId = "test-identifier";
        Assert.Null(await directory.FindByIdentifierAsync("skud", externalId, start, default));
        var identifier = await identifiers.AssignAsync(former.Id, "skud", externalId, start, default);
        Assert.Equal(identifier, await identifiers.AssignAsync(former.Id, "skud", externalId, start, default));
        var conflict = await Assert.ThrowsAsync<IdentifierAlreadyAssignedException>(
            () => identifiers.AssignAsync(current.Id, "skud", externalId, end, default));
        Assert.Equal(former.Id, conflict.EmployeeId);

        Assert.True(await identifiers.CloseAsync(former.Id, identifier, end, default));
        Assert.False(await identifiers.CloseAsync(former.Id, identifier, end, default));
        Assert.Null(await directory.FindByIdentifierAsync("skud", externalId, end, default));
        await identifiers.AssignAsync(current.Id, "skud", externalId, end, default);
        Assert.Equal(former.Id, (await directory.FindByIdentifierAsync("skud", externalId, end.AddMinutes(-1), default))?.Id);
        Assert.Equal(current.Id, (await directory.FindByIdentifierAsync("skud", externalId, end, default))?.Id);
    }

    [Fact]
    public async Task Schedule_lookup_honors_local_intervals_and_marks_schedules_requiring_review()
    {
        await using var scope = fixture.Factory.Services.CreateAsyncScope();
        var db = scope.ServiceProvider.GetRequiredService<DirectoryDbContext>();
        var directory = scope.ServiceProvider.GetRequiredService<IEmployeeDirectory>();
        var employee = Employee();
        var schedule = new WorkScheduleEntity { Id = Guid.NewGuid(), Code = "test-review", Name = "Review", Kind = "custom", NeedsReview = true };
        var firstDate = new DateOnly(2025, 1, 1);
        var lastDate = firstDate.AddDays(1);
        db.Employees.Add(employee);
        db.WorkSchedules.Add(schedule);
        db.EmployeeSchedules.Add(new EmployeeScheduleEntity
        {
            EmployeeId = employee.Id, ScheduleId = schedule.Id, ValidFrom = firstDate, ValidTo = lastDate
        });
        await db.SaveChangesAsync();

        Assert.Null(await directory.FindScheduleAsync(Guid.NewGuid(), firstDate, default));
        var selected = Assert.IsType<ResolvedWorkSchedule>(await directory.FindScheduleAsync(employee.Id, firstDate, default));
        Assert.False(selected.IsFallback);
        Assert.Equal(schedule.Code, selected.Code);
        Assert.True(selected.NeedsReview);
        var fallback = Assert.IsType<ResolvedWorkSchedule>(await directory.FindScheduleAsync(employee.Id, lastDate, default));
        Assert.True(fallback.IsFallback);
        Assert.False(fallback.NeedsReview);
        Assert.Equal(new TimeOnly(9, 0), fallback.StartTime);
    }

    private static DepartmentEntity Department(int num, Guid? parent, string path, short depth) => new()
    {
        Id = Guid.NewGuid(), Num = num, ParentId = parent, Path = path, Depth = depth, Name = $"Department {num}",
        CreatedAt = new DateTime(2025, 1, 1), UpdatedAt = new DateTime(2025, 1, 1)
    };

    private static EmployeeEntity Employee() => new()
    {
        Id = Guid.NewGuid(), LastName = "Test", FullName = "Test Employee", FullNameNorm = "test employee",
        CreatedAt = new DateTime(2025, 1, 1), UpdatedAt = new DateTime(2025, 1, 1)
    };
}
