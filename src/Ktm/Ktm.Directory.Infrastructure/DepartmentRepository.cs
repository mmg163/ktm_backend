using Ktm.Directory.Application;
using Microsoft.EntityFrameworkCore;

namespace Ktm.Directory.Infrastructure;

internal sealed class DepartmentRepository(DirectoryDbContext db, TimeProvider time) : IDepartmentRepository
{
    public async Task<IReadOnlyList<DepartmentBranch>> GetTreeAsync(CancellationToken cancellationToken)
    {
        var departments = await db.Departments.AsNoTracking().OrderBy(item => item.Path)
            .Select(item => new DepartmentNode(item.Id, item.Num, item.ParentId, item.Path, item.Depth, item.Name))
            .ToListAsync(cancellationToken);
        var children = departments.ToLookup(item => item.ParentId);
        return children[null].Select(BuildBranch).ToArray();

        DepartmentBranch BuildBranch(DepartmentNode item) =>
            new(item, children[item.Id].Select(BuildBranch).ToArray());
    }

    public async Task<IReadOnlyList<Guid>> GetSubtreeIdsAsync(Guid departmentId, CancellationToken cancellationToken)
    {
        var path = await db.Departments.Where(item => item.Id == departmentId)
            .Select(item => item.Path).SingleOrDefaultAsync(cancellationToken);
        if (path is null)
            return [];

        var pattern = path + "%";
        return await db.Departments.Where(item => EF.Functions.Like(item.Path, pattern))
            .OrderBy(item => item.Path).Select(item => item.Id).ToListAsync(cancellationToken);
    }

    public async Task MoveAsync(Guid departmentId, Guid? newParentId, CancellationToken cancellationToken)
    {
        await using var transaction = await db.Database.BeginTransactionAsync(cancellationToken);
        await DirectoryTransactions.AcquireAsync(db, DirectoryTransactions.OrganizationLock, cancellationToken);

        var department = await ReadNodeAsync(departmentId, cancellationToken);
        if (department.ParentId != newParentId)
        {
            var parent = newParentId is Guid parentId ? await ReadNodeAsync(parentId, cancellationToken) : null;
            if (parent?.Path.StartsWith(department.Path, StringComparison.Ordinal) == true)
                throw new InvalidOperationException("A department cannot be moved below its own subtree.");

            var path = $"{parent?.Path ?? "/"}{department.Num}/";
            var depthDelta = (parent is null ? 0 : parent.Depth + 1) - department.Depth;
            var oldPathLength = department.Path.Length;
            var pattern = department.Path + "%";
            var updatedAt = DirectoryTransactions.ToDatabaseTime(time.GetUtcNow());
            await db.Database.ExecuteSqlInterpolatedAsync($"""
                UPDATE ktm.departments
                SET parent_id = CASE WHEN id = {departmentId} THEN {newParentId} ELSE parent_id END,
                    path = {path} || substring(path FROM {oldPathLength + 1}),
                    depth = depth + {depthDelta},
                    updated_at = {DirectoryTransactions.Timestamp(updatedAt)}
                WHERE path LIKE {pattern}
                """, cancellationToken);
        }
        await transaction.CommitAsync(cancellationToken);
    }

    private async Task<DepartmentNode> ReadNodeAsync(Guid id, CancellationToken cancellationToken) =>
        await db.Departments.Where(item => item.Id == id)
            .Select(item => new DepartmentNode(item.Id, item.Num, item.ParentId, item.Path, item.Depth, item.Name))
            .SingleOrDefaultAsync(cancellationToken)
        ?? throw new KeyNotFoundException("Department not found.");
}
