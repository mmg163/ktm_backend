namespace Ktm.Directory.Application;

public interface ICameraDirectory
{
    Task<EmployeeCamera> GetAsync(Guid employeeId, CancellationToken cancellationToken);
}

public sealed record EmployeeCamera(bool Available, string? StreamUrl, bool SourceUnavailable);
