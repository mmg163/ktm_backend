namespace Ktm.Api.Access;

internal sealed class EmployeeOperationException(int statusCode, string code, IDictionary<string, object?>? extensions = null)
    : Exception(code)
{
    public int StatusCode { get; } = statusCode;
    public string Code { get; } = code;
    public IDictionary<string, object?>? Extensions { get; } = extensions;
}
