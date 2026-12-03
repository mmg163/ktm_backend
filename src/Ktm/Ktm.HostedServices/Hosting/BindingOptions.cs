namespace Ktm.HostedServices.Hosting;

public sealed class BindingOptions
{
    public TimeSpan PollInterval { get; set; } = TimeSpan.FromSeconds(1);
    public TimeSpan SafetyLag { get; set; } = TimeSpan.FromSeconds(2);
    public int BatchSize { get; set; } = 500;
    public TimeSpan GapWindow { get; set; } = TimeSpan.FromMinutes(10);
    public TimeSpan CacheTtl { get; set; } = TimeSpan.FromSeconds(30);
    public TimeSpan ErrorSummaryInterval { get; set; } = TimeSpan.FromMinutes(5);
    public TimeSpan GapScanInterval { get; set; } = TimeSpan.FromMinutes(1);
}
