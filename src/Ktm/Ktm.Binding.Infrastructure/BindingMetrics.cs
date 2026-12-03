using System.Diagnostics.Metrics;

namespace Ktm.Binding.Infrastructure;

public sealed class BindingMetrics : IDisposable
{
    private readonly Meter _meter = new("Ktm.Binding", "1.0");
    private readonly Counter<long> _events;
    private long _lagMilliseconds;
    private long _gapSize;

    public BindingMetrics()
    {
        _events = _meter.CreateCounter<long>("ktm.binding.events");
        _meter.CreateObservableGauge("ktm.binding.lag", () => Interlocked.Read(ref _lagMilliseconds), "ms");
        _meter.CreateObservableGauge("ktm.binding.gap_scan_size", () => Interlocked.Read(ref _gapSize), "events");
    }

    public void Record(string status, int count) => _events.Add(count, new KeyValuePair<string, object?>("status", status));
    public void SetLag(TimeSpan lag) => Interlocked.Exchange(ref _lagMilliseconds, Math.Max(0, (long)lag.TotalMilliseconds));
    public void SetGapSize(int count) => Interlocked.Exchange(ref _gapSize, count);
    public void Dispose() => _meter.Dispose();
}
