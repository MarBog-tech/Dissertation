using System.Diagnostics;

namespace AnalyticsService.Services;

public sealed class ProcessLoadMetricsBackgroundService : BackgroundService
{
    private readonly PrometheusMetrics _metrics;
    private readonly ILogger<ProcessLoadMetricsBackgroundService> _logger;

    private TimeSpan _lastCpu;
    private DateTimeOffset _lastSampleUtc;

    public ProcessLoadMetricsBackgroundService(
        PrometheusMetrics metrics,
        ILogger<ProcessLoadMetricsBackgroundService> logger)
    {
        _metrics = metrics;
        _logger = logger;

        using var process = Process.GetCurrentProcess();
        _lastCpu = process.TotalProcessorTime;
        _lastSampleUtc = DateTimeOffset.UtcNow;
    }

    protected override async Task ExecuteAsync(CancellationToken stoppingToken)
    {
        while (!stoppingToken.IsCancellationRequested)
        {
            try
            {
                await Task.Delay(TimeSpan.FromSeconds(5), stoppingToken);

                using var process = Process.GetCurrentProcess();

                var nowUtc = DateTimeOffset.UtcNow;
                var currentCpu = process.TotalProcessorTime;
                var cpuDelta = currentCpu - _lastCpu;

                if (cpuDelta > TimeSpan.Zero)
                {
                    _metrics.ProcessCpuSecondsTotal.Inc(cpuDelta.TotalSeconds);
                }

                _metrics.ProcessWorkingSetBytes.Set(process.WorkingSet64);
                _metrics.GcHeapSizeBytes.Set(GC.GetTotalMemory(forceFullCollection: false));

                _lastCpu = currentCpu;
                _lastSampleUtc = nowUtc;
            }
            catch (OperationCanceledException)
            {
                break;
            }
            catch (Exception ex)
            {
                _logger.LogError(ex, "Failed to collect process load metrics.");
            }
        }
    }
}