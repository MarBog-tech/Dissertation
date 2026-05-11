using AnalyticsService.State;

namespace AnalyticsService.Services;

public sealed class RuntimeStateMetricsBackgroundService : BackgroundService
{
    private readonly AnalyticsState _state;
    private readonly RecoveryMetricsReporter _reporter;
    private readonly ILogger<RuntimeStateMetricsBackgroundService> _logger;

    public RuntimeStateMetricsBackgroundService(
        AnalyticsState state,
        RecoveryMetricsReporter reporter,
        ILogger<RuntimeStateMetricsBackgroundService> logger)
    {
        _state = state;
        _reporter = reporter;
        _logger = logger;
    }

    protected override async Task ExecuteAsync(CancellationToken stoppingToken)
    {
        while (!stoppingToken.IsCancellationRequested)
        {
            try
            {
                _reporter.SyncRuntimeState();
                await Task.Delay(TimeSpan.FromSeconds(2), stoppingToken);
            }
            catch (OperationCanceledException)
            {
                break;
            }
            catch (Exception ex)
            {
                _logger.LogError(ex, "Failed to update runtime state metrics.");
            }
        }
    }
}