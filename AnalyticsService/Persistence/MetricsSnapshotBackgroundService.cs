using AnalyticsService.Options;
using AnalyticsService.Services;
using AnalyticsService.State;
using Microsoft.Extensions.Options;

namespace AnalyticsService.Persistence;

public sealed class MetricsSnapshotBackgroundService : BackgroundService
{
    private readonly AnalyticsState _state;
    private readonly MetricsCalculator _metricsCalculator;
    private readonly ProjectionWriterService _projectionWriterService;
    private readonly IntervalMetricsAccumulator _interval;
    private readonly RecoveryStatusTracker _recoveryStatus;
    private readonly ILogger<MetricsSnapshotBackgroundService> _logger;
    private readonly int _intervalSeconds;

    public MetricsSnapshotBackgroundService(
        AnalyticsState state,
        MetricsCalculator metricsCalculator,
        ProjectionWriterService projectionWriterService,
        IntervalMetricsAccumulator interval,
        RecoveryStatusTracker recoveryStatus,
        IOptions<MetricsOptions> options,
        ILogger<MetricsSnapshotBackgroundService> logger)
    {
        _state = state;
        _metricsCalculator = metricsCalculator;
        _projectionWriterService = projectionWriterService;
        _interval = interval;
        _recoveryStatus = recoveryStatus;
        _logger = logger;
        _intervalSeconds = options.Value.SnapshotIntervalSeconds;
    }

    protected override async Task ExecuteAsync(CancellationToken stoppingToken)
    {
        _state.Write(() => _interval.Reset(DateTimeOffset.UtcNow));

        while (!stoppingToken.IsCancellationRequested)
        {
            try
            {
                await Task.Delay(TimeSpan.FromSeconds(_intervalSeconds), stoppingToken);

                if (_recoveryStatus.IsRecovering)
                    continue;

                var snapshot = _metricsCalculator.BuildSnapshot();
                await _projectionWriterService.PersistMetricsSnapshotAsync(snapshot, stoppingToken);

                _state.Write(() => _interval.Drain(snapshot));

                _logger.LogInformation(
                    "Interval metrics snapshot persisted at {SnapshotTimeUtc}. Events={Events}, SlaViolations={SlaViolations}",
                    snapshot.SnapshotTimeUtc,
                    snapshot.TotalProcessedEvents,
                    snapshot.SlaViolationsTotal);
            }
            catch (OperationCanceledException)
            {
                break;
            }
            catch (Exception ex)
            {
                _logger.LogError(ex, "Failed to persist metrics snapshot.");
            }
        }
    }
}