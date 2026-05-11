using AnalyticsService.Options;
using AnalyticsService.Persistence;
using AnalyticsService.State;
using Microsoft.Extensions.Options;
using Prometheus;

namespace AnalyticsService.Services;

public sealed class CheckpointBackgroundService : BackgroundService
{
    private readonly AnalyticsState _state;
    private readonly OverallMetricsAccumulator _overall;
    private readonly OffsetTracker _offsetTracker;
    private readonly RecoveryStatusTracker _recoveryStatus;
    private readonly CheckpointMapper _checkpointMapper;
    private readonly ICheckpointRepository _checkpointRepository;
    private readonly PrometheusMetrics _prometheusMetrics;
    private readonly ILogger<CheckpointBackgroundService> _logger;
    private readonly CheckpointCoordinator _checkpointCoordinator;
    private readonly int _intervalSeconds;
    private readonly string _recoveryMode;

    private DateTimeOffset? _lastCheckpointCreatedAtUtc;

    public CheckpointBackgroundService(
        AnalyticsState state,
        OverallMetricsAccumulator overall,
        OffsetTracker offsetTracker,
        RecoveryStatusTracker recoveryStatus,
        CheckpointMapper checkpointMapper,
        ICheckpointRepository checkpointRepository,
        PrometheusMetrics prometheusMetrics,
        IOptions<RecoveryOptions> options,
        ILogger<CheckpointBackgroundService> logger,
        CheckpointCoordinator checkpointCoordinator)
    {
        _state = state;
        _overall = overall;
        _offsetTracker = offsetTracker;
        _recoveryStatus = recoveryStatus;
        _checkpointMapper = checkpointMapper;
        _checkpointRepository = checkpointRepository;
        _prometheusMetrics = prometheusMetrics;
        _logger = logger;
        _checkpointCoordinator = checkpointCoordinator;
        _intervalSeconds = options.Value.CheckpointIntervalSeconds;
        _recoveryMode = options.Value.Mode;
    }

    protected override async Task ExecuteAsync(CancellationToken stoppingToken)
    {
        if (!string.Equals(_recoveryMode, "CheckpointThenReplay", StringComparison.OrdinalIgnoreCase))
        {
            _logger.LogInformation(
                "Checkpoint background service is disabled for recovery mode {RecoveryMode}.",
                _recoveryMode);

            return;
        }

        while (!stoppingToken.IsCancellationRequested)
        {
            try
            {
                await Task.Delay(TimeSpan.FromSeconds(_intervalSeconds), stoppingToken);

                if (_recoveryStatus.IsRecovering || _recoveryStatus.CurrentPhase != RecoveryPhaseCodes.Live)
                    continue;

                var createdAtUtc = DateTimeOffset.UtcNow;

                var checkpoint = _checkpointCoordinator.Execute(() =>
                    _checkpointMapper.BuildCheckpoint(
                        _state,
                        _overall,
                        _offsetTracker,
                        createdAtUtc));

                int payloadBytes;
                using (_prometheusMetrics.CheckpointSaveDurationSeconds.NewTimer())
                {
                    payloadBytes = await _checkpointRepository.SaveCheckpointAsync(checkpoint, stoppingToken);
                }

                _prometheusMetrics.CheckpointPayloadBytes.Set(payloadBytes);
                _prometheusMetrics.CheckpointsCreatedTotal.Inc();

                if (_lastCheckpointCreatedAtUtc.HasValue)
                {
                    var intervalSeconds = (createdAtUtc - _lastCheckpointCreatedAtUtc.Value).TotalSeconds;
                    _prometheusMetrics.CheckpointIntervalSeconds.Set(Math.Max(0, intervalSeconds));
                }

                _lastCheckpointCreatedAtUtc = createdAtUtc;

                _logger.LogInformation(
                    "Application checkpoint saved. ActiveOrders={ActiveOrders}, FinishedOrders={FinishedOrders}, Offsets={Offsets}, PayloadBytes={PayloadBytes}",
                    checkpoint.ActiveOrders.Count,
                    checkpoint.FinishedOrders.Count,
                    checkpoint.NextOffsets.Count,
                    payloadBytes);
            }
            catch (OperationCanceledException)
            {
                break;
            }
            catch (Exception ex)
            {
                _logger.LogError(ex, "Failed to save application checkpoint.");
            }
        }
    }
}