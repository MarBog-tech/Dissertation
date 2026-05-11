using System.Diagnostics;
using AnalyticsService.State;

namespace AnalyticsService.Services;

public sealed class RecoveryMetricsReporter
{
    private readonly PrometheusMetrics _metrics;
    private readonly AnalyticsState _state;

    private Stopwatch? _stopwatch;
    private string _currentStrategy = "none";
    private bool _isActive;

    public RecoveryMetricsReporter(PrometheusMetrics metrics, AnalyticsState state)
    {
        _metrics = metrics;
        _state = state;
        MarkLive();
    }

    public void Begin(string strategy)
    {
        _currentStrategy = string.IsNullOrWhiteSpace(strategy) ? "unknown" : strategy;
        _stopwatch = Stopwatch.StartNew();
        _isActive = true;

        var nowUnix = DateTimeOffset.UtcNow.ToUnixTimeSeconds();

        _metrics.RecoveryStartedAtUnix.Set(nowUnix);
        _metrics.RecoveryPhaseChangedAtUnix.Set(nowUnix);

        _metrics.RecoveryInProgress.Set(1);
        _metrics.ServiceReady.Set(0);
        _metrics.RecoveryPhase.Set(RecoveryPhaseCodes.Preparing);
        _metrics.RecoveryProgressPercent.Set(0);

        SyncRuntimeState();
    }

    public void SetPhase(int phaseCode)
    {
        if (!_isActive)
            return;

        _metrics.RecoveryPhase.Set(phaseCode);
        _metrics.RecoveryPhaseChangedAtUnix.Set(DateTimeOffset.UtcNow.ToUnixTimeSeconds());
    }

    public void UpdateProgress(
        long replayedEvents,
        int restoredOrders,
        int restoredProblemOrders,
        double progressPercent,
        double? checkpointAgeSeconds = null,
        double? replayHorizonSeconds = null)
    {
        if (!_isActive)
            return;

        _metrics.RecoveryLastReplayedEvents.Set(replayedEvents);
        _metrics.RecoveryLastRestoredOrders.Set(restoredOrders);
        _metrics.RecoveryLastRestoredProblemOrders.Set(restoredProblemOrders);
        _metrics.RecoveryProgressPercent.Set(Math.Clamp(progressPercent, 0, 100));

        if (checkpointAgeSeconds.HasValue)
            _metrics.RecoveryLastCheckpointAgeSeconds.Set(Math.Max(0, checkpointAgeSeconds.Value));

        if (replayHorizonSeconds.HasValue)
            _metrics.RecoveryLastReplayHorizonSeconds.Set(Math.Max(0, replayHorizonSeconds.Value));

        var problemShare = restoredOrders > 0
            ? (double)restoredProblemOrders / restoredOrders
            : 0;

        _metrics.RecoveryLastProblemShare.Set(problemShare);

        SyncRuntimeState();
    }

    public void Complete(
        long replayedEvents,
        int restoredOrders,
        int restoredProblemOrders,
        double checkpointAgeSeconds,
        double replayHorizonSeconds,
        double detectionSeconds,
        double startupSeconds,
        double restoreSeconds,
        double validationSeconds)
    {
        var durationSeconds = _stopwatch?.Elapsed.TotalSeconds ?? 0;

        _metrics.RecoveryDurationSeconds.WithLabels(_currentStrategy).Observe(durationSeconds);
        _metrics.RecoveryRuns.WithLabels(_currentStrategy, "success").Inc();
        _metrics.RecoveryReplayedEventsTotal.WithLabels(_currentStrategy).Inc(replayedEvents);
        _metrics.RecoveryRestoredOrdersTotal.WithLabels(_currentStrategy).Inc(restoredOrders);

        _metrics.RecoveryLastDurationSeconds.Set(durationSeconds);
        _metrics.RecoveryLastReplayedEvents.Set(replayedEvents);
        _metrics.RecoveryLastRestoredOrders.Set(restoredOrders);
        _metrics.RecoveryLastRestoredProblemOrders.Set(restoredProblemOrders);
        _metrics.RecoveryLastCheckpointAgeSeconds.Set(Math.Max(0, checkpointAgeSeconds));
        _metrics.RecoveryLastReplayHorizonSeconds.Set(Math.Max(0, replayHorizonSeconds));
        _metrics.RecoveryLastDetectionSeconds.Set(Math.Max(0, detectionSeconds));
        _metrics.RecoveryLastStartupSeconds.Set(Math.Max(0, startupSeconds));
        _metrics.RecoveryLastRestoreSeconds.Set(Math.Max(0, restoreSeconds));
        _metrics.RecoveryLastValidationSeconds.Set(Math.Max(0, validationSeconds));

        var eventsPerSecond = durationSeconds > 0
            ? replayedEvents / durationSeconds
            : 0;

        _metrics.RecoveryLastEventsPerSecond.Set(eventsPerSecond);

        var problemShare = restoredOrders > 0
            ? (double)restoredProblemOrders / restoredOrders
            : 0;

        _metrics.RecoveryLastProblemShare.Set(problemShare);

        _metrics.RecoveryCompletedAtUnix.Set(DateTimeOffset.UtcNow.ToUnixTimeSeconds());
        _metrics.RecoveryProgressPercent.Set(100);
        _metrics.RecoveryInProgress.Set(0);
        _metrics.ServiceReady.Set(1);
        _metrics.RecoveryPhase.Set(RecoveryPhaseCodes.Live);

        _isActive = false;
        SyncRuntimeState();
    }

    public void Fail()
    {
        if (_isActive)
        {
            _metrics.RecoveryRuns.WithLabels(_currentStrategy, "failed").Inc();
        }

        _metrics.RecoveryInProgress.Set(0);
        _metrics.ServiceReady.Set(0);
        _metrics.RecoveryProgressPercent.Set(0);
        _metrics.RecoveryPhase.Set(RecoveryPhaseCodes.Idle);

        _isActive = false;
    }

    public void MarkLive()
    {
        _isActive = false;
        _metrics.RecoveryInProgress.Set(0);
        _metrics.ServiceReady.Set(1);
        _metrics.RecoveryProgressPercent.Set(100);
        _metrics.RecoveryPhase.Set(RecoveryPhaseCodes.Live);

        SyncRuntimeState();
    }

    public void SyncRuntimeState()
    {
        var snapshot = _state.Read(() =>
        {
            var active = _state.ActiveOrders.Count;
            var finished = _state.FinishedOrders.Count;
            var total = active + finished;
            var problemOrders = _state.ActiveOrders.Values
                .Concat(_state.FinishedOrders.Values)
                .Count(x => x.HasProblem);

            return new
            {
                Active = active,
                Finished = finished,
                Total = total,
                ProblemOrders = problemOrders
            };
        });

        _metrics.ActiveOrders.Set(snapshot.Active);
        _metrics.FinishedOrders.Set(snapshot.Finished);
        _metrics.RuntimeOrdersTotal.Set(snapshot.Total);
        _metrics.OrdersWithProblems.Set(snapshot.ProblemOrders);
    }
}