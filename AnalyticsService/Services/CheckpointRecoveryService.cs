using System.Text.Json;
using AnalyticsService.Domain;
using AnalyticsService.Options;
using AnalyticsService.Persistence;
using AnalyticsService.State;
using Confluent.Kafka;
using Contracts;
using Microsoft.Extensions.Options;

namespace AnalyticsService.Services;

public sealed class CheckpointRecoveryService
{
    private static readonly JsonSerializerOptions JsonOptions = new(JsonSerializerDefaults.Web);

    private readonly AnalyticsState _state;
    private readonly IntervalMetricsAccumulator _interval;
    private readonly OverallMetricsAccumulator _overall;
    private readonly OffsetTracker _offsetTracker;
    private readonly OrderLifecycleProcessor _processor;
    private readonly ProjectionWriterService _projectionWriter;
    private readonly CheckpointMapper _checkpointMapper;
    private readonly ICheckpointRepository _checkpointRepository;
    private readonly LogReplayRecoveryService _logReplayRecoveryService;
    private readonly RecoveryStatusTracker _recoveryStatus;
    private readonly RecoveryOptions _options;
    private readonly RecoveryMetricsReporter _recoveryMetrics;
    private readonly PrometheusMetrics _prometheusMetrics;
    private readonly ILogger<CheckpointRecoveryService> _logger;

    public CheckpointRecoveryService(
        AnalyticsState state,
        IntervalMetricsAccumulator interval,
        OverallMetricsAccumulator overall,
        OffsetTracker offsetTracker,
        OrderLifecycleProcessor processor,
        ProjectionWriterService projectionWriter,
        CheckpointMapper checkpointMapper,
        ICheckpointRepository checkpointRepository,
        LogReplayRecoveryService logReplayRecoveryService,
        RecoveryStatusTracker recoveryStatus,
        IOptions<RecoveryOptions> options,
        RecoveryMetricsReporter recoveryMetrics,
        PrometheusMetrics prometheusMetrics,
        ILogger<CheckpointRecoveryService> logger)
    {
        _state = state;
        _interval = interval;
        _overall = overall;
        _offsetTracker = offsetTracker;
        _processor = processor;
        _projectionWriter = projectionWriter;
        _checkpointMapper = checkpointMapper;
        _checkpointRepository = checkpointRepository;
        _logReplayRecoveryService = logReplayRecoveryService;
        _recoveryStatus = recoveryStatus;
        _options = options.Value;
        _recoveryMetrics = recoveryMetrics;
        _prometheusMetrics = prometheusMetrics;
        _logger = logger;
    }

    public async Task RunStartupRecoveryAsync(
        IConsumer<string, string> consumer,
        CancellationToken cancellationToken)
    {
        if (string.Equals(_options.Mode, "None", StringComparison.OrdinalIgnoreCase))
        {
            _recoveryStatus.SetLive();
            _recoveryMetrics.MarkLive();
            
            _logger.LogInformation(
                "Recovery mode None completed. Service is Live.");

            return;
        }

        if (!string.Equals(_options.Mode, "CheckpointThenReplay", StringComparison.OrdinalIgnoreCase))
        {
            await _logReplayRecoveryService.RunStartupRecoveryIfNeededAsync(
                consumer,
                cancellationToken);

            return;
        }

        long replayedEvents = 0;
        DateTimeOffset? latestReplayedOccurredAtUtc = null;

        var totalStopwatch = System.Diagnostics.Stopwatch.StartNew();
        var restoreStopwatch = new System.Diagnostics.Stopwatch();
        var validationStopwatch = new System.Diagnostics.Stopwatch();

        try
        {
            var recoveryStartedAtUtc = DateTimeOffset.UtcNow;

            var hasAssignment = await TryEnsureAssignmentAsync(consumer, cancellationToken);
            if (!hasAssignment)
            {
                _recoveryStatus.SetLive();
                _recoveryMetrics.MarkLive();
                _logger.LogWarning("Kafka partition assignment was not received during startup. Switching to live mode.");
                return;
            }

            var assignments = consumer.Assignment.ToArray();

            var replayUpperBounds = assignments.ToDictionary(
                tp => tp,
                tp => consumer.QueryWatermarkOffsets(
                    tp,
                    TimeSpan.FromSeconds(_options.WatermarkTimeoutSeconds)).High.Value);

            if (replayUpperBounds.Values.All(high => high == 0))
            {
                _recoveryStatus.SetLive();
                _recoveryMetrics.MarkLive();
                _logger.LogInformation("Kafka log is empty. Recovery is not required.");
                return;
            }

            var checkpoint = await _checkpointRepository.GetLatestCheckpointAsync(cancellationToken);
            if (checkpoint is null)
            {
                _logger.LogInformation("No application checkpoint found. Falling back to full log replay recovery.");

                await _logReplayRecoveryService.RunStartupRecoveryIfNeededAsync(
                    consumer,
                    cancellationToken);

                return;
            }

            var checkpointAgeSeconds = Math.Max(
                0,
                (recoveryStartedAtUtc - checkpoint.CreatedAtUtc).TotalSeconds);

            _recoveryStatus.SetPreparing();
            _recoveryMetrics.Begin("checkpoint_then_replay");

            _recoveryStatus.SetCheckpointRestore();
            _recoveryMetrics.SetPhase(RecoveryPhaseCodes.CheckpointRestore);

            restoreStopwatch.Start();

            var checkpointLoadStopwatch = System.Diagnostics.Stopwatch.StartNew();

            _checkpointMapper.RestoreCheckpoint(
                checkpoint,
                _state,
                _overall,
                _offsetTracker);

            checkpointLoadStopwatch.Stop();

            _prometheusMetrics.CheckpointLoadDurationSeconds.Observe(
                checkpointLoadStopwatch.Elapsed.TotalSeconds);

            _state.Write(() => _interval.Reset(DateTimeOffset.UtcNow));

            var checkpointRestoredOrders = _state.Read(() =>
                _state.ActiveOrders.Count + _state.FinishedOrders.Count);

            var checkpointRestoredProblemOrders = _state.Read(() =>
                _state.ActiveOrders.Values
                    .Concat(_state.FinishedOrders.Values)
                    .Count(x => x.HasProblem));

            _recoveryMetrics.UpdateProgress(
                replayedEvents: 0,
                restoredOrders: checkpointRestoredOrders,
                restoredProblemOrders: checkpointRestoredProblemOrders,
                progressPercent: 20,
                checkpointAgeSeconds: checkpointAgeSeconds,
                replayHorizonSeconds: 0);

            _recoveryStatus.SetReplay();
            _recoveryMetrics.SetPhase(RecoveryPhaseCodes.Replay);

            var totalReplayCandidates = 0L;

            foreach (var tp in assignments)
            {
                var nextOffset = _offsetTracker.TryGetNextOffset(
                    tp.Topic,
                    tp.Partition.Value) ?? 0L;

                var upperBound = replayUpperBounds[tp];

                if (nextOffset < upperBound)
                {
                    totalReplayCandidates += upperBound - nextOffset;

                    consumer.Seek(new TopicPartitionOffset(
                        tp,
                        new Offset(nextOffset)));
                }
            }

            var buffer = new RecoveryReplayBuffer();

            var replayProgressExclusive = assignments.ToDictionary(
                tp => tp,
                tp => _offsetTracker.TryGetNextOffset(
                    tp.Topic,
                    tp.Partition.Value) ?? 0L);

            while (!cancellationToken.IsCancellationRequested &&
                   !IsCaughtUp(replayProgressExclusive, replayUpperBounds))
            {
                var consumeResult = consumer.Consume(
                    TimeSpan.FromMilliseconds(_options.ConsumeTimeoutMs));

                if (consumeResult is null)
                    continue;

                if (!replayUpperBounds.TryGetValue(
                        consumeResult.TopicPartition,
                        out var upperBound))
                {
                    continue;
                }

                if (consumeResult.Offset.Value >= upperBound)
                    continue;

                var orderEvent = JsonSerializer.Deserialize<OrderEvent>(
                    consumeResult.Message.Value,
                    JsonOptions);

                if (orderEvent is null)
                    throw new InvalidOperationException(
                        $"Null or invalid event encountered during checkpoint replay at {consumeResult.TopicPartitionOffset}.");

                buffer.Add(orderEvent, consumeResult.TopicPartitionOffset);

                replayProgressExclusive[consumeResult.TopicPartition] =
                    consumeResult.Offset.Value + 1;

                replayedEvents++;

                if (!latestReplayedOccurredAtUtc.HasValue ||
                    orderEvent.OccurredAtUtc > latestReplayedOccurredAtUtc)
                {
                    latestReplayedOccurredAtUtc = orderEvent.OccurredAtUtc;
                }

                if (replayedEvents % 25 == 0 || replayedEvents == totalReplayCandidates)
                {
                    var replayHorizonSeconds = CalculateReplayHorizonSeconds(
                        checkpoint,
                        latestReplayedOccurredAtUtc);

                    var restoredOrders = _state.Read(() =>
                        _state.ActiveOrders.Count + _state.FinishedOrders.Count);

                    var restoredProblemOrders = _state.Read(() =>
                        _state.ActiveOrders.Values
                            .Concat(_state.FinishedOrders.Values)
                            .Count(x => x.HasProblem));

                    var progress = totalReplayCandidates == 0
                        ? 75
                        : 20 + 55.0 * replayedEvents / totalReplayCandidates;

                    _recoveryMetrics.UpdateProgress(
                        replayedEvents,
                        restoredOrders,
                        restoredProblemOrders,
                        progressPercent: progress,
                        checkpointAgeSeconds: checkpointAgeSeconds,
                        replayHorizonSeconds: replayHorizonSeconds);
                }
            }

            var windows = buffer.BuildWindows(
                TimeSpan.FromSeconds(_options.ReplayWindowSeconds));

            var totalWindows = windows.Count;
            var processedWindows = 0;

            foreach (var window in windows)
            {
                foreach (var replayRecord in window.Events)
                {
                    _processor.Process(replayRecord.OrderEvent);

                    _offsetTracker.MarkProcessed(
                        replayRecord.TopicPartitionOffset);
                }

                processedWindows++;

                var replayHorizonSeconds = CalculateReplayHorizonSeconds(
                    checkpoint,
                    latestReplayedOccurredAtUtc);

                var restoredOrders = _state.Read(() =>
                    _state.ActiveOrders.Count + _state.FinishedOrders.Count);

                var restoredProblemOrders = _state.Read(() =>
                    _state.ActiveOrders.Values
                        .Concat(_state.FinishedOrders.Values)
                        .Count(x => x.HasProblem));

                var progress = totalWindows == 0
                    ? 90
                    : 75 + 15.0 * processedWindows / totalWindows;

                _recoveryMetrics.UpdateProgress(
                    replayedEvents,
                    restoredOrders,
                    restoredProblemOrders,
                    progressPercent: progress,
                    checkpointAgeSeconds: checkpointAgeSeconds,
                    replayHorizonSeconds: replayHorizonSeconds);
            }

            SynchronizeOffsetTracker(replayProgressExclusive);

            restoreStopwatch.Stop();

            _recoveryStatus.SetPersisting();
            _recoveryMetrics.SetPhase(RecoveryPhaseCodes.ValidationPersist);

            validationStopwatch.Start();

            var restoredOrdersSnapshot = _state.GetAllOrdersSnapshot();
            foreach (var order in restoredOrdersSnapshot)
            {
                await _projectionWriter.PersistOrderAsync(order, cancellationToken);
            }

            validationStopwatch.Stop();

            _state.Write(() => _interval.Reset(DateTimeOffset.UtcNow));

            var restoredOrdersCount = _state.Read(() =>
                _state.ActiveOrders.Count + _state.FinishedOrders.Count);

            var restoredProblemOrdersCount = _state.Read(() =>
                _state.ActiveOrders.Values
                    .Concat(_state.FinishedOrders.Values)
                    .Count(x => x.HasProblem));

            var finalReplayHorizonSeconds = CalculateReplayHorizonSeconds(
                checkpoint,
                latestReplayedOccurredAtUtc);

            _recoveryStatus.SetLive();

            _recoveryMetrics.Complete(
                replayedEvents,
                restoredOrdersCount,
                restoredProblemOrdersCount,
                checkpointAgeSeconds: checkpointAgeSeconds,
                replayHorizonSeconds: finalReplayHorizonSeconds,
                detectionSeconds: 0,
                startupSeconds: 0,
                restoreSeconds: restoreStopwatch.Elapsed.TotalSeconds,
                validationSeconds: validationStopwatch.Elapsed.TotalSeconds);

            _logger.LogInformation(
                "Application checkpoint recovery completed successfully. RestoredOrders={RestoredOrders}, ReplayEvents={ReplayEvents}, CheckpointAgeSeconds={CheckpointAgeSeconds}, ReplayHorizonSeconds={ReplayHorizonSeconds}, TotalRecoverySeconds={TotalRecoverySeconds}",
                restoredOrdersCount,
                replayedEvents,
                checkpointAgeSeconds,
                finalReplayHorizonSeconds,
                totalStopwatch.Elapsed.TotalSeconds);
        }
        catch (Exception ex)
        {
            _recoveryStatus.SetFailed();
            _recoveryMetrics.Fail();

            _logger.LogError(
                ex,
                "Application checkpoint recovery failed after replaying {ReplayedEvents} events.",
                replayedEvents);

            throw;
        }
    }

    private void SynchronizeOffsetTracker(
        IReadOnlyDictionary<TopicPartition, long> replayProgressExclusive)
    {
        foreach (var pair in replayProgressExclusive)
        {
            var topicPartition = pair.Key;
            var nextOffset = pair.Value;

            if (nextOffset < 0)
                continue;

            _offsetTracker.MarkProcessed(
                topicPartition.Topic,
                topicPartition.Partition.Value,
                nextOffset);
        }
    }

    private static double CalculateReplayHorizonSeconds(
        AnalyticsCheckpoint checkpoint,
        DateTimeOffset? latestReplayedOccurredAtUtc)
    {
        if (!checkpoint.LastProcessedAtUtc.HasValue ||
            !latestReplayedOccurredAtUtc.HasValue)
        {
            return 0;
        }

        return Math.Max(
            0,
            (latestReplayedOccurredAtUtc.Value - checkpoint.LastProcessedAtUtc.Value).TotalSeconds);
    }

    private async Task<bool> TryEnsureAssignmentAsync(
        IConsumer<string, string> consumer,
        CancellationToken cancellationToken)
    {
        var deadline = DateTimeOffset.UtcNow.AddSeconds(_options.AssignmentTimeoutSeconds);

        while (!cancellationToken.IsCancellationRequested &&
               consumer.Assignment.Count == 0 &&
               DateTimeOffset.UtcNow < deadline)
        {
            consumer.Consume(TimeSpan.FromMilliseconds(_options.ConsumeTimeoutMs));
            await Task.Delay(100, cancellationToken);
        }

        return consumer.Assignment.Count > 0;
    }

    private static bool IsCaughtUp(
        IReadOnlyDictionary<TopicPartition, long> replayProgressExclusive,
        IReadOnlyDictionary<TopicPartition, long> replayUpperBounds)
    {
        foreach (var pair in replayUpperBounds)
        {
            var partition = pair.Key;
            var upperBound = pair.Value;

            if (!replayProgressExclusive.TryGetValue(partition, out var currentExclusive))
                return false;

            if (currentExclusive < upperBound)
                return false;
        }

        return true;
    }
}