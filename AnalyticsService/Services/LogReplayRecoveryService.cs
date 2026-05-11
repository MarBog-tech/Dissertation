using System.Text.Json;
using AnalyticsService.Options;
using AnalyticsService.Persistence;
using AnalyticsService.State;
using Confluent.Kafka;
using Contracts;
using Microsoft.Extensions.Options;

namespace AnalyticsService.Services;

public sealed class LogReplayRecoveryService
{
    private static readonly JsonSerializerOptions JsonOptions = new(JsonSerializerDefaults.Web);

    private readonly AnalyticsState _state;
    private readonly IntervalMetricsAccumulator _interval;
    private readonly OverallMetricsAccumulator _overall;
    private readonly OffsetTracker _offsetTracker;
    private readonly OrderLifecycleProcessor _processor;
    private readonly ProjectionWriterService _projectionWriter;
    private readonly RecoveryStatusTracker _recoveryStatus;
    private readonly RecoveryOptions _options;
    private readonly RecoveryMetricsReporter _recoveryMetrics;
    private readonly ILogger<LogReplayRecoveryService> _logger;

    public LogReplayRecoveryService(
        AnalyticsState state,
        IntervalMetricsAccumulator interval,
        OverallMetricsAccumulator overall,
        OffsetTracker offsetTracker,
        OrderLifecycleProcessor processor,
        ProjectionWriterService projectionWriter,
        RecoveryStatusTracker recoveryStatus,
        IOptions<RecoveryOptions> options,
        RecoveryMetricsReporter recoveryMetrics,
        ILogger<LogReplayRecoveryService> logger)
    {
        _state = state;
        _interval = interval;
        _overall = overall;
        _offsetTracker = offsetTracker;
        _processor = processor;
        _projectionWriter = projectionWriter;
        _recoveryStatus = recoveryStatus;
        _options = options.Value;
        _recoveryMetrics = recoveryMetrics;
        _logger = logger;
    }

    public async Task RunStartupRecoveryIfNeededAsync(
        IConsumer<string, string> consumer,
        CancellationToken cancellationToken)
    {
        if (string.Equals(_options.Mode, "None", StringComparison.OrdinalIgnoreCase))
        {
            _recoveryStatus.SetLive();
            _recoveryMetrics.MarkLive();
            return;
        }

        var recoveryStartedAtUtc = DateTimeOffset.UtcNow;

        var hasAssignment = await TryEnsureAssignmentAsync(consumer, cancellationToken);
        if (!hasAssignment)
        {
            _recoveryStatus.SetLive();
            _recoveryMetrics.MarkLive();
            _logger.LogWarning("Kafka partition assignment was not received during startup. Service will continue in live mode.");
            return;
        }

        var assignments = consumer.Assignment.ToArray();
        if (assignments.Length == 0)
        {
            _recoveryStatus.SetLive();
            _recoveryMetrics.MarkLive();
            return;
        }

        var replayUpperBounds = assignments.ToDictionary(
            tp => tp,
            tp => consumer.QueryWatermarkOffsets(
                tp,
                TimeSpan.FromSeconds(_options.WatermarkTimeoutSeconds)).High.Value);

        if (replayUpperBounds.Values.All(high => high == 0))
        {
            _recoveryStatus.SetLive();
            _recoveryMetrics.MarkLive();
            return;
        }

        await RunReplayAsync(
            consumer,
            assignments,
            replayUpperBounds,
            recoveryStartedAtUtc,
            cancellationToken);
    }

    private async Task RunReplayAsync(
        IConsumer<string, string> consumer,
        TopicPartition[] assignments,
        IReadOnlyDictionary<TopicPartition, long> replayUpperBounds,
        DateTimeOffset recoveryStartedAtUtc,
        CancellationToken cancellationToken)
    {
        long replayedEvents = 0;
        DateTimeOffset? latestReplayedOccurredAtUtc = null;

        var totalStopwatch = System.Diagnostics.Stopwatch.StartNew();
        var restoreStopwatch = new System.Diagnostics.Stopwatch();
        var validationStopwatch = new System.Diagnostics.Stopwatch();

        try
        {
            _recoveryStatus.SetPreparing();
            _recoveryMetrics.Begin("log_replay");

            var totalReplayEvents = replayUpperBounds.Values.Sum();

            _logger.LogInformation(
                "Startup log replay recovery has begun. AssignedPartitions={PartitionCount}, TotalUpperBoundEvents={TotalUpperBoundEvents}",
                assignments.Length,
                totalReplayEvents);

            foreach (var tp in assignments)
            {
                consumer.Seek(new TopicPartitionOffset(tp, Offset.Beginning));
            }

            _recoveryStatus.SetReplay();
            _recoveryMetrics.SetPhase(RecoveryPhaseCodes.Replay);

            var buffer = new RecoveryReplayBuffer();

            var replayProgressExclusive = assignments.ToDictionary(
                tp => tp,
                _ => 0L);

            restoreStopwatch.Start();

            while (!cancellationToken.IsCancellationRequested &&
                   !IsCaughtUp(replayProgressExclusive, replayUpperBounds))
            {
                var consumeResult = consumer.Consume(TimeSpan.FromMilliseconds(_options.ConsumeTimeoutMs));
                if (consumeResult is null)
                    continue;

                if (!replayUpperBounds.TryGetValue(consumeResult.TopicPartition, out var upperBound))
                    continue;

                if (consumeResult.Offset.Value >= upperBound)
                    continue;

                var orderEvent = JsonSerializer.Deserialize<OrderEvent>(
                    consumeResult.Message.Value,
                    JsonOptions);

                if (orderEvent is null)
                    throw new InvalidOperationException(
                        $"Null or invalid event encountered during log replay at {consumeResult.TopicPartitionOffset}.");

                buffer.Add(orderEvent, consumeResult.TopicPartitionOffset);

                replayProgressExclusive[consumeResult.TopicPartition] =
                    consumeResult.Offset.Value + 1;

                replayedEvents++;

                if (!latestReplayedOccurredAtUtc.HasValue ||
                    orderEvent.OccurredAtUtc > latestReplayedOccurredAtUtc)
                {
                    latestReplayedOccurredAtUtc = orderEvent.OccurredAtUtc;
                }

                if (replayedEvents % 25 == 0 || replayedEvents == totalReplayEvents)
                {
                    var progress = totalReplayEvents == 0
                        ? 100
                        : 20 + 60.0 * replayedEvents / totalReplayEvents;

                    _recoveryMetrics.UpdateProgress(
                        replayedEvents,
                        restoredOrders: 0,
                        restoredProblemOrders: 0,
                        progressPercent: progress,
                        checkpointAgeSeconds: 0,
                        replayHorizonSeconds: 0);
                }
            }

            _state.Reset();
            _overall.ResetCounters();
            _offsetTracker.Reset();

            _state.Write(() => _interval.Reset(DateTimeOffset.UtcNow));

            var windows = buffer.BuildWindows(TimeSpan.FromSeconds(_options.ReplayWindowSeconds));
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

                var restoredOrders = _state.Read(() =>
                    _state.ActiveOrders.Count + _state.FinishedOrders.Count);

                var restoredProblemOrders = _state.Read(() =>
                    _state.ActiveOrders.Values
                        .Concat(_state.FinishedOrders.Values)
                        .Count(x => x.HasProblem));

                var progress = totalWindows == 0
                    ? 90
                    : 80 + 10.0 * processedWindows / totalWindows;

                _recoveryMetrics.UpdateProgress(
                    replayedEvents,
                    restoredOrders,
                    restoredProblemOrders,
                    progressPercent: progress,
                    checkpointAgeSeconds: 0,
                    replayHorizonSeconds: 0);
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

            _recoveryStatus.SetLive();

            _recoveryMetrics.Complete(
                replayedEvents,
                restoredOrdersCount,
                restoredProblemOrdersCount,
                checkpointAgeSeconds: 0,
                replayHorizonSeconds: 0,
                detectionSeconds: 0,
                startupSeconds: 0,
                restoreSeconds: restoreStopwatch.Elapsed.TotalSeconds,
                validationSeconds: validationStopwatch.Elapsed.TotalSeconds);

            _logger.LogInformation(
                "Startup log replay recovery completed successfully. ReplayedEvents={ReplayedEvents}, RestoredOrders={RestoredOrders}, TotalRecoverySeconds={TotalRecoverySeconds}",
                replayedEvents,
                restoredOrdersCount,
                totalStopwatch.Elapsed.TotalSeconds);
        }
        catch (Exception ex)
        {
            _recoveryStatus.SetFailed();
            _recoveryMetrics.Fail();

            _logger.LogError(
                ex,
                "Startup log replay recovery failed after replaying {ReplayedEvents} events.",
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

            if (upperBound == 0)
                continue;

            if (!replayProgressExclusive.TryGetValue(partition, out var currentExclusive))
                return false;

            if (currentExclusive < upperBound)
                return false;
        }

        return true;
    }
}