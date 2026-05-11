using Confluent.Kafka;
using Contracts;

namespace AnalyticsService.Services;

public sealed class RecoveryReplayBuffer
{
    private readonly Dictionary<Guid, List<RecoveryReplayRecord>> _eventsByOrder = new();

    public void Add(OrderEvent orderEvent, TopicPartitionOffset topicPartitionOffset)
    {
        if (!_eventsByOrder.TryGetValue(orderEvent.OrderId, out var list))
        {
            list = new List<RecoveryReplayRecord>();
            _eventsByOrder[orderEvent.OrderId] = list;
        }

        list.Add(new RecoveryReplayRecord(orderEvent, topicPartitionOffset));
    }

    public IReadOnlyList<RecoveryReplayRecord> BuildOrderedReplay()
    {
        return _eventsByOrder.Values
            .SelectMany(events => events
                .OrderBy(x => x.OrderEvent.OccurredAtUtc)
                .ThenBy(x => x.OrderEvent.EventId)
                .ThenBy(x => x.TopicPartitionOffset.Topic)
                .ThenBy(x => x.TopicPartitionOffset.Partition.Value)
                .ThenBy(x => x.TopicPartitionOffset.Offset.Value))
            .OrderBy(x => x.OrderEvent.OccurredAtUtc)
            .ThenBy(x => x.OrderEvent.OrderId)
            .ThenBy(x => x.OrderEvent.EventId)
            .ThenBy(x => x.TopicPartitionOffset.Topic)
            .ThenBy(x => x.TopicPartitionOffset.Partition.Value)
            .ThenBy(x => x.TopicPartitionOffset.Offset.Value)
            .ToList();
    }

    public IReadOnlyList<RecoveryReplayWindow> BuildWindows(TimeSpan windowSize)
    {
        if (windowSize <= TimeSpan.Zero)
            throw new ArgumentOutOfRangeException(nameof(windowSize), "Replay window size must be positive.");

        var ordered = BuildOrderedReplay();
        if (ordered.Count == 0)
            return Array.Empty<RecoveryReplayWindow>();

        var windows = new List<RecoveryReplayWindow>();

        var minTime = ordered.Min(x => x.OrderEvent.OccurredAtUtc);
        var maxTime = ordered.Max(x => x.OrderEvent.OccurredAtUtc);

        var currentStart = AlignDown(minTime, windowSize);

        while (currentStart <= maxTime)
        {
            var currentEnd = currentStart.Add(windowSize);

            var eventsInWindow = ordered
                .Where(x =>
                    x.OrderEvent.OccurredAtUtc >= currentStart &&
                    x.OrderEvent.OccurredAtUtc < currentEnd)
                .GroupBy(x => x.OrderEvent.OrderId)
                .SelectMany(g => g
                    .OrderBy(x => x.OrderEvent.OccurredAtUtc)
                    .ThenBy(x => x.OrderEvent.EventId)
                    .ThenBy(x => x.TopicPartitionOffset.Topic)
                    .ThenBy(x => x.TopicPartitionOffset.Partition.Value)
                    .ThenBy(x => x.TopicPartitionOffset.Offset.Value))
                .ToList();

            if (eventsInWindow.Count > 0)
            {
                windows.Add(new RecoveryReplayWindow(
                    currentStart,
                    currentEnd,
                    eventsInWindow));
            }

            currentStart = currentEnd;
        }

        return windows;
    }

    public int OrderCount => _eventsByOrder.Count;

    public int EventCount => _eventsByOrder.Values.Sum(x => x.Count);

    private static DateTimeOffset AlignDown(DateTimeOffset value, TimeSpan windowSize)
    {
        var ticks = value.UtcTicks - value.UtcTicks % windowSize.Ticks;
        return new DateTimeOffset(ticks, TimeSpan.Zero);
    }
}