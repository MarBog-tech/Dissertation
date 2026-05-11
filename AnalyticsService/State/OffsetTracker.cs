using Confluent.Kafka;

namespace AnalyticsService.State;

public sealed class OffsetTracker
{
    private readonly object _sync = new();
    private readonly Dictionary<string, long> _nextOffsets = new();

    public void MarkProcessed(TopicPartitionOffset topicPartitionOffset)
    {
        var nextOffset = topicPartitionOffset.Offset.Value + 1;

        MarkProcessed(
            topicPartitionOffset.Topic,
            topicPartitionOffset.Partition.Value,
            nextOffset);
    }

    public void MarkProcessed(string topic, int partition, long nextOffset)
    {
        if (string.IsNullOrWhiteSpace(topic))
            throw new ArgumentException("Topic must not be null or empty.", nameof(topic));

        if (partition < 0)
            throw new ArgumentOutOfRangeException(nameof(partition), "Partition must be non-negative.");

        if (nextOffset < 0)
            throw new ArgumentOutOfRangeException(nameof(nextOffset), "Next offset must be non-negative.");

        lock (_sync)
        {
            var key = BuildKey(topic, partition);

            if (_nextOffsets.TryGetValue(key, out var currentNextOffset))
            {
                if (nextOffset > currentNextOffset)
                    _nextOffsets[key] = nextOffset;
            }
            else
            {
                _nextOffsets[key] = nextOffset;
            }
        }
    }

    public IReadOnlyDictionary<string, long> Snapshot()
    {
        lock (_sync)
        {
            return new Dictionary<string, long>(_nextOffsets);
        }
    }

    public void Restore(IReadOnlyDictionary<string, long> offsets)
    {
        lock (_sync)
        {
            _nextOffsets.Clear();

            foreach (var pair in offsets)
            {
                if (string.IsNullOrWhiteSpace(pair.Key))
                    continue;

                if (pair.Value < 0)
                    continue;

                _nextOffsets[pair.Key] = pair.Value;
            }
        }
    }

    public long? TryGetNextOffset(string topic, int partition)
    {
        lock (_sync)
        {
            return _nextOffsets.TryGetValue(BuildKey(topic, partition), out var value)
                ? value
                : null;
        }
    }

    public void Reset()
    {
        lock (_sync)
        {
            _nextOffsets.Clear();
        }
    }

    public static string BuildKey(string topic, int partition) => $"{topic}|{partition}";
}