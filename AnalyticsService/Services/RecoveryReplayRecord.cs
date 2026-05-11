using Confluent.Kafka;
using Contracts;

namespace AnalyticsService.Services;

public sealed record RecoveryReplayRecord(
    OrderEvent OrderEvent,
    TopicPartitionOffset TopicPartitionOffset)
{
    public TopicPartition TopicPartition => TopicPartitionOffset.TopicPartition;

    public long Offset => TopicPartitionOffset.Offset.Value;

    public long NextOffset => TopicPartitionOffset.Offset.Value + 1;
}