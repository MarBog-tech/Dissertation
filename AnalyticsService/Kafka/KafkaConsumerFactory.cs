using AnalyticsService.Options;
using Confluent.Kafka;

namespace AnalyticsService.Kafka;

public static class KafkaConsumerFactory
{
    public static IConsumer<string, string> Create(KafkaOptions options)
    {
        var config = BuildConfig(options);
        return new ConsumerBuilder<string, string>(config).Build();
    }

    private static ConsumerConfig BuildConfig(KafkaOptions options)
    {
        return new ConsumerConfig
        {
            BootstrapServers = options.BootstrapServers,
            GroupId = options.GroupId,
            AutoOffsetReset = ParseOffsetReset(options.AutoOffsetReset),
            EnableAutoCommit = false
        };
    }

    private static AutoOffsetReset ParseOffsetReset(string value)
    {
        return Enum.TryParse<AutoOffsetReset>(value, ignoreCase: true, out var parsed)
            ? parsed
            : AutoOffsetReset.Earliest;
    }
}