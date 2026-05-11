namespace OrderEventGenerator;

public sealed class GeneratorOptions
{
    public string KafkaBootstrapServers { get; set; } = "localhost:9092";

    public int TotalOrders { get; set; } = 40;

    public int MinDelayMsBetweenEvents { get; set; } = 150;
    public int MaxDelayMsBetweenEvents { get; set; } = 400;

    public int MinDelayMsBetweenOrders { get; set; } = 300;
    public int MaxDelayMsBetweenOrders { get; set; } = 1500;

    public int StartupDelayMs { get; set; } = 5000;

    public int KafkaReadyTimeoutSeconds { get; set; } = 30;
    public int KafkaReadyRetryDelayMs { get; set; } = 1000;

    public int? RandomSeed { get; set; }

    public int MinAmountCents { get; set; } = 1000;
    public int MaxAmountCents { get; set; } = 50000;
}