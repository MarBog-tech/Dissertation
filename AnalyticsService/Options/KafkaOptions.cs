namespace AnalyticsService.Options;

public sealed class KafkaOptions
{
    public string BootstrapServers { get; set; } = "localhost:9092";
    public string GroupId { get; set; } = "analytics-service-group";
    public string AutoOffsetReset { get; set; } = "Earliest";
    
    public static readonly string[] DefaultTopics =
    [
        "orders.created",
        "orders.inventory.reserved",
        "orders.inventory.failed",
        "orders.inventory.released",
        "orders.paid",
        "orders.payment.refund.initiated",
        "orders.payment.refunded",
        "orders.completed",
        "orders.shipped",
        "orders.delivered",
        "orders.cancelled",
        "orders.returned"
    ];

    public string[] Topics { get; set; } = DefaultTopics;
}