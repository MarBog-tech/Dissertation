namespace Contracts;

public sealed record OrderEvent
{
    public Guid EventId { get; init; }
    public Guid OrderId { get; init; }

    public string CustomerId { get; init; } = string.Empty;
    public string Category { get; init; } = string.Empty;
    public string Region { get; init; } = string.Empty;

    public decimal Amount { get; init; }

    public DateTimeOffset OccurredAtUtc { get; init; }
    public DateTimeOffset ProducedAtUtc { get; init; }

    public OrderEventType EventType { get; init; }

    public PaymentStatus PaymentStatus { get; init; }
    public InventoryStatus InventoryStatus { get; init; }
    public DeliveryStatus DeliveryStatus { get; init; }
}