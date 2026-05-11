namespace AnalyticsService.Domain;

public sealed class OrderRuntimeState
{
    public Guid OrderId { get; set; }
    public string CustomerId { get; set; } = string.Empty;
    public string Category { get; set; } = string.Empty;
    public string Region { get; set; } = string.Empty;
    public decimal Amount { get; set; }

    public DateTimeOffset? CreatedAtUtc { get; set; }
    public DateTimeOffset? ReservedAtUtc { get; set; }
    public DateTimeOffset? InventoryFailedAtUtc { get; set; }
    public DateTimeOffset? PaidAtUtc { get; set; }
    public DateTimeOffset? CompletedAtUtc { get; set; }
    public DateTimeOffset? ShippedAtUtc { get; set; }
    public DateTimeOffset? DeliveredAtUtc { get; set; }
    public DateTimeOffset? CancelledAtUtc { get; set; }
    public DateTimeOffset? ReturnedAtUtc { get; set; }

    public DateTimeOffset? LastEventAtUtc { get; set; }

    public OrderLifecycleStatus CurrentStatus { get; set; } = OrderLifecycleStatus.Unknown;

    public List<OrderProblemRecord> Problems { get; } = new();
    public List<SlaViolationRecord> SlaViolations { get; } = new();

    public bool HasProblem => Problems.Count != 0;

    public bool IsTerminal =>
        CurrentStatus is OrderLifecycleStatus.InventoryFailed
            or OrderLifecycleStatus.Cancelled
            or OrderLifecycleStatus.Returned;
}