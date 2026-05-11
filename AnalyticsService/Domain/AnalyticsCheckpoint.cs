namespace AnalyticsService.Domain;

public sealed class AnalyticsCheckpoint
{
    public string Version { get; set; } = "1.0";
    public DateTimeOffset CreatedAtUtc { get; set; }

    public Dictionary<string, long> NextOffsets { get; set; } = new();

    public DateTimeOffset? LastProcessedAtUtc { get; set; }

    public OverallMetricsAccumulatorSnapshot Overall { get; set; } = new();

    public List<OrderRuntimeStateSnapshot> ActiveOrders { get; set; } = new();
    public List<OrderRuntimeStateSnapshot> FinishedOrders { get; set; } = new();
}

public sealed class OverallMetricsAccumulatorSnapshot
{
    public DateTimeOffset StartedAtUtc { get; set; }

    public long TotalProcessedEvents { get; set; }

    public long TotalCreated { get; set; }
    public long TotalReserved { get; set; }
    public long TotalInventoryFailed { get; set; }
    public long TotalPaid { get; set; }
    public long TotalCompleted { get; set; }
    public long TotalShipped { get; set; }
    public long TotalDelivered { get; set; }
    public long TotalCancelled { get; set; }
    public long TotalReturned { get; set; }

    public long SumCreateToReserveSeconds { get; set; }
    public long CountCreateToReserve { get; set; }

    public long SumReserveToPaySeconds { get; set; }
    public long CountReserveToPay { get; set; }

    public long SumPayToCompleteSeconds { get; set; }
    public long CountPayToComplete { get; set; }

    public long SumCompleteToShipSeconds { get; set; }
    public long CountCompleteToShip { get; set; }

    public long SumShipToDeliverSeconds { get; set; }
    public long CountShipToDeliver { get; set; }

    public long TotalSlaViolations { get; set; }
}

public sealed class OrderRuntimeStateSnapshot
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

    public OrderLifecycleStatus CurrentStatus { get; set; }

    public List<OrderProblemRecord> Problems { get; set; } = new();
    public List<SlaViolationRecord> SlaViolations { get; set; } = new();
}