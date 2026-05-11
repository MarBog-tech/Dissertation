namespace AnalyticsService.Domain;

public sealed class MetricsSnapshot
{
    public DateTimeOffset SnapshotTimeUtc { get; init; }

    public long TotalProcessedEvents { get; init; }

    public int ActiveOrders { get; init; }
    public int FinishedOrders { get; init; }

    public long TotalCreated { get; init; }
    public long TotalReserved { get; init; }
    public long TotalInventoryFailed { get; init; }
    public long TotalPaid { get; init; }
    public long TotalCompleted { get; init; }
    public long TotalShipped { get; init; }
    public long TotalDelivered { get; init; }
    public long TotalCancelled { get; init; }
    public long TotalReturned { get; init; }

    public int OrdersWithProblem { get; init; }
    public int SlaViolationsTotal { get; init; }

    public long SumCreateToReserveSeconds { get; init; }
    public long CountCreateToReserve { get; init; }
    public double AvgCreateToReserveSeconds { get; init; }

    public long SumReserveToPaySeconds { get; init; }
    public long CountReserveToPay { get; init; }
    public double AvgReserveToPaySeconds { get; init; }

    public long SumPayToCompleteSeconds { get; init; }
    public long CountPayToComplete { get; init; }
    public double AvgPayToCompleteSeconds { get; init; }

    public long SumCompleteToShipSeconds { get; init; }
    public long CountCompleteToShip { get; init; }
    public double AvgCompleteToShipSeconds { get; init; }

    public long SumShipToDeliverSeconds { get; init; }
    public long CountShipToDeliver { get; init; }
    public double AvgShipToDeliverSeconds { get; init; }

    public DateTimeOffset? LastProcessedAtUtc { get; init; }
}