namespace AnalyticsService.Domain;

public sealed class OverallMetricsSummary
{
    public DateTimeOffset StartedAtUtc { get; init; }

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
    public long TotalSlaViolations { get; init; }

    public double AvgCreateToReserveSeconds { get; init; }
    public double AvgReserveToPaySeconds { get; init; }
    public double AvgPayToCompleteSeconds { get; init; }
    public double AvgCompleteToShipSeconds { get; init; }
    public double AvgShipToDeliverSeconds { get; init; }

    public DateTimeOffset? LastProcessedAtUtc { get; init; }
}