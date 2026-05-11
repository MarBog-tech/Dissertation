using AnalyticsService.Domain;

namespace AnalyticsService.State;

public sealed class OverallMetricsAccumulator
{
    public DateTimeOffset StartedAtUtc { get; private set; } = DateTimeOffset.UtcNow;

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

    public void ResetCounters()
    {
        TotalProcessedEvents = 0;

        TotalCreated = 0;
        TotalReserved = 0;
        TotalInventoryFailed = 0;
        TotalPaid = 0;
        TotalCompleted = 0;
        TotalShipped = 0;
        TotalDelivered = 0;
        TotalCancelled = 0;
        TotalReturned = 0;

        SumCreateToReserveSeconds = 0;
        CountCreateToReserve = 0;

        SumReserveToPaySeconds = 0;
        CountReserveToPay = 0;

        SumPayToCompleteSeconds = 0;
        CountPayToComplete = 0;

        SumCompleteToShipSeconds = 0;
        CountCompleteToShip = 0;

        SumShipToDeliverSeconds = 0;
        CountShipToDeliver = 0;

        TotalSlaViolations = 0;
    }

    public void RestoreFromSnapshot(OverallMetricsAccumulatorSnapshot snapshot)
    {
        StartedAtUtc = snapshot.StartedAtUtc;

        TotalProcessedEvents = snapshot.TotalProcessedEvents;

        TotalCreated = snapshot.TotalCreated;
        TotalReserved = snapshot.TotalReserved;
        TotalInventoryFailed = snapshot.TotalInventoryFailed;
        TotalPaid = snapshot.TotalPaid;
        TotalCompleted = snapshot.TotalCompleted;
        TotalShipped = snapshot.TotalShipped;
        TotalDelivered = snapshot.TotalDelivered;
        TotalCancelled = snapshot.TotalCancelled;
        TotalReturned = snapshot.TotalReturned;

        SumCreateToReserveSeconds = snapshot.SumCreateToReserveSeconds;
        CountCreateToReserve = snapshot.CountCreateToReserve;

        SumReserveToPaySeconds = snapshot.SumReserveToPaySeconds;
        CountReserveToPay = snapshot.CountReserveToPay;

        SumPayToCompleteSeconds = snapshot.SumPayToCompleteSeconds;
        CountPayToComplete = snapshot.CountPayToComplete;

        SumCompleteToShipSeconds = snapshot.SumCompleteToShipSeconds;
        CountCompleteToShip = snapshot.CountCompleteToShip;

        SumShipToDeliverSeconds = snapshot.SumShipToDeliverSeconds;
        CountShipToDeliver = snapshot.CountShipToDeliver;

        TotalSlaViolations = snapshot.TotalSlaViolations;
    }
}