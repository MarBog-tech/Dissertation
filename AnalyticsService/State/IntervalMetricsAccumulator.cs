using AnalyticsService.Domain;

namespace AnalyticsService.State;

public sealed class IntervalMetricsAccumulator
{
    public DateTimeOffset WindowStartedAtUtc { get; set; } = DateTimeOffset.UtcNow;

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

    public long SlaViolationsTotal { get; set; }

    public void Reset(DateTimeOffset newWindowStartUtc)
    {
        WindowStartedAtUtc = newWindowStartUtc;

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

        SlaViolationsTotal = 0;
    }

    public void Drain(MetricsSnapshot snapshot)
    {
        WindowStartedAtUtc = snapshot.SnapshotTimeUtc;

        TotalProcessedEvents = Subtract(TotalProcessedEvents, snapshot.TotalProcessedEvents);

        TotalCreated = Subtract(TotalCreated, snapshot.TotalCreated);
        TotalReserved = Subtract(TotalReserved, snapshot.TotalReserved);
        TotalInventoryFailed = Subtract(TotalInventoryFailed, snapshot.TotalInventoryFailed);
        TotalPaid = Subtract(TotalPaid, snapshot.TotalPaid);
        TotalCompleted = Subtract(TotalCompleted, snapshot.TotalCompleted);
        TotalShipped = Subtract(TotalShipped, snapshot.TotalShipped);
        TotalDelivered = Subtract(TotalDelivered, snapshot.TotalDelivered);
        TotalCancelled = Subtract(TotalCancelled, snapshot.TotalCancelled);
        TotalReturned = Subtract(TotalReturned, snapshot.TotalReturned);

        SumCreateToReserveSeconds = Subtract(SumCreateToReserveSeconds, snapshot.SumCreateToReserveSeconds);
        CountCreateToReserve = Subtract(CountCreateToReserve, snapshot.CountCreateToReserve);

        SumReserveToPaySeconds = Subtract(SumReserveToPaySeconds, snapshot.SumReserveToPaySeconds);
        CountReserveToPay = Subtract(CountReserveToPay, snapshot.CountReserveToPay);

        SumPayToCompleteSeconds = Subtract(SumPayToCompleteSeconds, snapshot.SumPayToCompleteSeconds);
        CountPayToComplete = Subtract(CountPayToComplete, snapshot.CountPayToComplete);

        SumCompleteToShipSeconds = Subtract(SumCompleteToShipSeconds, snapshot.SumCompleteToShipSeconds);
        CountCompleteToShip = Subtract(CountCompleteToShip, snapshot.CountCompleteToShip);

        SumShipToDeliverSeconds = Subtract(SumShipToDeliverSeconds, snapshot.SumShipToDeliverSeconds);
        CountShipToDeliver = Subtract(CountShipToDeliver, snapshot.CountShipToDeliver);

        SlaViolationsTotal = Subtract(SlaViolationsTotal, snapshot.SlaViolationsTotal);
    }

    private static long Subtract(long current, long amount) => Math.Max(0L, current - amount);
}