using AnalyticsService.Domain;
using AnalyticsService.State;

namespace AnalyticsService.Services;

public sealed class MetricsCalculator
{
    private readonly AnalyticsState _state;
    private readonly IntervalMetricsAccumulator _interval;

    public MetricsCalculator(AnalyticsState state, IntervalMetricsAccumulator interval)
    {
        _state = state;
        _interval = interval;
    }

    public MetricsSnapshot BuildSnapshot()
    {
        return _state.Read(() =>
        {
            var allOrders = _state.ActiveOrders.Values.Concat(_state.FinishedOrders.Values).ToList();

            return new MetricsSnapshot
            {
                SnapshotTimeUtc = DateTimeOffset.UtcNow,

                TotalProcessedEvents = _interval.TotalProcessedEvents,

                ActiveOrders = _state.ActiveOrders.Count,
                FinishedOrders = _state.FinishedOrders.Count,

                TotalCreated = _interval.TotalCreated,
                TotalReserved = _interval.TotalReserved,
                TotalInventoryFailed = _interval.TotalInventoryFailed,
                TotalPaid = _interval.TotalPaid,
                TotalCompleted = _interval.TotalCompleted,
                TotalShipped = _interval.TotalShipped,
                TotalDelivered = _interval.TotalDelivered,
                TotalCancelled = _interval.TotalCancelled,
                TotalReturned = _interval.TotalReturned,

                OrdersWithProblem = allOrders.Count(x => x.HasProblem),
                SlaViolationsTotal = (int)_interval.SlaViolationsTotal,

                SumCreateToReserveSeconds = _interval.SumCreateToReserveSeconds,
                CountCreateToReserve = _interval.CountCreateToReserve,
                AvgCreateToReserveSeconds = MetricsMath.SafeAverage(_interval.SumCreateToReserveSeconds, _interval.CountCreateToReserve),

                SumReserveToPaySeconds = _interval.SumReserveToPaySeconds,
                CountReserveToPay = _interval.CountReserveToPay,
                AvgReserveToPaySeconds = MetricsMath.SafeAverage(_interval.SumReserveToPaySeconds, _interval.CountReserveToPay),

                SumPayToCompleteSeconds = _interval.SumPayToCompleteSeconds,
                CountPayToComplete = _interval.CountPayToComplete,
                AvgPayToCompleteSeconds = MetricsMath.SafeAverage(_interval.SumPayToCompleteSeconds, _interval.CountPayToComplete),

                SumCompleteToShipSeconds = _interval.SumCompleteToShipSeconds,
                CountCompleteToShip = _interval.CountCompleteToShip,
                AvgCompleteToShipSeconds = MetricsMath.SafeAverage(_interval.SumCompleteToShipSeconds, _interval.CountCompleteToShip),

                SumShipToDeliverSeconds = _interval.SumShipToDeliverSeconds,
                CountShipToDeliver = _interval.CountShipToDeliver,
                AvgShipToDeliverSeconds = MetricsMath.SafeAverage(_interval.SumShipToDeliverSeconds, _interval.CountShipToDeliver),

                LastProcessedAtUtc = _state.LastProcessedAtUtc
            };
        });
    }
}