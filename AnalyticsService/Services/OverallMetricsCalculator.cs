using AnalyticsService.Domain;
using AnalyticsService.State;

namespace AnalyticsService.Services;

public sealed class OverallMetricsCalculator
{
    private readonly AnalyticsState _state;
    private readonly OverallMetricsAccumulator _overall;

    public OverallMetricsCalculator(AnalyticsState state, OverallMetricsAccumulator overall)
    {
        _state = state;
        _overall = overall;
    }

    public OverallMetricsSummary BuildSummary()
    {
        return _state.Read(() =>
        {
            var allOrders = _state.ActiveOrders.Values.Concat(_state.FinishedOrders.Values).ToList();

            return new OverallMetricsSummary
            {
                StartedAtUtc = _overall.StartedAtUtc,
                TotalProcessedEvents = _overall.TotalProcessedEvents,

                ActiveOrders = _state.ActiveOrders.Count,
                FinishedOrders = _state.FinishedOrders.Count,

                TotalCreated = _overall.TotalCreated,
                TotalReserved = _overall.TotalReserved,
                TotalInventoryFailed = _overall.TotalInventoryFailed,
                TotalPaid = _overall.TotalPaid,
                TotalCompleted = _overall.TotalCompleted,
                TotalShipped = _overall.TotalShipped,
                TotalDelivered = _overall.TotalDelivered,
                TotalCancelled = _overall.TotalCancelled,
                TotalReturned = _overall.TotalReturned,

                OrdersWithProblem = allOrders.Count(x => x.HasProblem),
                TotalSlaViolations = _overall.TotalSlaViolations,

                AvgCreateToReserveSeconds = MetricsMath.SafeAverage(_overall.SumCreateToReserveSeconds, _overall.CountCreateToReserve),
                AvgReserveToPaySeconds = MetricsMath.SafeAverage(_overall.SumReserveToPaySeconds, _overall.CountReserveToPay),
                AvgPayToCompleteSeconds = MetricsMath.SafeAverage(_overall.SumPayToCompleteSeconds, _overall.CountPayToComplete),
                AvgCompleteToShipSeconds = MetricsMath.SafeAverage(_overall.SumCompleteToShipSeconds, _overall.CountCompleteToShip),
                AvgShipToDeliverSeconds = MetricsMath.SafeAverage(_overall.SumShipToDeliverSeconds, _overall.CountShipToDeliver),

                LastProcessedAtUtc = _state.LastProcessedAtUtc
            };
        });
    }
}