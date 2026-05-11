using Microsoft.Extensions.Logging;

namespace AnalyticsService.Services;

public sealed class AnalyticsSnapshotPrinter
{
    private readonly OverallMetricsCalculator _overallMetricsCalculator;
    private readonly PrometheusMetrics _prometheusMetrics;
    private readonly ILogger<AnalyticsSnapshotPrinter> _logger;

    public AnalyticsSnapshotPrinter(
        OverallMetricsCalculator overallMetricsCalculator,
        PrometheusMetrics prometheusMetrics,
        ILogger<AnalyticsSnapshotPrinter> logger)
    {
        _overallMetricsCalculator = overallMetricsCalculator;
        _prometheusMetrics = prometheusMetrics;
        _logger = logger;
    }

    public void Print()
    {
        var m = _overallMetricsCalculator.BuildSummary();

        _prometheusMetrics.AvgCreateToReserveSeconds.Set(m.AvgCreateToReserveSeconds);
        _prometheusMetrics.AvgReserveToPaySeconds.Set(m.AvgReserveToPaySeconds);
        _prometheusMetrics.AvgPayToCompleteSeconds.Set(m.AvgPayToCompleteSeconds);
        _prometheusMetrics.AvgCompleteToShipSeconds.Set(m.AvgCompleteToShipSeconds);
        _prometheusMetrics.AvgShipToDeliverSeconds.Set(m.AvgShipToDeliverSeconds);

        _logger.LogInformation(
            """
            ===== Overall Analytics Summary =====
            StartedAtUtc: {StartedAtUtc}
            ProcessedEvents: {ProcessedEvents}
            ActiveOrders: {ActiveOrders}
            FinishedOrders: {FinishedOrders}

            Created: {Created}
            Reserved: {Reserved}
            InventoryFailed: {InventoryFailed}
            Paid: {Paid}
            Completed: {Completed}
            Shipped: {Shipped}
            Delivered: {Delivered}
            Cancelled: {Cancelled}
            Returned: {Returned}

            OrdersWithProblem: {OrdersWithProblem}
            TotalSlaViolations: {TotalSlaViolations}

            AvgCreateToReserveSeconds: {AvgCreateToReserveSeconds:F2}
            AvgReserveToPaySeconds: {AvgReserveToPaySeconds:F2}
            AvgPayToCompleteSeconds: {AvgPayToCompleteSeconds:F2}
            AvgCompleteToShipSeconds: {AvgCompleteToShipSeconds:F2}
            AvgShipToDeliverSeconds: {AvgShipToDeliverSeconds:F2}

            LastProcessedAtUtc: {LastProcessedAtUtc}
            ====================================
            """,
            m.StartedAtUtc,
            m.TotalProcessedEvents,
            m.ActiveOrders,
            m.FinishedOrders,
            m.TotalCreated,
            m.TotalReserved,
            m.TotalInventoryFailed,
            m.TotalPaid,
            m.TotalCompleted,
            m.TotalShipped,
            m.TotalDelivered,
            m.TotalCancelled,
            m.TotalReturned,
            m.OrdersWithProblem,
            m.TotalSlaViolations,
            m.AvgCreateToReserveSeconds,
            m.AvgReserveToPaySeconds,
            m.AvgPayToCompleteSeconds,
            m.AvgCompleteToShipSeconds,
            m.AvgShipToDeliverSeconds,
            m.LastProcessedAtUtc);
    }
}