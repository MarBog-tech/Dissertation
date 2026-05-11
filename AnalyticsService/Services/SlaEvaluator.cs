using AnalyticsService.Domain;
using AnalyticsService.Options;
using Microsoft.Extensions.Options;

namespace AnalyticsService.Services;

public sealed class SlaEvaluator
{
    private readonly SlaOptions _options;

    public SlaEvaluator(IOptions<SlaOptions> options)
    {
        _options = options.Value;
    }

    public IReadOnlyCollection<SlaViolationRecord> Evaluate(OrderRuntimeState order, DateTimeOffset nowUtc)
    {
        var result = new List<SlaViolationRecord>();

        TryAdd(result, order, SlaStage.CreateToReserve, _options.CreateToReserveSeconds, order.CreatedAtUtc, order.ReservedAtUtc, OrderLifecycleStatus.Created, nowUtc);
        TryAdd(result, order, SlaStage.ReserveToPay, _options.ReserveToPaySeconds, order.ReservedAtUtc, order.PaidAtUtc, OrderLifecycleStatus.InventoryReserved, nowUtc);
        TryAdd(result, order, SlaStage.PayToComplete, _options.PayToCompleteSeconds, order.PaidAtUtc, order.CompletedAtUtc, OrderLifecycleStatus.Paid, nowUtc);
        TryAdd(result, order, SlaStage.CompleteToShip, _options.CompleteToShipSeconds, order.CompletedAtUtc, order.ShippedAtUtc, OrderLifecycleStatus.Completed, nowUtc);
        TryAdd(result, order, SlaStage.ShipToDeliver, _options.ShipToDeliverSeconds, order.ShippedAtUtc, order.DeliveredAtUtc, OrderLifecycleStatus.Shipped, nowUtc);

        return result;
    }

    private static void TryAdd(
        List<SlaViolationRecord> target,
        OrderRuntimeState order,
        SlaStage stage,
        int expectedSeconds,
        DateTimeOffset? from,
        DateTimeOffset? to,
        OrderLifecycleStatus waitingStatus,
        DateTimeOffset nowUtc)
    {
        if (!from.HasValue)
            return;

        int actualDurationSeconds;

        if (to.HasValue)
        {
            actualDurationSeconds = (int)(to.Value - from.Value).TotalSeconds;
        }
        else if (order.CurrentStatus == waitingStatus)
        {
            actualDurationSeconds = (int)(nowUtc - from.Value).TotalSeconds;
        }
        else
        {
            return;
        }

        if (actualDurationSeconds <= expectedSeconds)
            return;

        target.Add(new SlaViolationRecord
        {
            OrderId = order.OrderId,
            Stage = stage,
            ExpectedThresholdSeconds = expectedSeconds,
            ActualDurationSeconds = actualDurationSeconds,
            ExceededBySeconds = actualDurationSeconds - expectedSeconds,
            DetectedAtUtc = nowUtc,
            Category = order.Category,
            Region = order.Region,
            Severity = ResolveSeverity(actualDurationSeconds - expectedSeconds)
        });
    }

    private static ProblemSeverity ResolveSeverity(int exceededBySeconds)
    {
        if (exceededBySeconds >= 20) return ProblemSeverity.High;
        if (exceededBySeconds >= 10) return ProblemSeverity.Medium;
        return ProblemSeverity.Low;
    }
}