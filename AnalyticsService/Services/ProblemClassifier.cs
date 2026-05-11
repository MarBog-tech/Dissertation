using AnalyticsService.Domain;

namespace AnalyticsService.Services;

public sealed class ProblemClassifier
{
    public void ApplyTransitionProblems(OrderRuntimeState order)
    {
        if (order.CurrentStatus == OrderLifecycleStatus.InventoryFailed)
        {
            AddProblem(order, ProblemType.InventoryFailure, ProblemSeverity.Medium,
                "Не вдалося зарезервувати товар.");
        }

        if (order.CurrentStatus == OrderLifecycleStatus.Cancelled && order.PaidAtUtc.HasValue)
        {
            AddProblem(order, ProblemType.CancelledAfterPayment, ProblemSeverity.High,
                "Замовлення скасовано після підтвердження оплати.");
        }
        else if (order.CurrentStatus == OrderLifecycleStatus.Cancelled && order.ReservedAtUtc.HasValue)
        {
            AddProblem(order, ProblemType.CancelledAfterReservation, ProblemSeverity.Medium,
                "Замовлення скасовано після резервування товару.");
        }

        if (order.CurrentStatus == OrderLifecycleStatus.Returned && order.DeliveredAtUtc.HasValue)
        {
            AddProblem(order, ProblemType.ReturnedAfterDelivery, ProblemSeverity.Low,
                "Замовлення повернено після доставки.");
        }
    }

    public IReadOnlyList<SlaViolationRecord> MergeSlaViolations(OrderRuntimeState order, IEnumerable<SlaViolationRecord> violations)
    {
        var added = new List<SlaViolationRecord>();

        foreach (var violation in violations)
        {
            if (order.SlaViolations.Any(v => v.Stage == violation.Stage))
                continue;

            order.SlaViolations.Add(violation);
            added.Add(violation);
        }

        return added;
    }

    private static void AddProblem(
        OrderRuntimeState order,
        ProblemType type,
        ProblemSeverity severity,
        string description)
    {
        if (order.Problems.Any(p => p.ProblemType == type))
            return;

        order.Problems.Add(new OrderProblemRecord
        {
            OrderId = order.OrderId,
            ProblemType = type,
            Severity = severity,
            Description = description,
            DetectedAtUtc = DateTimeOffset.UtcNow
        });
    }
}