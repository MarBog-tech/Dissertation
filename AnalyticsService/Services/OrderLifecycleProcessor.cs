using AnalyticsService.Domain;
using AnalyticsService.State;
using Contracts;

namespace AnalyticsService.Services;

public sealed class OrderLifecycleProcessor
{
    private readonly AnalyticsState _state;
    private readonly IntervalMetricsAccumulator _interval;
    private readonly OverallMetricsAccumulator _overall;
    private readonly SlaEvaluator _slaEvaluator;
    private readonly ProblemClassifier _problemClassifier;

    public OrderLifecycleProcessor(
        AnalyticsState state,
        IntervalMetricsAccumulator interval,
        OverallMetricsAccumulator overall,
        SlaEvaluator slaEvaluator,
        ProblemClassifier problemClassifier)
    {
        _state = state;
        _interval = interval;
        _overall = overall;
        _slaEvaluator = slaEvaluator;
        _problemClassifier = problemClassifier;
    }

    public ProcessResult Process(OrderEvent orderEvent)
    {
        return _state.Read(() =>
        {
            var processedAtUtc = orderEvent.OccurredAtUtc;

            _interval.TotalProcessedEvents++;
            _overall.TotalProcessedEvents++;
            _state.LastProcessedAtUtc = processedAtUtc;

            OrderRuntimeState? order = orderEvent.EventType switch
            {
                OrderEventType.OrderCreated => ProcessCreated(orderEvent),
                OrderEventType.InventoryReserved => ProcessReserved(orderEvent),
                OrderEventType.InventoryReservationFailed => ProcessInventoryFailed(orderEvent),
                OrderEventType.InventoryReleased => ProcessAuxiliary(orderEvent),
                OrderEventType.PaymentConfirmed => ProcessPaid(orderEvent),
                OrderEventType.PaymentRefundInitiated => ProcessAuxiliary(orderEvent),
                OrderEventType.PaymentRefunded => ProcessAuxiliary(orderEvent),
                OrderEventType.OrderCompleted => ProcessCompleted(orderEvent),
                OrderEventType.OrderShipped => ProcessShipped(orderEvent),
                OrderEventType.OrderDelivered => ProcessDelivered(orderEvent),
                OrderEventType.OrderCancelled => ProcessCancelled(orderEvent),
                OrderEventType.OrderReturned => ProcessReturned(orderEvent),
                _ => null
            };

            IReadOnlyList<SlaViolationRecord> addedViolations = Array.Empty<SlaViolationRecord>();

            if (order is not null)
            {
                addedViolations = _problemClassifier.MergeSlaViolations(
                    order,
                    _slaEvaluator.Evaluate(order, processedAtUtc));

                var addedCount = addedViolations.Count;
                _interval.SlaViolationsTotal += addedCount;
                _overall.TotalSlaViolations += addedCount;
            }

            return new ProcessResult
            {
                Order = order,
                AddedSlaViolations = addedViolations
            };
        });
    }

    private OrderRuntimeState ProcessCreated(OrderEvent e)
    {
        if (TryGetOrder(e.OrderId, out var existing))
        {
            existing!.LastEventAtUtc = Max(existing.LastEventAtUtc, e.OccurredAtUtc);
            return existing;
        }

        var order = new OrderRuntimeState
        {
            OrderId = e.OrderId,
            CustomerId = e.CustomerId,
            Category = e.Category,
            Region = e.Region,
            Amount = e.Amount,
            CreatedAtUtc = e.OccurredAtUtc,
            LastEventAtUtc = e.OccurredAtUtc,
            CurrentStatus = OrderLifecycleStatus.Created
        };

        _state.ActiveOrders[order.OrderId] = order;
        IncrementCounters(_interval, _overall, StageCounter.Created);

        return order;
    }

    private OrderRuntimeState? ProcessReserved(OrderEvent e) =>
        ProcessTransition(
            e,
            expectedStatus: OrderLifecycleStatus.Created,
            nextStatus: OrderLifecycleStatus.InventoryReserved,
            setTimestamp: (o, ts) => o.ReservedAtUtc = ts,
            counter: StageCounter.Reserved,
            durationRecorder: RecordCreateToReserve);

    private OrderRuntimeState? ProcessInventoryFailed(OrderEvent e)
    {
        var order = ProcessTransition(
            e,
            expectedStatus: OrderLifecycleStatus.Created,
            nextStatus: OrderLifecycleStatus.InventoryFailed,
            setTimestamp: (o, ts) => o.InventoryFailedAtUtc = ts,
            counter: StageCounter.InventoryFailed);

        if (order is not null && order.CurrentStatus == OrderLifecycleStatus.InventoryFailed)
        {
            _problemClassifier.ApplyTransitionProblems(order);
            MoveToFinished(order);
        }

        return order;
    }

    private OrderRuntimeState? ProcessPaid(OrderEvent e) =>
        ProcessTransition(
            e,
            expectedStatus: OrderLifecycleStatus.InventoryReserved,
            nextStatus: OrderLifecycleStatus.Paid,
            setTimestamp: (o, ts) => o.PaidAtUtc = ts,
            counter: StageCounter.Paid,
            durationRecorder: RecordReserveToPay);

    private OrderRuntimeState? ProcessCompleted(OrderEvent e) =>
        ProcessTransition(
            e,
            expectedStatus: OrderLifecycleStatus.Paid,
            nextStatus: OrderLifecycleStatus.Completed,
            setTimestamp: (o, ts) => o.CompletedAtUtc = ts,
            counter: StageCounter.Completed,
            durationRecorder: RecordPayToComplete);

    private OrderRuntimeState? ProcessShipped(OrderEvent e) =>
        ProcessTransition(
            e,
            expectedStatus: OrderLifecycleStatus.Completed,
            nextStatus: OrderLifecycleStatus.Shipped,
            setTimestamp: (o, ts) => o.ShippedAtUtc = ts,
            counter: StageCounter.Shipped,
            durationRecorder: RecordCompleteToShip);

    private OrderRuntimeState? ProcessDelivered(OrderEvent e)
    {
        var order = ProcessTransition(
            e,
            expectedStatus: OrderLifecycleStatus.Shipped,
            nextStatus: OrderLifecycleStatus.Delivered,
            setTimestamp: (o, ts) => o.DeliveredAtUtc = ts,
            counter: StageCounter.Delivered,
            durationRecorder: RecordShipToDeliver);

        if (order is not null)
        {
            MoveToFinished(order);
        }

        return order;
    }

    private OrderRuntimeState? ProcessCancelled(OrderEvent e)
    {
        if (!TryGetActiveOrder(e.OrderId, out var order))
            return null;

        if (order!.CurrentStatus is not OrderLifecycleStatus.Created
            and not OrderLifecycleStatus.InventoryReserved
            and not OrderLifecycleStatus.Paid)
            return order;

        order.CancelledAtUtc = e.OccurredAtUtc;
        order.LastEventAtUtc = e.OccurredAtUtc;
        order.CurrentStatus = OrderLifecycleStatus.Cancelled;

        IncrementCounters(_interval, _overall, StageCounter.Cancelled);
        _problemClassifier.ApplyTransitionProblems(order);
        MoveToFinished(order);

        return order;
    }

    private OrderRuntimeState? ProcessReturned(OrderEvent e)
    {
        if (!TryGetOrder(e.OrderId, out var order))
            return null;

        if (order!.CurrentStatus != OrderLifecycleStatus.Delivered)
            return order;

        order.ReturnedAtUtc = e.OccurredAtUtc;
        order.LastEventAtUtc = e.OccurredAtUtc;
        order.CurrentStatus = OrderLifecycleStatus.Returned;

        IncrementCounters(_interval, _overall, StageCounter.Returned);
        _problemClassifier.ApplyTransitionProblems(order);

        return order;
    }

    private OrderRuntimeState? ProcessAuxiliary(OrderEvent e)
    {
        if (!TryGetOrder(e.OrderId, out var order))
            return null;

        order!.LastEventAtUtc = Max(order.LastEventAtUtc, e.OccurredAtUtc);
        return order;
    }

    private OrderRuntimeState? ProcessTransition(
        OrderEvent e,
        OrderLifecycleStatus expectedStatus,
        OrderLifecycleStatus nextStatus,
        Action<OrderRuntimeState, DateTimeOffset> setTimestamp,
        StageCounter counter,
        Action<OrderRuntimeState>? durationRecorder = null)
    {
        if (!TryGetActiveOrder(e.OrderId, out var order))
            return null;

        if (order!.CurrentStatus != expectedStatus)
            return order;

        setTimestamp(order, e.OccurredAtUtc);
        order.LastEventAtUtc = e.OccurredAtUtc;
        order.CurrentStatus = nextStatus;

        IncrementCounters(_interval, _overall, counter);
        durationRecorder?.Invoke(order);

        return order;
    }

    private bool TryGetActiveOrder(Guid orderId, out OrderRuntimeState? order)
    {
        return _state.ActiveOrders.TryGetValue(orderId, out order);
    }

    private bool TryGetOrder(Guid orderId, out OrderRuntimeState? order)
    {
        if (_state.ActiveOrders.TryGetValue(orderId, out order))
            return true;

        return _state.FinishedOrders.TryGetValue(orderId, out order);
    }

    private void MoveToFinished(OrderRuntimeState order)
    {
        _state.ActiveOrders.Remove(order.OrderId);
        _state.FinishedOrders[order.OrderId] = order;
    }

    private void RecordCreateToReserve(OrderRuntimeState order) =>
        RecordDuration(order.CreatedAtUtc, order.ReservedAtUtc,
            (sum, count) =>
            {
                _interval.SumCreateToReserveSeconds += sum;
                _interval.CountCreateToReserve += count;
                _overall.SumCreateToReserveSeconds += sum;
                _overall.CountCreateToReserve += count;
            });

    private void RecordReserveToPay(OrderRuntimeState order) =>
        RecordDuration(order.ReservedAtUtc, order.PaidAtUtc,
            (sum, count) =>
            {
                _interval.SumReserveToPaySeconds += sum;
                _interval.CountReserveToPay += count;
                _overall.SumReserveToPaySeconds += sum;
                _overall.CountReserveToPay += count;
            });

    private void RecordPayToComplete(OrderRuntimeState order) =>
        RecordDuration(order.PaidAtUtc, order.CompletedAtUtc,
            (sum, count) =>
            {
                _interval.SumPayToCompleteSeconds += sum;
                _interval.CountPayToComplete += count;
                _overall.SumPayToCompleteSeconds += sum;
                _overall.CountPayToComplete += count;
            });

    private void RecordCompleteToShip(OrderRuntimeState order) =>
        RecordDuration(order.CompletedAtUtc, order.ShippedAtUtc,
            (sum, count) =>
            {
                _interval.SumCompleteToShipSeconds += sum;
                _interval.CountCompleteToShip += count;
                _overall.SumCompleteToShipSeconds += sum;
                _overall.CountCompleteToShip += count;
            });

    private void RecordShipToDeliver(OrderRuntimeState order) =>
        RecordDuration(order.ShippedAtUtc, order.DeliveredAtUtc,
            (sum, count) =>
            {
                _interval.SumShipToDeliverSeconds += sum;
                _interval.CountShipToDeliver += count;
                _overall.SumShipToDeliverSeconds += sum;
                _overall.CountShipToDeliver += count;
            });

    private static void RecordDuration(
        DateTimeOffset? from,
        DateTimeOffset? to,
        Action<long, long> apply)
    {
        if (!from.HasValue || !to.HasValue)
            return;

        var delta = (long)(to.Value - from.Value).TotalSeconds;
        if (delta >= 0)
            apply(delta, 1);
    }

    private static DateTimeOffset? Max(DateTimeOffset? current, DateTimeOffset candidate)
    {
        if (!current.HasValue)
            return candidate;

        return current.Value >= candidate ? current.Value : candidate;
    }

    private static void IncrementCounters(
        IntervalMetricsAccumulator interval,
        OverallMetricsAccumulator overall,
        StageCounter counter)
    {
        switch (counter)
        {
            case StageCounter.Created:
                interval.TotalCreated++;
                overall.TotalCreated++;
                break;
            case StageCounter.Reserved:
                interval.TotalReserved++;
                overall.TotalReserved++;
                break;
            case StageCounter.InventoryFailed:
                interval.TotalInventoryFailed++;
                overall.TotalInventoryFailed++;
                break;
            case StageCounter.Paid:
                interval.TotalPaid++;
                overall.TotalPaid++;
                break;
            case StageCounter.Completed:
                interval.TotalCompleted++;
                overall.TotalCompleted++;
                break;
            case StageCounter.Shipped:
                interval.TotalShipped++;
                overall.TotalShipped++;
                break;
            case StageCounter.Delivered:
                interval.TotalDelivered++;
                overall.TotalDelivered++;
                break;
            case StageCounter.Cancelled:
                interval.TotalCancelled++;
                overall.TotalCancelled++;
                break;
            case StageCounter.Returned:
                interval.TotalReturned++;
                overall.TotalReturned++;
                break;
        }
    }

    private enum StageCounter
    {
        Created,
        Reserved,
        InventoryFailed,
        Paid,
        Completed,
        Shipped,
        Delivered,
        Cancelled,
        Returned
    }
}