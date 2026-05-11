using AnalyticsService.Domain;
using AnalyticsService.State;

namespace AnalyticsService.Services;

public sealed class CheckpointMapper
{
    public AnalyticsCheckpoint BuildCheckpoint(
        AnalyticsState state,
        OverallMetricsAccumulator overall,
        OffsetTracker offsetTracker,
        DateTimeOffset createdAtUtc)
    {
        var activeOrders = state.GetActiveOrdersSnapshot();
        var finishedOrders = state.GetFinishedOrdersSnapshot();

        return new AnalyticsCheckpoint
        {
            Version = "1.0",
            CreatedAtUtc = createdAtUtc,
            NextOffsets = new Dictionary<string, long>(offsetTracker.Snapshot()),
            LastProcessedAtUtc = state.Read(() => state.LastProcessedAtUtc),
            Overall = new OverallMetricsAccumulatorSnapshot
            {
                StartedAtUtc = overall.StartedAtUtc,
                TotalProcessedEvents = overall.TotalProcessedEvents,
                TotalCreated = overall.TotalCreated,
                TotalReserved = overall.TotalReserved,
                TotalInventoryFailed = overall.TotalInventoryFailed,
                TotalPaid = overall.TotalPaid,
                TotalCompleted = overall.TotalCompleted,
                TotalShipped = overall.TotalShipped,
                TotalDelivered = overall.TotalDelivered,
                TotalCancelled = overall.TotalCancelled,
                TotalReturned = overall.TotalReturned,
                SumCreateToReserveSeconds = overall.SumCreateToReserveSeconds,
                CountCreateToReserve = overall.CountCreateToReserve,
                SumReserveToPaySeconds = overall.SumReserveToPaySeconds,
                CountReserveToPay = overall.CountReserveToPay,
                SumPayToCompleteSeconds = overall.SumPayToCompleteSeconds,
                CountPayToComplete = overall.CountPayToComplete,
                SumCompleteToShipSeconds = overall.SumCompleteToShipSeconds,
                CountCompleteToShip = overall.CountCompleteToShip,
                SumShipToDeliverSeconds = overall.SumShipToDeliverSeconds,
                CountShipToDeliver = overall.CountShipToDeliver,
                TotalSlaViolations = overall.TotalSlaViolations
            },
            ActiveOrders = activeOrders.Select(ToSnapshot).ToList(),
            FinishedOrders = finishedOrders.Select(ToSnapshot).ToList()
        };
    }

    public void RestoreCheckpoint(
        AnalyticsCheckpoint checkpoint,
        AnalyticsState state,
        OverallMetricsAccumulator overall,
        OffsetTracker offsetTracker)
    {
        state.Write(() =>
        {
            state.ActiveOrders.Clear();
            state.FinishedOrders.Clear();
            state.LastProcessedAtUtc = checkpoint.LastProcessedAtUtc;

            foreach (var order in checkpoint.ActiveOrders.Select(FromSnapshot))
            {
                state.ActiveOrders[order.OrderId] = order;
            }

            foreach (var order in checkpoint.FinishedOrders.Select(FromSnapshot))
            {
                state.FinishedOrders[order.OrderId] = order;
            }
        });

        overall.RestoreFromSnapshot(checkpoint.Overall);
        offsetTracker.Restore(checkpoint.NextOffsets);
    }

    private static OrderRuntimeStateSnapshot ToSnapshot(OrderRuntimeState order)
    {
        return new OrderRuntimeStateSnapshot
        {
            OrderId = order.OrderId,
            CustomerId = order.CustomerId,
            Category = order.Category,
            Region = order.Region,
            Amount = order.Amount,
            CreatedAtUtc = order.CreatedAtUtc,
            ReservedAtUtc = order.ReservedAtUtc,
            InventoryFailedAtUtc = order.InventoryFailedAtUtc,
            PaidAtUtc = order.PaidAtUtc,
            CompletedAtUtc = order.CompletedAtUtc,
            ShippedAtUtc = order.ShippedAtUtc,
            DeliveredAtUtc = order.DeliveredAtUtc,
            CancelledAtUtc = order.CancelledAtUtc,
            ReturnedAtUtc = order.ReturnedAtUtc,
            LastEventAtUtc = order.LastEventAtUtc,
            CurrentStatus = order.CurrentStatus,
            Problems = order.Problems.ToList(),
            SlaViolations = order.SlaViolations.ToList()
        };
    }

    private static OrderRuntimeState FromSnapshot(OrderRuntimeStateSnapshot snapshot)
    {
        var order = new OrderRuntimeState
        {
            OrderId = snapshot.OrderId,
            CustomerId = snapshot.CustomerId,
            Category = snapshot.Category,
            Region = snapshot.Region,
            Amount = snapshot.Amount,
            CreatedAtUtc = snapshot.CreatedAtUtc,
            ReservedAtUtc = snapshot.ReservedAtUtc,
            InventoryFailedAtUtc = snapshot.InventoryFailedAtUtc,
            PaidAtUtc = snapshot.PaidAtUtc,
            CompletedAtUtc = snapshot.CompletedAtUtc,
            ShippedAtUtc = snapshot.ShippedAtUtc,
            DeliveredAtUtc = snapshot.DeliveredAtUtc,
            CancelledAtUtc = snapshot.CancelledAtUtc,
            ReturnedAtUtc = snapshot.ReturnedAtUtc,
            LastEventAtUtc = snapshot.LastEventAtUtc,
            CurrentStatus = snapshot.CurrentStatus
        };

        foreach (var problem in snapshot.Problems)
            order.Problems.Add(problem);

        foreach (var violation in snapshot.SlaViolations)
            order.SlaViolations.Add(violation);

        return order;
    }
}