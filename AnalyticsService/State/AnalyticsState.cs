using AnalyticsService.Domain;

namespace AnalyticsService.State;

public sealed class AnalyticsState
{
    private readonly object _sync = new();

    public Dictionary<Guid, OrderRuntimeState> ActiveOrders { get; } = new();
    public Dictionary<Guid, OrderRuntimeState> FinishedOrders { get; } = new();

    public DateTimeOffset? LastProcessedAtUtc { get; set; }

    public T Read<T>(Func<T> reader)
    {
        lock (_sync)
        {
            return reader();
        }
    }

    public void Write(Action writer)
    {
        lock (_sync)
        {
            writer();
        }
    }

    public void Reset()
    {
        lock (_sync)
        {
            ActiveOrders.Clear();
            FinishedOrders.Clear();
            LastProcessedAtUtc = null;
        }
    }

    public IReadOnlyList<OrderRuntimeState> GetAllOrdersSnapshot()
    {
        lock (_sync)
        {
            return ActiveOrders.Values
                .Concat(FinishedOrders.Values)
                .ToList();
        }
    }
    public IReadOnlyList<OrderRuntimeState> GetActiveOrdersSnapshot()
    {
        lock (_sync)
        {
            return ActiveOrders.Values.ToList();
        }
    }
    
    public IReadOnlyList<OrderRuntimeState> GetFinishedOrdersSnapshot()
    {
        lock (_sync)
        {
            return FinishedOrders.Values.ToList();
        }
    }

}