using Contracts;

namespace OrderEventGenerator;

public sealed class OrderScenarioPlan
{
    public Guid OrderId { get; init; }
    public string CustomerId { get; init; } = string.Empty;
    public string Category { get; init; } = string.Empty;
    public string Region { get; init; } = string.Empty;
    public decimal Amount { get; init; }
    public OrderScenarioType ScenarioType { get; init; }
    public IReadOnlyList<OrderEvent> Events { get; init; } = Array.Empty<OrderEvent>();
}