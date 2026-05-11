using AnalyticsService.Domain;

namespace AnalyticsService.Services;

public sealed class ProcessResult
{
    public OrderRuntimeState? Order { get; init; }
    public IReadOnlyList<SlaViolationRecord> AddedSlaViolations { get; init; } = Array.Empty<SlaViolationRecord>();
}