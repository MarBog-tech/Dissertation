namespace AnalyticsService.Domain;

public sealed class OrderProblemRecord
{
    public Guid OrderId { get; init; }
    public ProblemType ProblemType { get; init; }
    public ProblemSeverity Severity { get; init; }
    public string Description { get; init; } = string.Empty;
    public DateTimeOffset DetectedAtUtc { get; init; }
}