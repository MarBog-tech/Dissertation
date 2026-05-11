namespace AnalyticsService.Domain;

public sealed class SlaViolationRecord
{
    public Guid OrderId { get; init; }
    public SlaStage Stage { get; init; }
    public int ExpectedThresholdSeconds { get; init; }
    public int ActualDurationSeconds { get; init; }
    public int ExceededBySeconds { get; init; }
    public DateTimeOffset DetectedAtUtc { get; init; }
    public string? Category { get; init; }
    public string? Region { get; init; }
    public ProblemSeverity Severity { get; init; }
}