namespace AnalyticsService.Options;

public sealed class RecoveryOptions
{
    // None | LogReplay | CheckpointThenReplay
    public string Mode { get; set; } = "CheckpointThenReplay";

    public int AssignmentTimeoutSeconds { get; set; } = 15;
    public int ConsumeTimeoutMs { get; set; } = 250;
    public int WatermarkTimeoutSeconds { get; set; } = 10;
    public int ReplayWindowSeconds { get; set; } = 10;

    public int CheckpointIntervalSeconds { get; set; } = 20;
}