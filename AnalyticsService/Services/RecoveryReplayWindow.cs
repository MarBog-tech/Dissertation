namespace AnalyticsService.Services;

public sealed record RecoveryReplayWindow(
    DateTimeOffset StartUtc,
    DateTimeOffset EndUtc,
    IReadOnlyList<RecoveryReplayRecord> Events);