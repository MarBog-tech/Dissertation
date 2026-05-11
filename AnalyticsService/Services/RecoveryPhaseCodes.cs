namespace AnalyticsService.Services;

public static class RecoveryPhaseCodes
{
    public const int Idle = 0;
    public const int Preparing = 1;
    public const int CheckpointRestore = 2;
    public const int Replay = 3;
    public const int ValidationPersist = 4;
    public const int Live = 5;
}