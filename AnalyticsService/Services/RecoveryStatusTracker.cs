using System.Threading;

namespace AnalyticsService.Services;

public sealed class RecoveryStatusTracker
{
    private int _phase = RecoveryPhaseCodes.Idle;

    public int CurrentPhase => Volatile.Read(ref _phase);

    public bool IsRecovering =>
        CurrentPhase is RecoveryPhaseCodes.Preparing
            or RecoveryPhaseCodes.CheckpointRestore
            or RecoveryPhaseCodes.Replay
            or RecoveryPhaseCodes.ValidationPersist;

    public void SetPhase(int phaseCode) => Interlocked.Exchange(ref _phase, phaseCode);

    public void SetIdle() => SetPhase(RecoveryPhaseCodes.Idle);
    public void SetPreparing() => SetPhase(RecoveryPhaseCodes.Preparing);
    public void SetCheckpointRestore() => SetPhase(RecoveryPhaseCodes.CheckpointRestore);
    public void SetReplay() => SetPhase(RecoveryPhaseCodes.Replay);
    public void SetPersisting() => SetPhase(RecoveryPhaseCodes.ValidationPersist);
    public void SetLive() => SetPhase(RecoveryPhaseCodes.Live);
    public void SetFailed() => SetIdle();
}