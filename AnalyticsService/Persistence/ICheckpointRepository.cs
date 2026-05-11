using AnalyticsService.Domain;

namespace AnalyticsService.Persistence;

public interface ICheckpointRepository
{
    Task<int> SaveCheckpointAsync(AnalyticsCheckpoint checkpoint, CancellationToken cancellationToken);
    Task<AnalyticsCheckpoint?> GetLatestCheckpointAsync(CancellationToken cancellationToken);
}