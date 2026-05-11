using AnalyticsService.Domain;

namespace AnalyticsService.Persistence;

public interface IProjectionRepository
{
    Task SaveOrderStateAsync(OrderRuntimeState order, CancellationToken cancellationToken);
    Task InsertMetricsSnapshotAsync(MetricsSnapshot snapshot, CancellationToken cancellationToken);
}