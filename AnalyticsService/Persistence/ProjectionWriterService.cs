using AnalyticsService.Domain;

namespace AnalyticsService.Persistence;

public sealed class ProjectionWriterService
{
    private readonly IProjectionRepository _repository;

    public ProjectionWriterService(IProjectionRepository repository)
    {
        _repository = repository;
    }

    public Task PersistOrderAsync(OrderRuntimeState order, CancellationToken cancellationToken)
        => _repository.SaveOrderStateAsync(order, cancellationToken);

    public Task PersistMetricsSnapshotAsync(MetricsSnapshot snapshot, CancellationToken cancellationToken)
        => _repository.InsertMetricsSnapshotAsync(snapshot, cancellationToken);
}