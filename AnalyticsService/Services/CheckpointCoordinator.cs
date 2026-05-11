namespace AnalyticsService.Services;

public sealed class CheckpointCoordinator
{
    private readonly object _sync = new();

    public T Execute<T>(Func<T> action)
    {
        lock (_sync)
        {
            return action();
        }
    }

    public void Execute(Action action)
    {
        lock (_sync)
        {
            action();
        }
    }
}