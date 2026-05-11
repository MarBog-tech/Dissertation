namespace AnalyticsService.Services;

internal static class MetricsMath
{
    public static double SafeAverage(long sum, long count)
        => count == 0 ? 0d : (double)sum / count;
}