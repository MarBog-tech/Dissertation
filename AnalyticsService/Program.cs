using AnalyticsService;
using AnalyticsService.Options;
using AnalyticsService.Persistence;
using AnalyticsService.Services;
using AnalyticsService.State;
using Microsoft.AspNetCore.Builder;
using Microsoft.AspNetCore.Http;
using Prometheus;

var builder = WebApplication.CreateBuilder(args);

builder.Services.Configure<KafkaOptions>(options =>
{
    options.BootstrapServers = Environment.GetEnvironmentVariable("KAFKA_BOOTSTRAP_SERVERS") ?? "localhost:9092";
    options.GroupId = Environment.GetEnvironmentVariable("KAFKA_GROUP_ID") ?? "analytics-service-group";
    options.AutoOffsetReset = Environment.GetEnvironmentVariable("KAFKA_AUTO_OFFSET_RESET") ?? "Earliest";
    var topicsEnv = Environment.GetEnvironmentVariable("KAFKA_TOPICS");

    options.Topics = string.IsNullOrWhiteSpace(topicsEnv)
        ? KafkaOptions.DefaultTopics
        : topicsEnv
            .Split(',', StringSplitOptions.RemoveEmptyEntries | StringSplitOptions.TrimEntries);
});

builder.Services.Configure<SlaOptions>(options =>
{
    options.CreateToReserveSeconds = 15;
    options.ReserveToPaySeconds = 25;
    options.PayToCompleteSeconds = 30;
    options.CompleteToShipSeconds = 30;
    options.ShipToDeliverSeconds = 40;
});

builder.Services.Configure<DatabaseOptions>(options =>
{
    options.ConnectionString =
        Environment.GetEnvironmentVariable("POSTGRES_CONNECTION_STRING")
        ?? "Host=postgres;Port=5432;Database=analytics;Username=postgres;Password=postgres";
});

builder.Services.Configure<MetricsOptions>(options =>
{
    options.SnapshotIntervalSeconds =
        int.TryParse(Environment.GetEnvironmentVariable("METRICS_SNAPSHOT_INTERVAL_SECONDS"), out var v)
            ? v
            : 10;
});

builder.Services.Configure<RecoveryOptions>(options =>
{
    options.Mode = Environment.GetEnvironmentVariable("RECOVERY_MODE") ?? "CheckpointThenReplay";

    options.AssignmentTimeoutSeconds =
        int.TryParse(Environment.GetEnvironmentVariable("RECOVERY_ASSIGNMENT_TIMEOUT_SECONDS"), out var assignmentTimeout)
            ? assignmentTimeout
            : 15;

    options.ConsumeTimeoutMs =
        int.TryParse(Environment.GetEnvironmentVariable("RECOVERY_CONSUME_TIMEOUT_MS"), out var consumeTimeout)
            ? consumeTimeout
            : 250;

    options.WatermarkTimeoutSeconds =
        int.TryParse(Environment.GetEnvironmentVariable("RECOVERY_WATERMARK_TIMEOUT_SECONDS"), out var watermarkTimeout)
            ? watermarkTimeout
            : 10;

    options.ReplayWindowSeconds =
        int.TryParse(Environment.GetEnvironmentVariable("RECOVERY_REPLAY_WINDOW_SECONDS"), out var replayWindowSeconds)
            ? replayWindowSeconds
            : 10;

    options.CheckpointIntervalSeconds =
        int.TryParse(Environment.GetEnvironmentVariable("CHECKPOINT_INTERVAL_SECONDS"), out var checkpointInterval)
            ? checkpointInterval
            : 20;
});

builder.Services.AddSingleton<PrometheusMetrics>();

builder.Services.AddSingleton<AnalyticsState>();
builder.Services.AddSingleton<IntervalMetricsAccumulator>();
builder.Services.AddSingleton<OverallMetricsAccumulator>();
builder.Services.AddSingleton<OffsetTracker>();

builder.Services.AddSingleton<RecoveryStatusTracker>();
builder.Services.AddSingleton<RecoveryMetricsReporter>();
builder.Services.AddSingleton<CheckpointCoordinator>();
builder.Services.AddSingleton<CheckpointMapper>();

builder.Services.AddSingleton<ICheckpointRepository, CheckpointRepository>();
builder.Services.AddSingleton<IProjectionRepository, ProjectionRepository>();

builder.Services.AddSingleton<SlaEvaluator>();
builder.Services.AddSingleton<ProblemClassifier>();
builder.Services.AddSingleton<OrderLifecycleProcessor>();

builder.Services.AddSingleton<MetricsCalculator>();
builder.Services.AddSingleton<OverallMetricsCalculator>();
builder.Services.AddSingleton<AnalyticsSnapshotPrinter>();
builder.Services.AddSingleton<ProjectionWriterService>();

builder.Services.AddSingleton<LogReplayRecoveryService>();
builder.Services.AddSingleton<CheckpointRecoveryService>();

builder.Services.AddHostedService<Worker>();
builder.Services.AddHostedService<MetricsSnapshotBackgroundService>();
builder.Services.AddHostedService<CheckpointBackgroundService>();
builder.Services.AddHostedService<RuntimeStateMetricsBackgroundService>();
builder.Services.AddHostedService<ProcessLoadMetricsBackgroundService>();

var app = builder.Build();

app.UseRouting();
app.UseHttpMetrics();
app.MapMetrics();
app.MapGet("/health/live", () => Results.Ok("live"));

app.MapGet("/health/ready", (RecoveryStatusTracker recoveryStatus) =>
{
    return recoveryStatus.CurrentPhase == RecoveryPhaseCodes.Live
        ? Results.Ok("ready")
        : Results.StatusCode(StatusCodes.Status503ServiceUnavailable);
});
app.Run();