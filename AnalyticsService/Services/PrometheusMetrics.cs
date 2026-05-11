using Prometheus;

namespace AnalyticsService.Services;

public sealed class PrometheusMetrics
{
    public readonly Counter KafkaEventsProcessed = Metrics
        .CreateCounter("analytics_kafka_events_processed_total", "Total processed Kafka events.");

    public readonly Counter OrdersCreated = Metrics
        .CreateCounter("analytics_orders_created_total", "Total created orders.");

    public readonly Counter OrdersReserved = Metrics
        .CreateCounter("analytics_orders_reserved_total", "Total reserved orders.");

    public readonly Counter OrdersInventoryFailed = Metrics
        .CreateCounter("analytics_orders_inventory_failed_total", "Total inventory failed orders.");

    public readonly Counter OrdersPaid = Metrics
        .CreateCounter("analytics_orders_paid_total", "Total paid orders.");

    public readonly Counter OrdersCompleted = Metrics
        .CreateCounter("analytics_orders_completed_total", "Total completed orders.");

    public readonly Counter OrdersShipped = Metrics
        .CreateCounter("analytics_orders_shipped_total", "Total shipped orders.");

    public readonly Counter OrdersDelivered = Metrics
        .CreateCounter("analytics_orders_delivered_total", "Total delivered orders.");

    public readonly Counter OrdersCancelled = Metrics
        .CreateCounter("analytics_orders_cancelled_total", "Total cancelled orders.");

    public readonly Counter OrdersReturned = Metrics
        .CreateCounter("analytics_orders_returned_total", "Total returned orders.");

    public readonly Counter SlaViolations = Metrics
        .CreateCounter(
            "analytics_sla_violations_total",
            "Total detected SLA violations.",
            new CounterConfiguration
            {
                LabelNames = ["stage", "severity"]
            });

    public readonly Gauge ActiveOrders = Metrics
        .CreateGauge("analytics_active_orders", "Current active orders in memory.");

    public readonly Gauge FinishedOrders = Metrics
        .CreateGauge("analytics_finished_orders", "Current finished orders in memory.");

    public readonly Gauge OrdersWithProblems = Metrics
        .CreateGauge("analytics_orders_with_problems", "Current orders with problems.");

    public readonly Gauge RuntimeOrdersTotal = Metrics
        .CreateGauge("analytics_runtime_orders_total", "Total orders currently restored in memory.");

    public readonly Gauge AvgCreateToReserveSeconds = Metrics
        .CreateGauge("analytics_avg_create_to_reserve_seconds_overall", "Overall average create-to-reserve duration.");

    public readonly Gauge AvgReserveToPaySeconds = Metrics
        .CreateGauge("analytics_avg_reserve_to_pay_seconds_overall", "Overall average reserve-to-pay duration.");

    public readonly Gauge AvgPayToCompleteSeconds = Metrics
        .CreateGauge("analytics_avg_pay_to_complete_seconds_overall", "Overall average pay-to-complete duration.");

    public readonly Gauge AvgCompleteToShipSeconds = Metrics
        .CreateGauge("analytics_avg_complete_to_ship_seconds_overall", "Overall average complete-to-ship duration.");

    public readonly Gauge AvgShipToDeliverSeconds = Metrics
        .CreateGauge("analytics_avg_ship_to_deliver_seconds_overall", "Overall average ship-to-deliver duration.");

    public readonly Histogram DbPersistDurationSeconds = Metrics
        .CreateHistogram("analytics_db_persist_duration_seconds", "DB persistence duration in seconds.");

    public readonly Histogram RecoveryDurationSeconds = Metrics
        .CreateHistogram(
            "analytics_recovery_duration_seconds",
            "Recovery duration in seconds.",
            new HistogramConfiguration
            {
                LabelNames = ["strategy"],
                Buckets = [0.05, 0.1, 0.25, 0.5, 1, 2, 3, 5, 10, 20, 30, 60]
            });

    public readonly Counter RecoveryRuns = Metrics
        .CreateCounter(
            "analytics_recovery_runs_total",
            "Total recovery runs.",
            new CounterConfiguration
            {
                LabelNames = ["strategy", "result"]
            });

    public readonly Counter RecoveryReplayedEventsTotal = Metrics
        .CreateCounter(
            "analytics_recovery_replayed_events_total",
            "Total replayed events across recovery runs.",
            new CounterConfiguration
            {
                LabelNames = ["strategy"]
            });

    public readonly Counter RecoveryRestoredOrdersTotal = Metrics
        .CreateCounter(
            "analytics_recovery_restored_orders_total",
            "Total restored orders across recovery runs.",
            new CounterConfiguration
            {
                LabelNames = ["strategy"]
            });

    public readonly Gauge RecoveryPhase = Metrics
        .CreateGauge("analytics_recovery_phase", "Recovery phase code.");

    public readonly Gauge RecoveryInProgress = Metrics
        .CreateGauge("analytics_recovery_in_progress", "1 if recovery is currently running, otherwise 0.");

    public readonly Gauge ServiceReady = Metrics
        .CreateGauge("analytics_service_ready", "1 if service is ready for live processing, otherwise 0.");

    public readonly Gauge RecoveryProgressPercent = Metrics
        .CreateGauge("analytics_recovery_progress_percent", "Recovery progress in percent.");

    public readonly Gauge RecoveryStartedAtUnix = Metrics
        .CreateGauge("analytics_recovery_started_at_unix", "Unix timestamp when the current or last recovery started.");

    public readonly Gauge RecoveryCompletedAtUnix = Metrics
        .CreateGauge("analytics_recovery_completed_at_unix", "Unix timestamp when the last recovery completed.");

    public readonly Gauge RecoveryPhaseChangedAtUnix = Metrics
        .CreateGauge("analytics_recovery_phase_changed_at_unix", "Unix timestamp of the latest recovery phase change.");

    public readonly Gauge RecoveryLastDurationSeconds = Metrics
        .CreateGauge("analytics_recovery_last_duration_seconds", "Last completed recovery duration in seconds.");

    public readonly Gauge RecoveryLastReplayedEvents = Metrics
        .CreateGauge("analytics_recovery_last_replayed_events", "Number of replayed events during the last recovery.");

    public readonly Gauge RecoveryLastRestoredOrders = Metrics
        .CreateGauge("analytics_recovery_last_restored_orders",
            "Number of unique orders restored into runtime state immediately after recovery.");

    public readonly Gauge RecoveryLastRestoredProblemOrders = Metrics
        .CreateGauge("analytics_recovery_last_restored_problem_orders",
            "Number of restored orders with problem markers immediately after recovery.");

    public readonly Gauge RecoveryLastCheckpointAgeSeconds = Metrics
        .CreateGauge("analytics_recovery_last_checkpoint_age_seconds",
            "Time in seconds between checkpoint creation and recovery start.");

    public readonly Gauge RecoveryLastReplayHorizonSeconds = Metrics
        .CreateGauge("analytics_recovery_last_replay_horizon_seconds",
            "Time horizon in seconds covered by replay after checkpoint restore.");

    public readonly Gauge RecoveryLastEventsPerSecond = Metrics
        .CreateGauge("analytics_recovery_last_events_per_second",
            "Replay throughput of the last recovery in events per second.");

    public readonly Gauge RecoveryLastProblemShare = Metrics
        .CreateGauge("analytics_recovery_last_problem_share",
            "Share of restored problem orders during the last recovery.");

    public readonly Gauge RecoveryLastDetectionSeconds = Metrics
        .CreateGauge("analytics_recovery_last_detection_seconds",
            "Failure detection time of the last recovery in seconds.");

    public readonly Gauge RecoveryLastStartupSeconds = Metrics
        .CreateGauge("analytics_recovery_last_startup_seconds",
            "New instance startup time of the last recovery in seconds.");

    public readonly Gauge RecoveryLastRestoreSeconds = Metrics
        .CreateGauge("analytics_recovery_last_restore_seconds",
            "State restore and replay time of the last recovery in seconds.");

    public readonly Gauge RecoveryLastValidationSeconds = Metrics
        .CreateGauge("analytics_recovery_last_validation_seconds",
            "Validation time of the last recovery in seconds.");

    public readonly Counter RecoveryValidationFailuresTotal = Metrics
        .CreateCounter("analytics_recovery_validation_failures_total",
            "Total number of recovery validation failures.");

    public readonly Counter RecoveryConsistencyViolationsTotal = Metrics
        .CreateCounter("analytics_recovery_consistency_violations_total",
            "Total number of detected consistency violations after recovery.");

    public readonly Counter RecoveryOrphanedOrdersTotal = Metrics
        .CreateCounter("analytics_recovery_orphaned_orders_total",
            "Total number of orphaned orders detected after recovery.");

    public readonly Counter RecoveryDuplicateReplayEventsTotal = Metrics
        .CreateCounter("analytics_recovery_duplicate_replay_events_total",
            "Total number of duplicate replay events detected during recovery.");

    public readonly Histogram CheckpointSaveDurationSeconds = Metrics
        .CreateHistogram("analytics_checkpoint_save_duration_seconds",
            "Checkpoint save duration in seconds.");

    public readonly Histogram CheckpointLoadDurationSeconds = Metrics
        .CreateHistogram("analytics_checkpoint_load_duration_seconds",
            "Checkpoint load duration in seconds.");

    public readonly Gauge CheckpointPayloadBytes = Metrics
        .CreateGauge("analytics_checkpoint_payload_bytes",
            "Serialized checkpoint payload size in bytes.");

    public readonly Gauge CheckpointIntervalSeconds = Metrics
        .CreateGauge("analytics_checkpoint_interval_seconds",
            "Elapsed time in seconds between consecutive checkpoints.");

    public readonly Counter CheckpointsCreatedTotal = Metrics
        .CreateCounter("analytics_checkpoints_created_total",
            "Total number of created checkpoints.");

    public readonly Gauge ProcessWorkingSetBytes = Metrics
        .CreateGauge("analytics_process_working_set_bytes",
            "Current working set size of AnalyticsService process in bytes.");

    public readonly Counter ProcessCpuSecondsTotal = Metrics
        .CreateCounter("analytics_process_cpu_seconds_total",
            "Total CPU time consumed by AnalyticsService process in seconds.");

    public readonly Gauge GcHeapSizeBytes = Metrics
        .CreateGauge("analytics_gc_heap_size_bytes",
            "Managed heap size in bytes.");

    public readonly Histogram EventProcessingDurationSeconds = Metrics
        .CreateHistogram(
            "analytics_event_processing_duration_seconds",
            "Event processing duration in seconds.",
            new HistogramConfiguration
            {
                Buckets = [0.001, 0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1, 2, 5]
            });
}