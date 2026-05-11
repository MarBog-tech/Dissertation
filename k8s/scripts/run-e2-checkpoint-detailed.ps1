param(
    [int[]]$CheckpointIntervals = @(5, 10, 15, 20, 30, 60),
    [int]$Repetitions = 2,
    [int]$ExpectedEvents = 480,
    [double]$FailureFraction = 0.75,
    [int]$MaxWaitForFailurePointSeconds = 600,
    [int]$GeneratorTimeoutSeconds = 900,
    [string]$ResultsRoot = "experiment-results\E2-detailed",
    [switch]$SkipPrometheusPortForward
)

$ErrorActionPreference = "Stop"
$PSNativeCommandUseErrorActionPreference = $false

$Root = (Resolve-Path (Join-Path $PSScriptRoot "..\..")).Path
$BaseScript = Join-Path $Root "k8s\scripts\run-experiment-series.ps1"
$ResultsRootFull = Join-Path $Root $ResultsRoot
$AllSummaryCsv = Join-Path $ResultsRootFull "ALL-summary.csv"

function Write-Step {
    param([string]$Message)
    $timestamp = (Get-Date).ToString("yyyy-MM-dd HH:mm:ss")
    Write-Host "[$timestamp] $Message"
}

function Ensure-Directory {
    param([string]$Path)
    if (-not (Test-Path $Path)) {
        New-Item -ItemType Directory -Path $Path | Out-Null
    }
}

function Convert-ToDouble {
    param($Value)

    if ($null -eq $Value) {
        return $null
    }

    $text = [string]$Value
    if ([string]::IsNullOrWhiteSpace($text)) {
        return $null
    }

    $culture = [System.Globalization.CultureInfo]::InvariantCulture
    $parsed = 0.0

    if ([double]::TryParse($text, [System.Globalization.NumberStyles]::Any, $culture, [ref]$parsed)) {
        return [double]$parsed
    }

    return $null
}

function Get-Stats {
    param(
        [object[]]$Rows,
        [string]$PropertyName
    )

    $values = New-Object System.Collections.Generic.List[double]

    foreach ($row in $Rows) {
        $value = Convert-ToDouble $row.$PropertyName
        if ($null -ne $value) {
            $values.Add($value)
        }
    }

    if ($values.Count -eq 0) {
        return [pscustomobject]@{
            mean = $null
            std  = $null
            min  = $null
            max  = $null
            n    = 0
        }
    }

    $mean = ($values | Measure-Object -Average).Average
    $min = ($values | Measure-Object -Minimum).Minimum
    $max = ($values | Measure-Object -Maximum).Maximum

    $std = 0.0
    if ($values.Count -gt 1) {
        $sumSquares = 0.0
        foreach ($v in $values) {
            $sumSquares += [Math]::Pow(($v - $mean), 2)
        }
        $std = [Math]::Sqrt($sumSquares / ($values.Count - 1))
    }

    return [pscustomobject]@{
        mean = [Math]::Round($mean, 6)
        std  = [Math]::Round($std, 6)
        min  = [Math]::Round($min, 6)
        max  = [Math]::Round($max, 6)
        n    = $values.Count
    }
}

function Safe-Divide {
    param(
        [double]$A,
        [double]$B
    )

    if ($B -eq 0) {
        return $null
    }

    return [Math]::Round(($A / $B), 6)
}

Ensure-Directory $ResultsRootFull

Write-Step "Running extended E2 checkpoint interval experiment..."
Write-Step "Intervals: $($CheckpointIntervals -join ', ')"
Write-Step "Repetitions per interval: $Repetitions"
Write-Step "Results root: $ResultsRootFull"

& $BaseScript `
    -Series @("E2") `
    -E2CheckpointIntervals $CheckpointIntervals `
    -E2Repetitions $Repetitions `
    -ExpectedEvents $ExpectedEvents `
    -FailureFraction $FailureFraction `
    -MaxWaitForFailurePointSeconds $MaxWaitForFailurePointSeconds `
    -GeneratorTimeoutSeconds $GeneratorTimeoutSeconds `
    -ResultsRoot $ResultsRoot `
    -SkipPrometheusPortForward:$SkipPrometheusPortForward

if (-not (Test-Path $AllSummaryCsv)) {
    throw "ALL-summary.csv was not found: $AllSummaryCsv"
}

Write-Step "Reading summary CSV..."
$rows = Import-Csv $AllSummaryCsv | Where-Object {
    $_.series_code -eq "E2" -and -not [string]::IsNullOrWhiteSpace($_.checkpoint_interval_seconds)
}

if ($rows.Count -eq 0) {
    throw "No E2 rows were found in ALL-summary.csv"
}

# ----------------------------------------------------------
# RAW DATASET FOR ARTICLE
# ----------------------------------------------------------
$rawPath = Join-Path $ResultsRootFull "E2-raw-detail.csv"

$rawRows = foreach ($row in $rows) {
    $interval = [int](Convert-ToDouble $row.checkpoint_interval_seconds)

    $restoreReplay = Convert-ToDouble $row.restore_or_replay_duration_metric_seconds
    $replayedEvents = Convert-ToDouble $row.replayed_events_total_metric

    $replayRate = $null
    if ($null -ne $restoreReplay -and $null -ne $replayedEvents -and $restoreReplay -gt 0) {
        $replayRate = Safe-Divide -A $replayedEvents -B $restoreReplay
    }

    [pscustomobject]@{
        checkpoint_interval_seconds              = $interval
        run_number                               = [int](Convert-ToDouble $row.run_number)
        scenario_code                            = $row.scenario_code
        scenario_name                            = $row.scenario_name

        total_recovery_time_s                    = Convert-ToDouble $row.total_recovery_time_metric_seconds
        time_to_readiness_s                      = Convert-ToDouble $row.time_to_readiness_seconds
        pod_restart_time_s                       = Convert-ToDouble $row.pod_restart_time_seconds
        restore_or_replay_time_s                 = $restoreReplay
        validation_time_s                        = Convert-ToDouble $row.validation_duration_metric_seconds

        replayed_events                          = $replayedEvents
        replay_events_per_second                 = $replayRate
        checkpoint_age_s                         = Convert-ToDouble $row.checkpoint_age_seconds_metric

        checkpoint_payload_bytes_metric          = Convert-ToDouble $row.checkpoint_payload_bytes_metric
        checkpoint_payload_bytes_db_before_fail  = Convert-ToDouble $row.checkpoint_payload_bytes_db_before_failure
        checkpoints_created_total                = Convert-ToDouble $row.checkpoints_created_total_metric

        cpu_avg_percent                          = Convert-ToDouble $row.cpu_avg_percent_approx
        cpu_max_percent                          = Convert-ToDouble $row.cpu_max_percent_approx
        memory_avg_mb                            = Convert-ToDouble $row.memory_avg_mb
        memory_max_mb                            = Convert-ToDouble $row.memory_max_mb
        gc_heap_avg_mb                           = Convert-ToDouble $row.gc_heap_avg_mb
        gc_heap_max_mb                           = Convert-ToDouble $row.gc_heap_max_mb

        checkpoint_save_avg_s                    = Convert-ToDouble $row.checkpoint_save_duration_avg_seconds
        checkpoint_save_p95_s                    = Convert-ToDouble $row.checkpoint_save_duration_p95_seconds
        event_processing_avg_s                   = Convert-ToDouble $row.event_processing_latency_avg_seconds
        event_processing_p95_s                   = Convert-ToDouble $row.event_processing_latency_p95_seconds

        processed_events_before_failure          = Convert-ToDouble $row.processed_events_before_failure
        processed_events_at_failure_point        = Convert-ToDouble $row.processed_events_at_failure_point
        processed_events_increase_full_run       = Convert-ToDouble $row.processed_events_increase_full_run

        lost_runtime_objects_after_readiness     = Convert-ToDouble $row.lost_runtime_objects_after_readiness
        lost_runtime_objects_final               = Convert-ToDouble $row.lost_runtime_objects_final
        domain_anomalies_proxy                   = Convert-ToDouble $row.domain_anomalies_proxy
        recovery_consistency_violations          = Convert-ToDouble $row.recovery_consistency_violations
    }
}

$rawRows |
    Sort-Object checkpoint_interval_seconds, run_number |
    Export-Csv -Path $rawPath -NoTypeInformation -Encoding UTF8

Write-Step "Raw article dataset exported: $rawPath"

# ----------------------------------------------------------
# AGGREGATED DATASET
# ----------------------------------------------------------
$aggregatedPath = Join-Path $ResultsRootFull "E2-aggregated-detail.csv"
$figurePath = Join-Path $ResultsRootFull "E2-figure2.csv"

$aggregatedRows = foreach ($group in ($rawRows | Group-Object checkpoint_interval_seconds | Sort-Object { [int]$_.Name })) {
    $interval = [int]$group.Name
    $items = $group.Group

    $recoveryStats              = Get-Stats -Rows $items -PropertyName "total_recovery_time_s"
    $readyStats                 = Get-Stats -Rows $items -PropertyName "time_to_readiness_s"
    $restartStats               = Get-Stats -Rows $items -PropertyName "pod_restart_time_s"
    $restoreReplayStats         = Get-Stats -Rows $items -PropertyName "restore_or_replay_time_s"
    $validationStats            = Get-Stats -Rows $items -PropertyName "validation_time_s"

    $replayStats                = Get-Stats -Rows $items -PropertyName "replayed_events"
    $replayRateStats            = Get-Stats -Rows $items -PropertyName "replay_events_per_second"
    $checkpointAgeStats         = Get-Stats -Rows $items -PropertyName "checkpoint_age_s"

    $payloadMetricStats         = Get-Stats -Rows $items -PropertyName "checkpoint_payload_bytes_metric"
    $payloadDbStats             = Get-Stats -Rows $items -PropertyName "checkpoint_payload_bytes_db_before_fail"
    $checkpointsCreatedStats    = Get-Stats -Rows $items -PropertyName "checkpoints_created_total"

    $cpuAvgStats                = Get-Stats -Rows $items -PropertyName "cpu_avg_percent"
    $cpuMaxStats                = Get-Stats -Rows $items -PropertyName "cpu_max_percent"
    $memoryAvgStats             = Get-Stats -Rows $items -PropertyName "memory_avg_mb"
    $memoryMaxStats             = Get-Stats -Rows $items -PropertyName "memory_max_mb"
    $gcAvgStats                 = Get-Stats -Rows $items -PropertyName "gc_heap_avg_mb"
    $gcMaxStats                 = Get-Stats -Rows $items -PropertyName "gc_heap_max_mb"

    $checkpointSaveAvgStats     = Get-Stats -Rows $items -PropertyName "checkpoint_save_avg_s"
    $checkpointSaveP95Stats     = Get-Stats -Rows $items -PropertyName "checkpoint_save_p95_s"
    $eventProcAvgStats          = Get-Stats -Rows $items -PropertyName "event_processing_avg_s"
    $eventProcP95Stats          = Get-Stats -Rows $items -PropertyName "event_processing_p95_s"

    $anomaliesStats             = Get-Stats -Rows $items -PropertyName "domain_anomalies_proxy"
    $consistencyStats           = Get-Stats -Rows $items -PropertyName "recovery_consistency_violations"

    [pscustomobject]@{
        checkpoint_interval_seconds             = $interval
        runs                                    = $group.Count

        recovery_time_mean_s                    = $recoveryStats.mean
        recovery_time_std_s                     = $recoveryStats.std
        recovery_time_min_s                     = $recoveryStats.min
        recovery_time_max_s                     = $recoveryStats.max

        time_to_readiness_mean_s                = $readyStats.mean
        time_to_readiness_std_s                 = $readyStats.std

        pod_restart_time_mean_s                 = $restartStats.mean
        pod_restart_time_std_s                  = $restartStats.std

        restore_or_replay_mean_s                = $restoreReplayStats.mean
        restore_or_replay_std_s                 = $restoreReplayStats.std

        validation_time_mean_s                  = $validationStats.mean
        validation_time_std_s                   = $validationStats.std

        replayed_events_mean                    = $replayStats.mean
        replayed_events_std                     = $replayStats.std
        replayed_events_min                     = $replayStats.min
        replayed_events_max                     = $replayStats.max

        replay_events_per_second_mean           = $replayRateStats.mean
        replay_events_per_second_std            = $replayRateStats.std

        checkpoint_age_mean_s                   = $checkpointAgeStats.mean
        checkpoint_age_std_s                    = $checkpointAgeStats.std

        checkpoint_payload_metric_mean_kb       = if ($null -ne $payloadMetricStats.mean) { [Math]::Round($payloadMetricStats.mean / 1024.0, 6) } else { $null }
        checkpoint_payload_metric_std_kb        = if ($null -ne $payloadMetricStats.std)  { [Math]::Round($payloadMetricStats.std / 1024.0, 6) } else { $null }

        checkpoint_payload_db_mean_kb           = if ($null -ne $payloadDbStats.mean) { [Math]::Round($payloadDbStats.mean / 1024.0, 6) } else { $null }
        checkpoint_payload_db_std_kb            = if ($null -ne $payloadDbStats.std)  { [Math]::Round($payloadDbStats.std / 1024.0, 6) } else { $null }

        checkpoints_created_mean                = $checkpointsCreatedStats.mean
        checkpoints_created_std                 = $checkpointsCreatedStats.std

        cpu_avg_mean_percent                    = $cpuAvgStats.mean
        cpu_avg_std_percent                     = $cpuAvgStats.std
        cpu_max_mean_percent                    = $cpuMaxStats.mean
        cpu_max_std_percent                     = $cpuMaxStats.std

        memory_avg_mean_mb                      = $memoryAvgStats.mean
        memory_avg_std_mb                       = $memoryAvgStats.std
        memory_max_mean_mb                      = $memoryMaxStats.mean
        memory_max_std_mb                       = $memoryMaxStats.std

        gc_heap_avg_mean_mb                     = $gcAvgStats.mean
        gc_heap_avg_std_mb                      = $gcAvgStats.std
        gc_heap_max_mean_mb                     = $gcMaxStats.mean
        gc_heap_max_std_mb                      = $gcMaxStats.std

        checkpoint_save_avg_mean_s              = $checkpointSaveAvgStats.mean
        checkpoint_save_avg_std_s               = $checkpointSaveAvgStats.std
        checkpoint_save_p95_mean_s              = $checkpointSaveP95Stats.mean
        checkpoint_save_p95_std_s               = $checkpointSaveP95Stats.std

        event_processing_avg_mean_s             = $eventProcAvgStats.mean
        event_processing_avg_std_s              = $eventProcAvgStats.std
        event_processing_p95_mean_s             = $eventProcP95Stats.mean
        event_processing_p95_std_s              = $eventProcP95Stats.std

        domain_anomalies_mean                   = $anomaliesStats.mean
        domain_anomalies_std                    = $anomaliesStats.std
        recovery_consistency_violations_mean    = $consistencyStats.mean
        recovery_consistency_violations_std     = $consistencyStats.std
    }
}

$aggregatedRows |
    Sort-Object checkpoint_interval_seconds |
    Export-Csv -Path $aggregatedPath -NoTypeInformation -Encoding UTF8

Write-Step "Aggregated dataset exported: $aggregatedPath"

# ----------------------------------------------------------
# FIGURE-READY DATASET
# ----------------------------------------------------------
$figureRows = $aggregatedRows |
    Sort-Object checkpoint_interval_seconds |
    Select-Object `
        checkpoint_interval_seconds,
        recovery_time_mean_s,
        recovery_time_std_s,
        replayed_events_mean,
        replayed_events_std,
        gc_heap_max_mean_mb,
        gc_heap_max_std_mb,
        checkpoint_payload_db_mean_kb,
        checkpoint_payload_db_std_kb,
        checkpoint_age_mean_s,
        checkpoint_age_std_s,
        replay_events_per_second_mean,
        replay_events_per_second_std

$figureRows | Export-Csv -Path $figurePath -NoTypeInformation -Encoding UTF8

Write-Step "Figure-ready dataset exported: $figurePath"
Write-Step "Done."