param(
    [int]$Repetitions = 3,

    [int]$ExpectedEvents = 480,
    [double]$FailureFraction = 0.75,

    [int]$MaxWaitForFailurePointSeconds = 600,
    [int]$GeneratorTimeoutSeconds = 900,

    [string]$ResultsRoot = "experiment-results",

    [switch]$SkipPrometheusPortForward,
    [string[]]$Series = @("E1"),
    [string[]]$Scenarios = @(),

    # Для E1: якщо потрібно обмежити recovery-режими.
    [string[]]$Modes = @("None", "LogReplay", "CheckpointThenReplay"),

    # Для E2.
    [int[]]$E2CheckpointIntervals = @(5, 15, 30),
    [int]$E2Repetitions = 2,

    # Для E3.
    [int]$E3Repetitions = 1,
    [double]$E3FirstFailureFraction = 0.45,
    [double]$E3SecondFailureFraction = 0.75,
    [int]$E3PostRecoveryCheckpointWaitSeconds = 35,

    # Для E4.
    [int]$E4Repetitions = 1,
    [int]$E4ChaosWarmupSeconds = 40,
    [int]$E4ChaosObservationSeconds = 60,
    [bool]$E4PodKillAfterChaos = $true,

    # NetworkChaos варіанти: kafka, postgres.
    [string[]]$E4NetworkTargets = @("kafka", "postgres")
)


$ErrorActionPreference = "Stop"
$PSNativeCommandUseErrorActionPreference = $false

$Root = (Resolve-Path (Join-Path $PSScriptRoot "..\..")).Path
$ResultsRootFull = Join-Path $Root $ResultsRoot
$ChaosPodKillFile = Join-Path $Root "k8s\chaos\pod-kill-analytics.yaml"
$GeneratorJobFile = Join-Path $Root "k8s\jobs\order-event-generator-job.yaml"
$ApplyBaseScript = Join-Path $Root "k8s\scripts\apply-base.ps1"
$StressChaosFile = Join-Path $Root "k8s\chaos\stress-analytics-cpu-memory.yaml"
$NetworkKafkaChaosFile = Join-Path $Root "k8s\chaos\network-delay-kafka.yaml"
$NetworkPostgresChaosFile = Join-Path $Root "k8s\chaos\network-delay-postgres.yaml"

$AllChaosFiles = @(
    $ChaosPodKillFile,
    $StressChaosFile,
    $NetworkKafkaChaosFile,
    $NetworkPostgresChaosFile
)

$TargetProcessedEvents = [Math]::Ceiling($ExpectedEvents * $FailureFraction)

$script:PrometheusPortForwardProcess = $null

$MetricQueries = [ordered]@{
    "kafka_events_processed_total"              = "sum(analytics_kafka_events_processed_total)"
    "runtime_orders_total"                      = "sum(analytics_runtime_orders_total)"
    "active_orders"                             = "sum(analytics_active_orders)"
    "finished_orders"                           = "sum(analytics_finished_orders)"
    "orders_with_problems"                      = "sum(analytics_orders_with_problems)"
    "sla_violations_total"                      = "sum(analytics_sla_violations_total)"
    "service_ready"                             = "sum(analytics_service_ready)"

    "recovery_last_duration_seconds"            = "sum(analytics_recovery_last_duration_seconds)"
    "recovery_last_restore_seconds"             = "sum(analytics_recovery_last_restore_seconds)"
    "recovery_last_validation_seconds"          = "sum(analytics_recovery_last_validation_seconds)"
    "recovery_last_replayed_events"             = "sum(analytics_recovery_last_replayed_events)"
    "recovery_last_restored_orders"             = "sum(analytics_recovery_last_restored_orders)"
    "recovery_last_checkpoint_age_seconds"      = "sum(analytics_recovery_last_checkpoint_age_seconds)"

    "checkpoint_payload_bytes"                  = "sum(analytics_checkpoint_payload_bytes)"
    "checkpoints_created_total"                 = "sum(analytics_checkpoints_created_total)"

    "process_working_set_bytes"                 = "sum(analytics_process_working_set_bytes)"
    "gc_heap_size_bytes"                        = "sum(analytics_gc_heap_size_bytes)"
    "process_cpu_seconds_rate_1m"               = "sum(rate(analytics_process_cpu_seconds_total[1m]))"
    "checkpoint_load_duration_seconds"          = "sum(analytics_checkpoint_load_duration_seconds)"
    "state_rehydration_duration_seconds"        = "sum(analytics_state_rehydration_duration_seconds)"
    "tail_replay_duration_seconds"              = "sum(analytics_tail_replay_duration_seconds)"
    "post_validation_duration_seconds"          = "sum(analytics_post_validation_duration_seconds)"
    "recovery_consistency_violations_total"     = "sum(analytics_recovery_consistency_violations_total)"
}

function Write-Step {
    param([string]$Message)

    $timestamp = (Get-Date).ToString("yyyy-MM-dd HH:mm:ss")
    Write-Host "[$timestamp] $Message"
}

function Invoke-CommandChecked {
    param(
        [string]$File,
        [string[]]$Arguments,
        [switch]$AllowFailure
    )

    $output = & $File @Arguments 2>&1
    $code = $LASTEXITCODE

    foreach ($line in $output) {
        Write-Host $line
    }

    if ($code -ne 0 -and -not $AllowFailure) {
        throw "Command failed with exit code ${code}: $File $($Arguments -join ' ')"
    }
}
function Invoke-PostgresCommand {
    param(
        [string]$Sql,
        [switch]$AllowFailure
    )

    $args = @(
        "exec",
        "-n", "thesis-lab",
        "statefulset/postgres",
        "--",
        "psql",
        "-U", "postgres",
        "-d", "analytics",
        "-v", "ON_ERROR_STOP=1",
        "-c", $Sql
    )

    Invoke-CommandChecked "kubectl" $args -AllowFailure:$AllowFailure
}

function Ensure-Directory {
    param([string]$Path)

    if (-not (Test-Path $Path)) {
        New-Item -ItemType Directory -Path $Path | Out-Null
    }
}

function Start-PrometheusPortForward {
    if ($SkipPrometheusPortForward) {
        Write-Step "Skipping Prometheus port-forward because -SkipPrometheusPortForward was provided."
        return
    }

    try {
        Invoke-RestMethod -Uri "http://localhost:9090/-/ready" -TimeoutSec 2 | Out-Null
        Write-Step "Prometheus is already available on localhost:9090."
        return
    }
    catch {
        Write-Step "Starting Prometheus port-forward on localhost:9090..."
    }

    $args = @(
        "port-forward",
        "svc/monitoring-kube-prometheus-prometheus",
        "9090:9090",
        "-n",
        "monitoring"
    )

    $script:PrometheusPortForwardProcess = Start-Process `
        -FilePath "kubectl" `
        -ArgumentList $args `
        -PassThru `
        -WindowStyle Hidden

    Start-Sleep -Seconds 6

    try {
        Invoke-RestMethod -Uri "http://localhost:9090/-/ready" -TimeoutSec 10 | Out-Null
        Write-Step "Prometheus port-forward is ready."
    }
    catch {
        throw "Prometheus is not available on localhost:9090. Start port-forward manually or check monitoring namespace."
    }
}

function Stop-PrometheusPortForward {
    if ($null -ne $script:PrometheusPortForwardProcess -and -not $script:PrometheusPortForwardProcess.HasExited) {
        Write-Step "Stopping Prometheus port-forward..."
        Stop-Process -Id $script:PrometheusPortForwardProcess.Id -Force
    }
}

function Query-PrometheusValue {
    param([string]$Query)

    try {
        $encoded = [uri]::EscapeDataString($Query)
        $response = Invoke-RestMethod `
            -Uri "http://localhost:9090/api/v1/query?query=$encoded" `
            -TimeoutSec 10

        if ($response.status -ne "success") {
            return $null
        }

        if ($response.data.result.Count -eq 0) {
            return $null
        }

        $sum = 0.0
        $found = $false
        $culture = [System.Globalization.CultureInfo]::InvariantCulture

        foreach ($item in $response.data.result) {
            $valueString = [string]$item.value[1]
            $sum += [double]::Parse($valueString, $culture)
            $found = $true
        }

        if (-not $found) {
            return $null
        }

        return [Math]::Round($sum, 6)
    }
    catch {
        return $null
    }
}
function Query-PrometheusRangeValue {
    param(
        [string]$Query,
        [datetime]$StartUtc,
        [datetime]$EndUtc
    )

    try {
        $startUnix = [DateTimeOffset]::new($StartUtc.ToUniversalTime()).ToUnixTimeSeconds()
        $endUnix = [DateTimeOffset]::new($EndUtc.ToUniversalTime()).ToUnixTimeSeconds()
        $rangeSeconds = [Math]::Max(1, $endUnix - $startUnix)
        $rangeSelector = "${rangeSeconds}s"
        $resolvedQuery = $Query.Replace("__RANGE__", $rangeSelector)

        return Query-PrometheusValue $resolvedQuery
    }
    catch {
        return $null
    }
}

function Query-PrometheusRangeStats {
    param(
        [string]$Query,
        [datetime]$StartUtc,
        [datetime]$EndUtc,
        [int]$StepSeconds = 5
    )

    try {
        $startUnix = [DateTimeOffset]::new($StartUtc.ToUniversalTime()).ToUnixTimeSeconds()
        $endUnix = [DateTimeOffset]::new($EndUtc.ToUniversalTime()).ToUnixTimeSeconds()

        if ($endUnix -le $startUnix) {
            return [ordered]@{
                avg = $null
                min = $null
                max = $null
                count = 0
            }
        }

        $encoded = [uri]::EscapeDataString($Query)
        $uri = "http://localhost:9090/api/v1/query_range?query=$encoded&start=$startUnix&end=$endUnix&step=$StepSeconds"
        $response = Invoke-RestMethod -Uri $uri -TimeoutSec 20

        if ($response.status -ne "success" -or $response.data.result.Count -eq 0) {
            return [ordered]@{
                avg = $null
                min = $null
                max = $null
                count = 0
            }
        }

        $values = New-Object System.Collections.Generic.List[double]
        $culture = [System.Globalization.CultureInfo]::InvariantCulture

        foreach ($series in $response.data.result) {
            foreach ($pair in $series.values) {
                $valueString = [string]$pair[1]

                if ($valueString -eq "NaN" -or [string]::IsNullOrWhiteSpace($valueString)) {
                    continue
                }

                $value = 0.0

                if ([double]::TryParse($valueString, [System.Globalization.NumberStyles]::Any, $culture, [ref]$value)) {
                    $values.Add($value)
                }
            }
        }

        if ($values.Count -eq 0) {
            return [ordered]@{
                avg = $null
                min = $null
                max = $null
                count = 0
            }
        }

        return [ordered]@{
            avg = [Math]::Round(($values | Measure-Object -Average).Average, 6)
            min = [Math]::Round(($values | Measure-Object -Minimum).Minimum, 6)
            max = [Math]::Round(($values | Measure-Object -Maximum).Maximum, 6)
            count = $values.Count
        }
    }
    catch {
        return [ordered]@{
            avg = $null
            min = $null
            max = $null
            count = 0
            error = $_.Exception.Message
        }
    }
}

function Collect-RangeStats {
    param(
        [datetime]$StartUtc,
        [datetime]$EndUtc,
        [string]$Path
    )

    $stats = [ordered]@{
        start_utc = $StartUtc.ToString("o")
        end_utc = $EndUtc.ToString("o")

        cpu_cores = Query-PrometheusRangeStats `
            -Query "sum(rate(analytics_process_cpu_seconds_total[1m]))" `
            -StartUtc $StartUtc `
            -EndUtc $EndUtc

        cpu_percent_approx = Query-PrometheusRangeStats `
            -Query "sum(rate(analytics_process_cpu_seconds_total[1m])) * 100" `
            -StartUtc $StartUtc `
            -EndUtc $EndUtc

        memory_working_set_bytes = Query-PrometheusRangeStats `
            -Query "sum(analytics_process_working_set_bytes)" `
            -StartUtc $StartUtc `
            -EndUtc $EndUtc

        memory_working_set_mb = Query-PrometheusRangeStats `
            -Query "sum(analytics_process_working_set_bytes) / 1024 / 1024" `
            -StartUtc $StartUtc `
            -EndUtc $EndUtc

        gc_heap_size_bytes = Query-PrometheusRangeStats `
            -Query "sum(analytics_gc_heap_size_bytes)" `
            -StartUtc $StartUtc `
            -EndUtc $EndUtc

        gc_heap_size_mb = Query-PrometheusRangeStats `
            -Query "sum(analytics_gc_heap_size_bytes) / 1024 / 1024" `
            -StartUtc $StartUtc `
            -EndUtc $EndUtc

        checkpoint_save_duration_p95 = Query-PrometheusRangeStats `
            -Query "histogram_quantile(0.95, sum(rate(analytics_checkpoint_save_duration_seconds_bucket[1m])) by (le))" `
            -StartUtc $StartUtc `
            -EndUtc $EndUtc

        checkpoint_save_duration_avg = Query-PrometheusRangeStats `
            -Query "sum(rate(analytics_checkpoint_save_duration_seconds_sum[1m])) / sum(rate(analytics_checkpoint_save_duration_seconds_count[1m]))" `
            -StartUtc $StartUtc `
            -EndUtc $EndUtc

        event_processing_latency_p95 = Query-PrometheusRangeStats `
            -Query "histogram_quantile(0.95, sum(rate(analytics_event_processing_duration_seconds_bucket[1m])) by (le))" `
            -StartUtc $StartUtc `
            -EndUtc $EndUtc

        event_processing_latency_avg = Query-PrometheusRangeStats `
            -Query "sum(rate(analytics_event_processing_duration_seconds_sum[1m])) / sum(rate(analytics_event_processing_duration_seconds_count[1m]))" `
            -StartUtc $StartUtc `
            -EndUtc $EndUtc
    }

    $stats | ConvertTo-Json -Depth 10 | Out-File -FilePath $Path -Encoding utf8

    return [pscustomobject]$stats
}

function Collect-MetricSnapshot {
    param(
        [string]$Path,
        [string]$Phase,
        [string]$Mode,
        [int]$RunNumber
    )

    $snapshot = [ordered]@{
        timestamp_utc = (Get-Date).ToUniversalTime().ToString("o")
        phase = $Phase
        mode = $Mode
        run_number = $RunNumber
        metrics = [ordered]@{}
    }

    foreach ($key in $MetricQueries.Keys) {
        $snapshot.metrics[$key] = Query-PrometheusValue $MetricQueries[$key]
    }

    $snapshot | ConvertTo-Json -Depth 10 | Out-File -FilePath $Path -Encoding utf8
    return $snapshot
}

function Invoke-PostgresScalar {
    param([string]$Sql)

    try {
        $args = @(
            "exec",
            "-n", "thesis-lab",
            "statefulset/postgres",
            "--",
            "psql",
            "-U", "postgres",
            "-d", "analytics",
            "-At",
            "-c", $Sql
        )

        $output = & kubectl @args 2>$null

        if ($LASTEXITCODE -ne 0) {
            return $null
        }

        if ($null -eq $output) {
            return $null
        }

        $text = ($output | Select-Object -First 1).ToString().Trim()

        if ([string]::IsNullOrWhiteSpace($text)) {
            return $null
        }

        return $text
    }
    catch {
        return $null
    }
}
function Convert-NullableDouble {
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
        return [Math]::Round($parsed, 6)
    }

    return $null
}

function Get-PostgresNumber {
    param([string]$Sql)

    $value = Invoke-PostgresScalar $Sql
    return Convert-NullableDouble $value
}

function Get-CheckpointDbSnapshot {
    param(
        [string]$Phase,
        [string]$Mode,
        [int]$RunNumber,
        [string]$Path
    )

    $checkpointCount = Get-PostgresNumber "select count(*) from analytics_checkpoint;"

    $latestCheckpointId = Invoke-PostgresScalar @"
select id
from analytics_checkpoint
order by created_at desc
limit 1;
"@

    $latestCheckpointCreatedAt = Invoke-PostgresScalar @"
select created_at
from analytics_checkpoint
order by created_at desc
limit 1;
"@

    $latestCheckpointPayloadBytes = Get-PostgresNumber @"
select octet_length(payload::text)
from analytics_checkpoint
order by created_at desc
limit 1;
"@

    $latestCheckpointAgeSeconds = Get-PostgresNumber @"
select extract(epoch from (now() - created_at))
from analytics_checkpoint
order by created_at desc
limit 1;
"@

    $snapshot = [ordered]@{
        timestamp_utc = (Get-Date).ToUniversalTime().ToString("o")
        phase = $Phase
        mode = $Mode
        run_number = $RunNumber
        checkpoint_count_db = $checkpointCount
        latest_checkpoint_id_db = $latestCheckpointId
        latest_checkpoint_created_at_db = $latestCheckpointCreatedAt
        latest_checkpoint_payload_bytes_db = $latestCheckpointPayloadBytes
        latest_checkpoint_age_seconds_db = $latestCheckpointAgeSeconds
    }

    $snapshot | ConvertTo-Json -Depth 10 | Out-File -FilePath $Path -Encoding utf8

    return [pscustomobject]$snapshot
}

function Export-PostgresCsv {
    param(
        [string]$Sql,
        [string]$Path
    )

    try {
        $copyCommand = "\copy ($Sql) TO STDOUT WITH CSV HEADER"

        $args = @(
            "exec",
            "-n", "thesis-lab",
            "statefulset/postgres",
            "--",
            "psql",
            "-U", "postgres",
            "-d", "analytics",
            "-c", $copyCommand
        )

        & kubectl @args | Out-File -FilePath $Path -Encoding utf8
    }
    catch {
        "ERROR: $($_.Exception.Message)" | Out-File -FilePath $Path -Encoding utf8
    }
}

function Export-KubectlText {
    param(
        [string[]]$Arguments,
        [string]$Path
    )

    try {
        & kubectl @Arguments 2>&1 | Out-File -FilePath $Path -Encoding utf8
    }
    catch {
        "ERROR: $($_.Exception.Message)" | Out-File -FilePath $Path -Encoding utf8
    }
}

function Get-AnalyticsPod {
    $json = & kubectl get pods -n thesis-lab -l app=analytics-service -o json | ConvertFrom-Json

    if ($json.items.Count -eq 0) {
        return $null
    }

    return $json.items |
        Sort-Object { [datetime]$_.metadata.creationTimestamp } -Descending |
        Select-Object -First 1
}

function Wait-NewAnalyticsPodRunning {
    param(
        [string]$OldUid,
        [int]$TimeoutSeconds = 240
    )

    $deadline = (Get-Date).AddSeconds($TimeoutSeconds)

    while ((Get-Date) -lt $deadline) {
        $json = & kubectl get pods -n thesis-lab -l app=analytics-service -o json | ConvertFrom-Json

        foreach ($pod in $json.items) {
            $uid = [string]$pod.metadata.uid
            $phase = [string]$pod.status.phase

            if ($uid -ne $OldUid -and $phase -eq "Running") {
                return $pod
            }
        }

        Start-Sleep -Seconds 2
    }

    throw "New analytics-service pod did not reach Running phase within $TimeoutSeconds seconds."
}

function Wait-ProcessedEventsThreshold {
    param(
        [int]$Target,
        [int]$TimeoutSeconds
    )

    Write-Step "Waiting until processed events reach target: $Target"

    $deadline = (Get-Date).AddSeconds($TimeoutSeconds)
    $lastValue = $null

    while ((Get-Date) -lt $deadline) {
        $value = Query-PrometheusValue "sum(analytics_kafka_events_processed_total)"
        $lastValue = $value

        if ($null -ne $value) {
            Write-Step "Processed events: $value / $Target"

            if ($value -ge $Target) {
                return $value
            }
        }
        else {
            Write-Step "Processed events metric is not available yet."
        }

        Start-Sleep -Seconds 5
    }

    Write-Step "Target was not reached within timeout. Last processed events value: $lastValue"
    return $lastValue
}

function Wait-CheckpointExists {
    param([int]$TimeoutSeconds = 120)

    Write-Step "Waiting for at least one checkpoint..."

    $deadline = (Get-Date).AddSeconds($TimeoutSeconds)

    while ((Get-Date) -lt $deadline) {
        $countText = Invoke-PostgresScalar "select count(*) from analytics_checkpoint;"
        $count = 0

        if ([int]::TryParse($countText, [ref]$count)) {
            Write-Step "Checkpoint count: $count"

            if ($count -gt 0) {
                return $count
            }
        }

        Start-Sleep -Seconds 5
    }

    Write-Step "Checkpoint was not detected within timeout."
    return 0
}

function Clean-ThesisLab {
    Write-Step "Deleting previous Chaos Mesh experiments if they exist..."

    foreach ($chaosFile in $AllChaosFiles) {
        if (Test-Path $chaosFile) {
            Invoke-CommandChecked "kubectl" @(
                "delete",
                "-f",
                $chaosFile,
                "--ignore-not-found"
            ) -AllowFailure
        }
    }

    Write-Step "Deleting thesis-lab namespace if it exists..."

    Invoke-CommandChecked "kubectl" @(
        "delete",
        "namespace",
        "thesis-lab",
        "--ignore-not-found"
    ) -AllowFailure

    while ($true) {
        $namespaceName = & kubectl get namespace thesis-lab `
            --ignore-not-found `
            -o name `
            2>$null

        if ([string]::IsNullOrWhiteSpace(($namespaceName | Out-String))) {
            Write-Step "thesis-lab namespace is absent. Cleanup completed."
            break
        }

        Write-Step "Waiting for thesis-lab namespace deletion..."
        Start-Sleep -Seconds 5
    }
}

function Clear-CheckpointsForNonCheckpointMode {
    param([string]$Mode)

    if ($Mode -eq "None" -or $Mode -eq "LogReplay") {
        Write-Step "Clearing analytics_checkpoint table for mode=$Mode..."

        Invoke-PostgresCommand `
            -Sql "truncate table analytics_checkpoint restart identity;"
    }
}

function Apply-BaseStack {
    Write-Step "Applying base stack..."

    $powershellExe = "powershell.exe"

    if ($PSVersionTable.PSEdition -eq "Core") {
        $powershellExe = "pwsh"
    }

    $stdoutFile = [System.IO.Path]::GetTempFileName()
    $stderrFile = [System.IO.Path]::GetTempFileName()

    try {
        $process = Start-Process `
            -FilePath $powershellExe `
            -ArgumentList @(
                "-NoProfile",
                "-ExecutionPolicy",
                "Bypass",
                "-File",
                $ApplyBaseScript
            ) `
            -Wait `
            -PassThru `
            -NoNewWindow `
            -RedirectStandardOutput $stdoutFile `
            -RedirectStandardError $stderrFile

        $stdout = Get-Content $stdoutFile -ErrorAction SilentlyContinue
        $stderr = Get-Content $stderrFile -ErrorAction SilentlyContinue

        foreach ($line in $stdout) {
            Write-Host $line
        }

        foreach ($line in $stderr) {
            Write-Host $line
        }

        if ($process.ExitCode -ne 0) {
            throw "apply-base.ps1 failed with exit code $($process.ExitCode)."
        }
    }
    finally {
        Remove-Item $stdoutFile -ErrorAction SilentlyContinue
        Remove-Item $stderrFile -ErrorAction SilentlyContinue
    }
}

function Set-RecoveryMode {
    param(
        [string]$Mode,
        [int]$CheckpointIntervalSeconds = 999999
    )

    Write-Step "Setting recovery mode: $Mode, checkpoint interval: $CheckpointIntervalSeconds"

    $patchObj = [ordered]@{
        data = [ordered]@{
            RECOVERY_MODE = $Mode
            CHECKPOINT_INTERVAL_SECONDS = [string]$CheckpointIntervalSeconds
        }
    }

    $patch = $patchObj | ConvertTo-Json -Compress -Depth 5

    $patchDir = Join-Path $ResultsRootFull "_patches"

    if (-not (Test-Path $patchDir)) {
        New-Item -ItemType Directory -Path $patchDir | Out-Null
    }

    $safeMode = $Mode -replace '[^a-zA-Z0-9_-]', '_'
    $patchFile = Join-Path $patchDir "analytics-config-patch-$safeMode-$CheckpointIntervalSeconds.json"

    $utf8NoBom = New-Object System.Text.UTF8Encoding($false)
    [System.IO.File]::WriteAllText($patchFile, $patch, $utf8NoBom)

    Write-Step "Patch file created: $patchFile"
    Write-Step "Patch content: $patch"

    Invoke-CommandChecked "kubectl" @(
        "patch", "configmap", "analytics-config",
        "-n", "thesis-lab",
        "--type", "merge",
        "--patch-file", $patchFile
    )

    Invoke-CommandChecked "kubectl" @(
        "rollout", "restart", "deployment/analytics-service",
        "-n", "thesis-lab"
    )

    Invoke-CommandChecked "kubectl" @(
        "rollout", "status", "deployment/analytics-service",
        "-n", "thesis-lab",
        "--timeout=240s"
    )
}

function Start-Generator {
    Write-Step "Starting OrderEventGenerator job..."

    Invoke-CommandChecked "kubectl" @(
        "delete", "job", "order-event-generator",
        "-n", "thesis-lab",
        "--ignore-not-found"
    ) -AllowFailure

    Invoke-CommandChecked "kubectl" @(
        "apply",
        "-f", $GeneratorJobFile
    )
}

function Wait-GeneratorComplete {
    param([int]$TimeoutSeconds)

    Write-Step "Waiting for OrderEventGenerator completion..."

    Invoke-CommandChecked "kubectl" @(
        "wait",
        "--namespace", "thesis-lab",
        "--for=condition=complete",
        "job/order-event-generator",
        "--timeout=${TimeoutSeconds}s"
    ) -AllowFailure
}

function Export-RunArtifacts {
    param(
        [string]$RunDir
    )

    Write-Step "Exporting Kubernetes, Kafka and PostgreSQL artifacts..."

    Export-KubectlText @("get", "pods", "-n", "thesis-lab", "-o", "wide") `
        (Join-Path $RunDir "pods.txt")

    Export-KubectlText @("get", "pods", "-n", "thesis-lab", "-o", "json") `
        (Join-Path $RunDir "pods.json")

    Export-KubectlText @("get", "events", "-n", "thesis-lab", "--sort-by=.lastTimestamp") `
        (Join-Path $RunDir "events.txt")

    Export-KubectlText @("logs", "deployment/analytics-service", "-n", "thesis-lab", "--tail=-1") `
        (Join-Path $RunDir "analytics-service.log")

    Export-KubectlText @("logs", "job/order-event-generator", "-n", "thesis-lab") `
        (Join-Path $RunDir "order-event-generator.log")

    Export-KubectlText @(
        "exec", "-n", "thesis-lab", "kafka-controller-0", "--",
        "/opt/bitnami/kafka/bin/kafka-consumer-groups.sh",
        "--bootstrap-server", "kafka:9092",
        "--describe",
        "--group", "analytics-service-group"
    ) (Join-Path $RunDir "kafka-consumer-group-after.txt")

    Export-KubectlText @(
        "exec", "-n", "thesis-lab", "kafka-controller-0", "--",
        "/opt/bitnami/kafka/bin/kafka-topics.sh",
        "--bootstrap-server", "kafka:9092",
        "--list"
    ) (Join-Path $RunDir "kafka-topics.txt")

    Export-PostgresCsv `
        "select id, created_at, version, octet_length(payload::text) as payload_bytes from analytics_checkpoint order by created_at desc limit 20" `
        (Join-Path $RunDir "postgres-checkpoints.csv")

    Export-PostgresCsv `
        "select snapshot_time, total_processed_events, active_orders, finished_orders, orders_with_problem, sla_violations_total from metrics_snapshot order by snapshot_time desc limit 50" `
        (Join-Path $RunDir "postgres-metrics-snapshots.csv")

    Export-PostgresCsv `
        "select count(*) as order_projection_count from order_projection" `
        (Join-Path $RunDir "postgres-order-projection-count.csv")

    Export-PostgresCsv `
        "select current_status, count(*) as count from order_projection group by current_status order by current_status" `
        (Join-Path $RunDir "postgres-order-status-counts.csv")

    Export-PostgresCsv `
        "select problem_type, severity, count(*) as count from order_problem group by problem_type, severity order by problem_type, severity" `
        (Join-Path $RunDir "postgres-order-problems.csv")

    Export-PostgresCsv `
        "select stage, severity, count(*) as count from sla_violation group by stage, severity order by stage, severity" `
        (Join-Path $RunDir "postgres-sla-violations.csv")
}

function Get-MetricFromSnapshot {
    param(
        [object]$Snapshot,
        [string]$MetricName
    )

    if ($null -eq $Snapshot) {
        return $null
    }

    if ($null -eq $Snapshot.metrics) {
        return $null
    }

    return $Snapshot.metrics.$MetricName
}

function Max-ZeroDifference {
    param(
        $A,
        $B
    )

    if ($null -eq $A -or $null -eq $B) {
        return $null
    }

    $diff = [double]$A - [double]$B

    if ($diff -lt 0) {
        return 0
    }

    return [Math]::Round($diff, 6)
}

function Should-RunScenario {
    param(
        [string]$ScenarioCode,
        [string]$SeriesCode
    )

    if ($Scenarios.Count -gt 0) {
        return $Scenarios -contains $ScenarioCode
    }

    return $Series -contains $SeriesCode
}

function Get-ScenarioRootDir {
    param(
        [string]$SeriesCode,
        [string]$ScenarioCode,
        [string]$ScenarioName,
        [int]$RunNumber
    )

    $runName = "run-{0:D2}" -f $RunNumber

    return Join-Path $ResultsRootFull `
        (Join-Path $SeriesCode `
            (Join-Path "${ScenarioCode}_${ScenarioName}" $runName))
}
function Invoke-PodKillAndWaitRecovery {
    param(
        [string]$RunDir,
        [string]$PhaseName,
        [string]$Mode,
        [int]$RunNumber
    )

    $oldPod = Get-AnalyticsPod

    if ($null -eq $oldPod) {
        throw "analytics-service pod was not found before failure."
    }

    $oldPodName = [string]$oldPod.metadata.name
    $oldPodUid = [string]$oldPod.metadata.uid

    Write-Step "[$PhaseName] Old analytics pod: $oldPodName / $oldPodUid"

    $failureInjectedUtc = (Get-Date).ToUniversalTime()

    Write-Step "[$PhaseName] Applying PodChaos..."
    Invoke-CommandChecked "kubectl" @(
        "apply",
        "-f", $ChaosPodKillFile
    )

    $newPod = Wait-NewAnalyticsPodRunning -OldUid $oldPodUid -TimeoutSeconds 240
    $newPodRunningUtc = (Get-Date).ToUniversalTime()

    $newPodName = [string]$newPod.metadata.name
    $newPodUid = [string]$newPod.metadata.uid

    Write-Step "[$PhaseName] New analytics pod is Running: $newPodName / $newPodUid"

    Invoke-CommandChecked "kubectl" @(
        "wait",
        "pod/$newPodName",
        "-n", "thesis-lab",
        "--for=condition=Ready",
        "--timeout=240s"
    )

    $newPodReadyUtc = (Get-Date).ToUniversalTime()

    Write-Step "[$PhaseName] Waiting 5 seconds for Prometheus scrape after readiness..."
    Start-Sleep -Seconds 5

    $metricsPath = Join-Path $RunDir "${PhaseName}_after_readiness_metrics.json"
    $checkpointPath = Join-Path $RunDir "${PhaseName}_after_readiness_checkpoint_db.json"

    $afterReadySnapshot = Collect-MetricSnapshot `
        -Path $metricsPath `
        -Phase "${PhaseName}_after_readiness" `
        -Mode $Mode `
        -RunNumber $RunNumber

    $checkpointSnapshot = Get-CheckpointDbSnapshot `
        -Phase "${PhaseName}_after_readiness" `
        -Mode $Mode `
        -RunNumber $RunNumber `
        -Path $checkpointPath

    Invoke-CommandChecked "kubectl" @(
        "delete",
        "-f", $ChaosPodKillFile,
        "--ignore-not-found"
    ) -AllowFailure

    $podRestartTimeSeconds = [Math]::Round(($newPodRunningUtc - $failureInjectedUtc).TotalSeconds, 6)
    $timeToReadinessSeconds = [Math]::Round(($newPodReadyUtc - $failureInjectedUtc).TotalSeconds, 6)
    $podRunningToReadySeconds = [Math]::Round(($newPodReadyUtc - $newPodRunningUtc).TotalSeconds, 6)

    return [pscustomobject][ordered]@{
        phase = $PhaseName

        old_pod_name = $oldPodName
        old_pod_uid = $oldPodUid
        new_pod_name = $newPodName
        new_pod_uid = $newPodUid

        failure_injected_utc = $failureInjectedUtc.ToString("o")
        new_pod_running_utc = $newPodRunningUtc.ToString("o")
        new_pod_ready_utc = $newPodReadyUtc.ToString("o")

        pod_restart_time_seconds = $podRestartTimeSeconds
        time_to_readiness_seconds = $timeToReadinessSeconds
        pod_running_to_ready_seconds = $podRunningToReadySeconds

        metrics = $afterReadySnapshot.metrics
        checkpoint_db = $checkpointSnapshot
    }
}

function Run-PodKillExperiment {
    param(
        [string]$SeriesCode,
        [string]$ScenarioCode,
        [string]$ScenarioName,
        [string]$Mode,
        [int]$CheckpointIntervalSeconds,
        [int]$RunNumber,
        [double]$LocalFailureFraction = $FailureFraction
    )

    $runDir = Get-ScenarioRootDir `
        -SeriesCode $SeriesCode `
        -ScenarioCode $ScenarioCode `
        -ScenarioName $ScenarioName `
        -RunNumber $RunNumber

    Ensure-Directory $runDir

    Write-Step "============================================================"
    Write-Step "Starting $SeriesCode / $ScenarioCode / $ScenarioName / run $RunNumber"
    Write-Step "Mode: $Mode"
    Write-Step "Checkpoint interval: $CheckpointIntervalSeconds"
    Write-Step "Results directory: $runDir"
    Write-Step "============================================================"

    Clean-ThesisLab
    Apply-BaseStack
    Set-RecoveryMode -Mode $Mode -CheckpointIntervalSeconds $CheckpointIntervalSeconds
    Clear-CheckpointsForNonCheckpointMode -Mode $Mode

    $experimentStartedUtc = (Get-Date).ToUniversalTime()

    $initialSnapshot = Collect-MetricSnapshot `
        -Path (Join-Path $runDir "T0_initial_metrics.json") `
        -Phase "T0_initial" `
        -Mode $Mode `
        -RunNumber $RunNumber

    Start-Generator

    if ($Mode -eq "CheckpointThenReplay") {
        Wait-CheckpointExists -TimeoutSeconds 180 | Out-Null
    }

    $target = [Math]::Ceiling($ExpectedEvents * $LocalFailureFraction)

    $processedAtFailurePoint = Wait-ProcessedEventsThreshold `
        -Target $target `
        -TimeoutSeconds $MaxWaitForFailurePointSeconds

    $preFailureSnapshot = Collect-MetricSnapshot `
        -Path (Join-Path $runDir "T1_before_failure_metrics.json") `
        -Phase "T1_before_failure" `
        -Mode $Mode `
        -RunNumber $RunNumber

    $preFailureCheckpointDbSnapshot = Get-CheckpointDbSnapshot `
        -Phase "T1_before_failure" `
        -Mode $Mode `
        -RunNumber $RunNumber `
        -Path (Join-Path $runDir "T1_before_failure_checkpoint_db.json")

    $failureResult = Invoke-PodKillAndWaitRecovery `
        -RunDir $runDir `
        -PhaseName "T2_first_recovery" `
        -Mode $Mode `
        -RunNumber $RunNumber

    Wait-GeneratorComplete -TimeoutSeconds $GeneratorTimeoutSeconds

    Start-Sleep -Seconds 10

    $finalSnapshot = Collect-MetricSnapshot `
        -Path (Join-Path $runDir "T3_final_metrics.json") `
        -Phase "T3_final" `
        -Mode $Mode `
        -RunNumber $RunNumber

    $finalCheckpointDbSnapshot = Get-CheckpointDbSnapshot `
        -Phase "T3_final" `
        -Mode $Mode `
        -RunNumber $RunNumber `
        -Path (Join-Path $runDir "T3_final_checkpoint_db.json")

    $experimentEndedUtc = (Get-Date).ToUniversalTime()

    $processedEventsIncreaseFullRun = Query-PrometheusRangeValue `
        -Query "sum(increase(analytics_kafka_events_processed_total[__RANGE__]))" `
        -StartUtc $experimentStartedUtc `
        -EndUtc $experimentEndedUtc

    $rangeStats = Collect-RangeStats `
        -StartUtc $experimentStartedUtc `
        -EndUtc $experimentEndedUtc `
        -Path (Join-Path $runDir "range_stats_full_run.json")

    Export-RunArtifacts -RunDir $runDir

    $runtimeBefore = Get-MetricFromSnapshot $preFailureSnapshot "runtime_orders_total"
    $runtimeAfterReady = $failureResult.metrics.runtime_orders_total
    $runtimeFinal = Get-MetricFromSnapshot $finalSnapshot "runtime_orders_total"

    $lostAfterReady = Max-ZeroDifference $runtimeBefore $runtimeAfterReady
    $lostFinal = Max-ZeroDifference $runtimeBefore $runtimeFinal

    $ordersWithProblems = Get-MetricFromSnapshot $finalSnapshot "orders_with_problems"
    $slaViolations = Get-MetricFromSnapshot $finalSnapshot "sla_violations_total"
    $recoveryConsistencyViolations = $failureResult.metrics.recovery_consistency_violations_total

    $consistencyProxy = $null

    if ($null -ne $recoveryConsistencyViolations) {
        $consistencyProxy = $recoveryConsistencyViolations
    }
    elseif ($null -ne $ordersWithProblems -or $null -ne $slaViolations) {
        $a = 0.0
        $b = 0.0

        if ($null -ne $ordersWithProblems) {
            $a = [double]$ordersWithProblems
        }

        if ($null -ne $slaViolations) {
            $b = [double]$slaViolations
        }

        $consistencyProxy = $a + $b
    }

    $summary = [ordered]@{
        series_code = $SeriesCode
        scenario_code = $ScenarioCode
        scenario_name = $ScenarioName
        mode = $Mode
        run_number = $RunNumber

        checkpoint_interval_seconds = $CheckpointIntervalSeconds
        expected_events = $ExpectedEvents
        failure_fraction = $LocalFailureFraction
        target_processed_events = $target
        processed_events_at_failure_point = $processedAtFailurePoint

        old_pod_name = $failureResult.old_pod_name
        old_pod_uid = $failureResult.old_pod_uid
        new_pod_name = $failureResult.new_pod_name
        new_pod_uid = $failureResult.new_pod_uid

        failure_injected_utc = $failureResult.failure_injected_utc
        new_pod_running_utc = $failureResult.new_pod_running_utc
        new_pod_ready_utc = $failureResult.new_pod_ready_utc

        pod_restart_time_seconds = $failureResult.pod_restart_time_seconds
        time_to_readiness_seconds = $failureResult.time_to_readiness_seconds
        pod_running_to_ready_seconds = $failureResult.pod_running_to_ready_seconds

        processed_events_before_failure = Get-MetricFromSnapshot $preFailureSnapshot "kafka_events_processed_total"
        runtime_orders_before_failure = $runtimeBefore
        active_orders_before_failure = Get-MetricFromSnapshot $preFailureSnapshot "active_orders"
        finished_orders_before_failure = Get-MetricFromSnapshot $preFailureSnapshot "finished_orders"

        runtime_orders_after_readiness = $runtimeAfterReady
        active_orders_after_readiness = $failureResult.metrics.active_orders
        finished_orders_after_readiness = $failureResult.metrics.finished_orders

        runtime_orders_final = $runtimeFinal
        active_orders_final = Get-MetricFromSnapshot $finalSnapshot "active_orders"
        finished_orders_final = Get-MetricFromSnapshot $finalSnapshot "finished_orders"

        lost_runtime_objects_after_readiness = $lostAfterReady
        lost_runtime_objects_final = $lostFinal

        total_recovery_time_metric_seconds = $failureResult.metrics.recovery_last_duration_seconds
        restore_or_replay_duration_metric_seconds = $failureResult.metrics.recovery_last_restore_seconds
        validation_duration_metric_seconds = $failureResult.metrics.recovery_last_validation_seconds
        replayed_events_total_metric = $failureResult.metrics.recovery_last_replayed_events
        restored_orders_total_metric = $failureResult.metrics.recovery_last_restored_orders
        checkpoint_age_seconds_metric = $failureResult.metrics.recovery_last_checkpoint_age_seconds

        checkpoint_payload_bytes_metric = $failureResult.metrics.checkpoint_payload_bytes
        checkpoints_created_total_metric = $failureResult.metrics.checkpoints_created_total

        checkpoint_count_db_before_failure = $preFailureCheckpointDbSnapshot.checkpoint_count_db
        checkpoint_payload_bytes_db_before_failure = $preFailureCheckpointDbSnapshot.latest_checkpoint_payload_bytes_db
        checkpoint_age_seconds_db_before_failure = $preFailureCheckpointDbSnapshot.latest_checkpoint_age_seconds_db
        latest_checkpoint_created_at_db_before_failure = $preFailureCheckpointDbSnapshot.latest_checkpoint_created_at_db

        checkpoint_count_db_after_readiness = $failureResult.checkpoint_db.checkpoint_count_db
        checkpoint_payload_bytes_db_after_readiness = $failureResult.checkpoint_db.latest_checkpoint_payload_bytes_db
        checkpoint_age_seconds_db_after_readiness = $failureResult.checkpoint_db.latest_checkpoint_age_seconds_db
        latest_checkpoint_created_at_db_after_readiness = $failureResult.checkpoint_db.latest_checkpoint_created_at_db

        checkpoint_count_db_final = $finalCheckpointDbSnapshot.checkpoint_count_db
        checkpoint_payload_bytes_db_final = $finalCheckpointDbSnapshot.latest_checkpoint_payload_bytes_db
        checkpoint_age_seconds_db_final = $finalCheckpointDbSnapshot.latest_checkpoint_age_seconds_db
        latest_checkpoint_created_at_db_final = $finalCheckpointDbSnapshot.latest_checkpoint_created_at_db

        processed_events_increase_full_run = $processedEventsIncreaseFullRun

        cpu_avg_percent_approx = $rangeStats.cpu_percent_approx.avg
        cpu_max_percent_approx = $rangeStats.cpu_percent_approx.max
        memory_avg_mb = $rangeStats.memory_working_set_mb.avg
        memory_max_mb = $rangeStats.memory_working_set_mb.max
        gc_heap_avg_mb = $rangeStats.gc_heap_size_mb.avg
        gc_heap_max_mb = $rangeStats.gc_heap_size_mb.max
        checkpoint_save_duration_p95_seconds = $rangeStats.checkpoint_save_duration_p95.avg
        checkpoint_save_duration_avg_seconds = $rangeStats.checkpoint_save_duration_avg.avg
        event_processing_latency_p95_seconds = $rangeStats.event_processing_latency_p95.avg
        event_processing_latency_avg_seconds = $rangeStats.event_processing_latency_avg.avg

        domain_anomalies_proxy = $consistencyProxy
        recovery_consistency_violations = Get-MetricFromSnapshot $finalSnapshot "recovery_consistency_violations_total"

        files = [ordered]@{
            t0_initial_metrics = "T0_initial_metrics.json"
            t1_before_failure_metrics = "T1_before_failure_metrics.json"
            t1_before_failure_checkpoint_db = "T1_before_failure_checkpoint_db.json"
            t2_after_readiness_metrics = "T2_first_recovery_after_readiness_metrics.json"
            t2_after_readiness_checkpoint_db = "T2_first_recovery_after_readiness_checkpoint_db.json"
            t3_final_metrics = "T3_final_metrics.json"
            t3_final_checkpoint_db = "T3_final_checkpoint_db.json"
            range_stats_full_run = "range_stats_full_run.json"
            pods = "pods.json"
            events = "events.txt"
            analytics_logs = "analytics-service.log"
            generator_logs = "order-event-generator.log"
            kafka_consumer_group = "kafka-consumer-group-after.txt"
            postgres_checkpoints = "postgres-checkpoints.csv"
            postgres_metrics_snapshots = "postgres-metrics-snapshots.csv"
            postgres_order_status_counts = "postgres-order-status-counts.csv"
            postgres_order_problems = "postgres-order-problems.csv"
            postgres_sla_violations = "postgres-sla-violations.csv"
        }
    }

    $summaryPath = Join-Path $runDir "summary.json"
    $summary | ConvertTo-Json -Depth 10 | Out-File -FilePath $summaryPath -Encoding utf8

    return [pscustomobject]$summary
}

function Run-DoublePodKillExperiment {
    param(
        [int]$RunNumber
    )

    $SeriesCode = "E3"
    $ScenarioCode = "E3.1"
    $ScenarioName = "DoublePodChaos"
    $Mode = "CheckpointThenReplay"
    $CheckpointIntervalSeconds = 15

    $runDir = Get-ScenarioRootDir `
        -SeriesCode $SeriesCode `
        -ScenarioCode $ScenarioCode `
        -ScenarioName $ScenarioName `
        -RunNumber $RunNumber

    Ensure-Directory $runDir

    Write-Step "============================================================"
    Write-Step "Starting E3.1 DoublePodChaos / run $RunNumber"
    Write-Step "Results directory: $runDir"
    Write-Step "============================================================"

    Clean-ThesisLab
    Apply-BaseStack
    Set-RecoveryMode -Mode $Mode -CheckpointIntervalSeconds $CheckpointIntervalSeconds

    $experimentStartedUtc = (Get-Date).ToUniversalTime()

    Collect-MetricSnapshot `
        -Path (Join-Path $runDir "T0_initial_metrics.json") `
        -Phase "T0_initial" `
        -Mode $Mode `
        -RunNumber $RunNumber | Out-Null

    Start-Generator

    Wait-CheckpointExists -TimeoutSeconds 180 | Out-Null

    $firstTarget = [Math]::Ceiling($ExpectedEvents * $E3FirstFailureFraction)

    Wait-ProcessedEventsThreshold `
        -Target $firstTarget `
        -TimeoutSeconds $MaxWaitForFailurePointSeconds | Out-Null

    $beforeFirstSnapshot = Collect-MetricSnapshot `
        -Path (Join-Path $runDir "T1_before_first_failure_metrics.json") `
        -Phase "T1_before_first_failure" `
        -Mode $Mode `
        -RunNumber $RunNumber

    $beforeFirstCheckpoint = Get-CheckpointDbSnapshot `
        -Phase "T1_before_first_failure" `
        -Mode $Mode `
        -RunNumber $RunNumber `
        -Path (Join-Path $runDir "T1_before_first_failure_checkpoint_db.json")

    $firstRecovery = Invoke-PodKillAndWaitRecovery `
        -RunDir $runDir `
        -PhaseName "T2_first_recovery" `
        -Mode $Mode `
        -RunNumber $RunNumber

    Write-Step "Waiting for a new checkpoint after first recovery..."
    Start-Sleep -Seconds $E3PostRecoveryCheckpointWaitSeconds

    $afterFirstCheckpoint = Get-CheckpointDbSnapshot `
        -Phase "T3_after_first_recovery_checkpoint" `
        -Mode $Mode `
        -RunNumber $RunNumber `
        -Path (Join-Path $runDir "T3_after_first_recovery_checkpoint_db.json")

    $secondTarget = [Math]::Ceiling($ExpectedEvents * $E3SecondFailureFraction)

    Wait-ProcessedEventsThreshold `
        -Target $secondTarget `
        -TimeoutSeconds $MaxWaitForFailurePointSeconds | Out-Null

    $beforeSecondSnapshot = Collect-MetricSnapshot `
        -Path (Join-Path $runDir "T4_before_second_failure_metrics.json") `
        -Phase "T4_before_second_failure" `
        -Mode $Mode `
        -RunNumber $RunNumber

    $beforeSecondCheckpoint = Get-CheckpointDbSnapshot `
        -Phase "T4_before_second_failure" `
        -Mode $Mode `
        -RunNumber $RunNumber `
        -Path (Join-Path $runDir "T4_before_second_failure_checkpoint_db.json")

    $secondRecovery = Invoke-PodKillAndWaitRecovery `
        -RunDir $runDir `
        -PhaseName "T5_second_recovery" `
        -Mode $Mode `
        -RunNumber $RunNumber

    Wait-GeneratorComplete -TimeoutSeconds $GeneratorTimeoutSeconds

    Start-Sleep -Seconds 10

    $finalSnapshot = Collect-MetricSnapshot `
        -Path (Join-Path $runDir "T6_final_metrics.json") `
        -Phase "T6_final" `
        -Mode $Mode `
        -RunNumber $RunNumber

    $finalCheckpoint = Get-CheckpointDbSnapshot `
        -Phase "T6_final" `
        -Mode $Mode `
        -RunNumber $RunNumber `
        -Path (Join-Path $runDir "T6_final_checkpoint_db.json")

    $experimentEndedUtc = (Get-Date).ToUniversalTime()

    $rangeStats = Collect-RangeStats `
        -StartUtc $experimentStartedUtc `
        -EndUtc $experimentEndedUtc `
        -Path (Join-Path $runDir "range_stats_full_run.json")

    Export-RunArtifacts -RunDir $runDir

    $summary = [ordered]@{
        series_code = "E3"
        scenario_code = "E3.1"
        scenario_name = "DoublePodChaos"
        mode = $Mode
        run_number = $RunNumber
        checkpoint_interval_seconds = $CheckpointIntervalSeconds

        first_failure_fraction = $E3FirstFailureFraction
        second_failure_fraction = $E3SecondFailureFraction

        first_recovery_time_to_readiness_seconds = $firstRecovery.time_to_readiness_seconds
        second_recovery_time_to_readiness_seconds = $secondRecovery.time_to_readiness_seconds

        first_recovery_metric_seconds = $firstRecovery.metrics.recovery_last_duration_seconds
        second_recovery_metric_seconds = $secondRecovery.metrics.recovery_last_duration_seconds

        first_replay_events = $firstRecovery.metrics.recovery_last_replayed_events
        second_replay_events = $secondRecovery.metrics.recovery_last_replayed_events

        first_restored_orders = $firstRecovery.metrics.recovery_last_restored_orders
        second_restored_orders = $secondRecovery.metrics.recovery_last_restored_orders

        checkpoint_c1_id = $beforeFirstCheckpoint.latest_checkpoint_id_db
        checkpoint_c1_created_at = $beforeFirstCheckpoint.latest_checkpoint_created_at_db
        checkpoint_c1_payload_bytes = $beforeFirstCheckpoint.latest_checkpoint_payload_bytes_db
        checkpoint_c1_age_seconds = $beforeFirstCheckpoint.latest_checkpoint_age_seconds_db

        checkpoint_c2_id = $beforeSecondCheckpoint.latest_checkpoint_id_db
        checkpoint_c2_created_at = $beforeSecondCheckpoint.latest_checkpoint_created_at_db
        checkpoint_c2_payload_bytes = $beforeSecondCheckpoint.latest_checkpoint_payload_bytes_db
        checkpoint_c2_age_seconds = $beforeSecondCheckpoint.latest_checkpoint_age_seconds_db

        checkpoint_count_before_first_failure = $beforeFirstCheckpoint.checkpoint_count_db
        checkpoint_count_after_first_recovery = $afterFirstCheckpoint.checkpoint_count_db
        checkpoint_count_before_second_failure = $beforeSecondCheckpoint.checkpoint_count_db
        checkpoint_count_final = $finalCheckpoint.checkpoint_count_db

        runtime_orders_before_first_failure = Get-MetricFromSnapshot $beforeFirstSnapshot "runtime_orders_total"
        runtime_orders_before_second_failure = Get-MetricFromSnapshot $beforeSecondSnapshot "runtime_orders_total"
        runtime_orders_final = Get-MetricFromSnapshot $finalSnapshot "runtime_orders_total"

        active_orders_final = Get-MetricFromSnapshot $finalSnapshot "active_orders"
        finished_orders_final = Get-MetricFromSnapshot $finalSnapshot "finished_orders"

        consistency_violations_after_first_recovery = $firstRecovery.metrics.recovery_consistency_violations_total
        consistency_violations_after_second_recovery = $secondRecovery.metrics.recovery_consistency_violations_total

        cpu_avg_percent_approx = $rangeStats.cpu_percent_approx.avg
        memory_avg_mb = $rangeStats.memory_working_set_mb.avg
        gc_heap_avg_mb = $rangeStats.gc_heap_size_mb.avg

        files = [ordered]@{
            before_first_failure_metrics = "T1_before_first_failure_metrics.json"
            before_first_failure_checkpoint_db = "T1_before_first_failure_checkpoint_db.json"
            first_recovery_metrics = "T2_first_recovery_after_readiness_metrics.json"
            after_first_recovery_checkpoint_db = "T3_after_first_recovery_checkpoint_db.json"
            before_second_failure_metrics = "T4_before_second_failure_metrics.json"
            before_second_failure_checkpoint_db = "T4_before_second_failure_checkpoint_db.json"
            second_recovery_metrics = "T5_second_recovery_after_readiness_metrics.json"
            final_metrics = "T6_final_metrics.json"
            final_checkpoint_db = "T6_final_checkpoint_db.json"
            range_stats_full_run = "range_stats_full_run.json"
        }
    }

    $summaryPath = Join-Path $runDir "summary.json"
    $summary | ConvertTo-Json -Depth 10 | Out-File -FilePath $summaryPath -Encoding utf8

    return [pscustomobject]$summary
}

function Run-AuxiliaryChaosExperiment {
    param(
        [string]$ScenarioCode,
        [string]$ScenarioName,
        [string]$ChaosFile,
        [int]$RunNumber
    )

    $SeriesCode = "E4"
    $Mode = "CheckpointThenReplay"
    $CheckpointIntervalSeconds = 15

    $runDir = Get-ScenarioRootDir `
        -SeriesCode $SeriesCode `
        -ScenarioCode $ScenarioCode `
        -ScenarioName $ScenarioName `
        -RunNumber $RunNumber

    Ensure-Directory $runDir

    Write-Step "============================================================"
    Write-Step "Starting $ScenarioCode / $ScenarioName / run $RunNumber"
    Write-Step "Chaos file: $ChaosFile"
    Write-Step "Results directory: $runDir"
    Write-Step "============================================================"

    Clean-ThesisLab
    Apply-BaseStack
    Set-RecoveryMode -Mode $Mode -CheckpointIntervalSeconds $CheckpointIntervalSeconds

    $experimentStartedUtc = (Get-Date).ToUniversalTime()

    Collect-MetricSnapshot `
        -Path (Join-Path $runDir "T0_initial_metrics.json") `
        -Phase "T0_initial" `
        -Mode $Mode `
        -RunNumber $RunNumber | Out-Null

    Start-Generator

    Wait-CheckpointExists -TimeoutSeconds 180 | Out-Null

    Write-Step "Warmup before auxiliary chaos: $E4ChaosWarmupSeconds seconds"
    Start-Sleep -Seconds $E4ChaosWarmupSeconds

    $beforeChaosSnapshot = Collect-MetricSnapshot `
        -Path (Join-Path $runDir "T1_before_auxiliary_chaos_metrics.json") `
        -Phase "T1_before_auxiliary_chaos" `
        -Mode $Mode `
        -RunNumber $RunNumber

    $beforeChaosCheckpoint = Get-CheckpointDbSnapshot `
        -Phase "T1_before_auxiliary_chaos" `
        -Mode $Mode `
        -RunNumber $RunNumber `
        -Path (Join-Path $runDir "T1_before_auxiliary_chaos_checkpoint_db.json")

    $chaosStartedUtc = (Get-Date).ToUniversalTime()

    Write-Step "Applying auxiliary chaos: $ScenarioName"
    Invoke-CommandChecked "kubectl" @(
        "apply",
        "-f", $ChaosFile
    )

    Write-Step "Observing auxiliary chaos for $E4ChaosObservationSeconds seconds..."
    Start-Sleep -Seconds $E4ChaosObservationSeconds

    $chaosEndedUtc = (Get-Date).ToUniversalTime()

    $duringChaosSnapshot = Collect-MetricSnapshot `
        -Path (Join-Path $runDir "T2_during_auxiliary_chaos_metrics.json") `
        -Phase "T2_during_auxiliary_chaos" `
        -Mode $Mode `
        -RunNumber $RunNumber

    $rangeStatsDuringChaos = Collect-RangeStats `
        -StartUtc $chaosStartedUtc `
        -EndUtc $chaosEndedUtc `
        -Path (Join-Path $runDir "range_stats_during_auxiliary_chaos.json")

    $podKillRecovery = $null

    if ($E4PodKillAfterChaos) {
        Write-Step "Applying PodChaos after auxiliary chaos phase..."
        $podKillRecovery = Invoke-PodKillAndWaitRecovery `
            -RunDir $runDir `
            -PhaseName "T3_recovery_after_auxiliary_chaos" `
            -Mode $Mode `
            -RunNumber $RunNumber
    }

    Invoke-CommandChecked "kubectl" @(
        "delete",
        "-f",
        $ChaosFile,
        "--ignore-not-found"
    ) -AllowFailure

    Wait-GeneratorComplete -TimeoutSeconds $GeneratorTimeoutSeconds

    Start-Sleep -Seconds 10

    $finalSnapshot = Collect-MetricSnapshot `
        -Path (Join-Path $runDir "T4_final_metrics.json") `
        -Phase "T4_final" `
        -Mode $Mode `
        -RunNumber $RunNumber

    $finalCheckpoint = Get-CheckpointDbSnapshot `
        -Phase "T4_final" `
        -Mode $Mode `
        -RunNumber $RunNumber `
        -Path (Join-Path $runDir "T4_final_checkpoint_db.json")

    $experimentEndedUtc = (Get-Date).ToUniversalTime()

    $processedEventsIncreaseFullRun = Query-PrometheusRangeValue `
        -Query "sum(increase(analytics_kafka_events_processed_total[__RANGE__]))" `
        -StartUtc $experimentStartedUtc `
        -EndUtc $experimentEndedUtc

    $rangeStatsFull = Collect-RangeStats `
        -StartUtc $experimentStartedUtc `
        -EndUtc $experimentEndedUtc `
        -Path (Join-Path $runDir "range_stats_full_run.json")

    Export-RunArtifacts -RunDir $runDir

    $summary = [ordered]@{
        series_code = "E4"
        scenario_code = $ScenarioCode
        scenario_name = $ScenarioName
        mode = $Mode
        run_number = $RunNumber
        checkpoint_interval_seconds = $CheckpointIntervalSeconds

        auxiliary_chaos_file = $ChaosFile
        auxiliary_chaos_started_utc = $chaosStartedUtc.ToString("o")
        auxiliary_chaos_ended_utc = $chaosEndedUtc.ToString("o")
        pod_kill_after_auxiliary_chaos = $E4PodKillAfterChaos

        processed_events_before_chaos = Get-MetricFromSnapshot $beforeChaosSnapshot "kafka_events_processed_total"
        processed_events_during_chaos_snapshot = Get-MetricFromSnapshot $duringChaosSnapshot "kafka_events_processed_total"
        processed_events_final = Get-MetricFromSnapshot $finalSnapshot "kafka_events_processed_total"
        processed_events_increase_full_run = $processedEventsIncreaseFullRun

        checkpoint_count_before_chaos = $beforeChaosCheckpoint.checkpoint_count_db
        checkpoint_payload_bytes_before_chaos = $beforeChaosCheckpoint.latest_checkpoint_payload_bytes_db
        checkpoint_count_final = $finalCheckpoint.checkpoint_count_db
        checkpoint_payload_bytes_final = $finalCheckpoint.latest_checkpoint_payload_bytes_db

        cpu_avg_percent_during_chaos = $rangeStatsDuringChaos.cpu_percent_approx.avg
        cpu_max_percent_during_chaos = $rangeStatsDuringChaos.cpu_percent_approx.max
        memory_avg_mb_during_chaos = $rangeStatsDuringChaos.memory_working_set_mb.avg
        memory_max_mb_during_chaos = $rangeStatsDuringChaos.memory_working_set_mb.max
        gc_heap_avg_mb_during_chaos = $rangeStatsDuringChaos.gc_heap_size_mb.avg
        gc_heap_max_mb_during_chaos = $rangeStatsDuringChaos.gc_heap_size_mb.max

        checkpoint_save_duration_p95_during_chaos = $rangeStatsDuringChaos.checkpoint_save_duration_p95.avg
        checkpoint_save_duration_avg_during_chaos = $rangeStatsDuringChaos.checkpoint_save_duration_avg.avg
        event_processing_latency_p95_during_chaos = $rangeStatsDuringChaos.event_processing_latency_p95.avg
        event_processing_latency_avg_during_chaos = $rangeStatsDuringChaos.event_processing_latency_avg.avg

        recovery_time_after_chaos_seconds = if ($null -ne $podKillRecovery) { $podKillRecovery.time_to_readiness_seconds } else { $null }
        recovery_metric_after_chaos_seconds = if ($null -ne $podKillRecovery) { $podKillRecovery.metrics.recovery_last_duration_seconds } else { $null }
        replay_events_after_chaos = if ($null -ne $podKillRecovery) { $podKillRecovery.metrics.recovery_last_replayed_events } else { $null }
        restored_orders_after_chaos = if ($null -ne $podKillRecovery) { $podKillRecovery.metrics.recovery_last_restored_orders } else { $null }

        runtime_orders_final = Get-MetricFromSnapshot $finalSnapshot "runtime_orders_total"
        active_orders_final = Get-MetricFromSnapshot $finalSnapshot "active_orders"
        finished_orders_final = Get-MetricFromSnapshot $finalSnapshot "finished_orders"
        domain_anomalies_proxy = (Get-MetricFromSnapshot $finalSnapshot "orders_with_problems") + (Get-MetricFromSnapshot $finalSnapshot "sla_violations_total")
        recovery_consistency_violations = Get-MetricFromSnapshot $finalSnapshot "recovery_consistency_violations_total"

        cpu_avg_percent_full_run = $rangeStatsFull.cpu_percent_approx.avg
        memory_avg_mb_full_run = $rangeStatsFull.memory_working_set_mb.avg
        gc_heap_avg_mb_full_run = $rangeStatsFull.gc_heap_size_mb.avg

        files = [ordered]@{
            before_auxiliary_chaos_metrics = "T1_before_auxiliary_chaos_metrics.json"
            before_auxiliary_chaos_checkpoint_db = "T1_before_auxiliary_chaos_checkpoint_db.json"
            during_auxiliary_chaos_metrics = "T2_during_auxiliary_chaos_metrics.json"
            range_stats_during_auxiliary_chaos = "range_stats_during_auxiliary_chaos.json"
            final_metrics = "T4_final_metrics.json"
            final_checkpoint_db = "T4_final_checkpoint_db.json"
            range_stats_full_run = "range_stats_full_run.json"
        }
    }

    $summaryPath = Join-Path $runDir "summary.json"
    $summary | ConvertTo-Json -Depth 10 | Out-File -FilePath $summaryPath -Encoding utf8

    return [pscustomobject]$summary
}

function Append-SummaryCsv {
    param(
        [object[]]$Rows,
        [string]$Path
    )

    if ($null -eq $Rows -or $Rows.Count -eq 0) {
        return
    }

    $propertyNames = New-Object System.Collections.Generic.List[string]

    foreach ($row in $Rows) {
        foreach ($property in $row.PSObject.Properties.Name) {
            if (-not $propertyNames.Contains($property)) {
                $propertyNames.Add($property)
            }
        }
    }

    $normalizedRows = foreach ($row in $Rows) {
        $ordered = [ordered]@{}

        foreach ($propertyName in $propertyNames) {
            if ($row.PSObject.Properties.Name -contains $propertyName) {
                $value = $row.$propertyName

                if ($value -is [hashtable] -or $value -is [System.Collections.Specialized.OrderedDictionary] -or $value -is [pscustomobject]) {
                    $ordered[$propertyName] = ($value | ConvertTo-Json -Compress -Depth 10)
                }
                else {
                    $ordered[$propertyName] = $value
                }
            }
            else {
                $ordered[$propertyName] = $null
            }
        }

        [pscustomobject]$ordered
    }

    $normalizedRows | Export-Csv -Path $Path -NoTypeInformation -Encoding UTF8
}

try {
    Ensure-Directory $ResultsRootFull

    Start-PrometheusPortForward

    $allResults = @()

    # E1. Основне порівняння recovery-режимів
    if (Should-RunScenario -ScenarioCode "E1.1" -SeriesCode "E1") {
        if ($Modes -contains "None") {
            for ($i = 1; $i -le $Repetitions; $i++) {
                $resultRaw = @(Run-PodKillExperiment `
                    -SeriesCode "E1" `
                    -ScenarioCode "E1.1" `
                    -ScenarioName "None" `
                    -Mode "None" `
                    -CheckpointIntervalSeconds 999999 `
                    -RunNumber $i)

                $result = $resultRaw |
                    Where-Object { $_ -is [pscustomobject] -and $_.PSObject.Properties.Name -contains "scenario_code" } |
                    Select-Object -Last 1

                if ($null -eq $result) {
                    throw "E1.1 did not return valid summary."
                }

                $allResults += $result
                Append-SummaryCsv -Rows $allResults -Path (Join-Path $ResultsRootFull "ALL-summary.csv")
            }
        }
    }

    if (Should-RunScenario -ScenarioCode "E1.2" -SeriesCode "E1") {
        if ($Modes -contains "LogReplay") {
            for ($i = 1; $i -le $Repetitions; $i++) {
                $resultRaw = @(Run-PodKillExperiment `
                    -SeriesCode "E1" `
                    -ScenarioCode "E1.2" `
                    -ScenarioName "LogReplay" `
                    -Mode "LogReplay" `
                    -CheckpointIntervalSeconds 999999 `
                    -RunNumber $i)

                $result = $resultRaw |
                    Where-Object { $_ -is [pscustomobject] -and $_.PSObject.Properties.Name -contains "scenario_code" } |
                    Select-Object -Last 1

                if ($null -eq $result) {
                    throw "E1.2 did not return valid summary."
                }

                $allResults += $result
                Append-SummaryCsv -Rows $allResults -Path (Join-Path $ResultsRootFull "ALL-summary.csv")
            }
        }
    }

    if (Should-RunScenario -ScenarioCode "E1.3" -SeriesCode "E1") {
        if ($Modes -contains "CheckpointThenReplay") {
            for ($i = 1; $i -le $Repetitions; $i++) {
                $resultRaw = @(Run-PodKillExperiment `
                    -SeriesCode "E1" `
                    -ScenarioCode "E1.3" `
                    -ScenarioName "CheckpointThenReplay" `
                    -Mode "CheckpointThenReplay" `
                    -CheckpointIntervalSeconds 15 `
                    -RunNumber $i)

                $result = $resultRaw |
                    Where-Object { $_ -is [pscustomobject] -and $_.PSObject.Properties.Name -contains "scenario_code" } |
                    Select-Object -Last 1

                if ($null -eq $result) {
                    throw "E1.3 did not return valid summary."
                }

                $allResults += $result
                Append-SummaryCsv -Rows $allResults -Path (Join-Path $ResultsRootFull "ALL-summary.csv")
            }
        }
    }
    # E2. Вплив частоти checkpoint
    foreach ($interval in $E2CheckpointIntervals) {
        $scenarioCode = switch ($interval) {
            5 { "E2.1" }
            15 { "E2.2" }
            30 { "E2.3" }
            default { "E2.interval-$interval" }
        }

        if (Should-RunScenario -ScenarioCode $scenarioCode -SeriesCode "E2") {
            for ($i = 1; $i -le $E2Repetitions; $i++) {
                $resultRaw = @(Run-PodKillExperiment `
                    -SeriesCode "E2" `
                    -ScenarioCode $scenarioCode `
                    -ScenarioName "CheckpointInterval${interval}s" `
                    -Mode "CheckpointThenReplay" `
                    -CheckpointIntervalSeconds $interval `
                    -RunNumber $i)

                $result = $resultRaw |
                    Where-Object { $_ -is [pscustomobject] -and $_.PSObject.Properties.Name -contains "scenario_code" } |
                    Select-Object -Last 1

                if ($null -eq $result) {
                    throw "$scenarioCode did not return valid summary."
                }

                $allResults += $result
                Append-SummaryCsv -Rows $allResults -Path (Join-Path $ResultsRootFull "ALL-summary.csv")
            }
        }
    }

    # E3. Повторний збій після recovery
    if (Should-RunScenario -ScenarioCode "E3.1" -SeriesCode "E3") {
        for ($i = 1; $i -le $E3Repetitions; $i++) {
            $resultRaw = @(Run-DoublePodKillExperiment -RunNumber $i)

            $result = $resultRaw |
                Where-Object { $_ -is [pscustomobject] -and $_.PSObject.Properties.Name -contains "scenario_code" } |
                Select-Object -Last 1

            if ($null -eq $result) {
                throw "E3.1 did not return valid summary."
            }

            $allResults += $result
            Append-SummaryCsv -Rows $allResults -Path (Join-Path $ResultsRootFull "ALL-summary.csv")
        }
    }

    # E4. Допоміжні StressChaos / NetworkChaos
    if (Should-RunScenario -ScenarioCode "E4.1" -SeriesCode "E4") {
        for ($i = 1; $i -le $E4Repetitions; $i++) {
            $resultRaw = @(Run-AuxiliaryChaosExperiment `
                -ScenarioCode "E4.1" `
                -ScenarioName "StressChaos" `
                -ChaosFile $StressChaosFile `
                -RunNumber $i)

            $result = $resultRaw |
                Where-Object { $_ -is [pscustomobject] -and $_.PSObject.Properties.Name -contains "scenario_code" } |
                Select-Object -Last 1

            if ($null -eq $result) {
                throw "E4.1 did not return valid summary."
            }

            $allResults += $result
            Append-SummaryCsv -Rows $allResults -Path (Join-Path $ResultsRootFull "ALL-summary.csv")
        }
    }

    if (($E4NetworkTargets -contains "kafka") -and (Should-RunScenario -ScenarioCode "E4.2-kafka" -SeriesCode "E4")) {
        for ($i = 1; $i -le $E4Repetitions; $i++) {
            $resultRaw = @(Run-AuxiliaryChaosExperiment `
                -ScenarioCode "E4.2-kafka" `
                -ScenarioName "NetworkChaosKafka" `
                -ChaosFile $NetworkKafkaChaosFile `
                -RunNumber $i)

            $result = $resultRaw |
                Where-Object { $_ -is [pscustomobject] -and $_.PSObject.Properties.Name -contains "scenario_code" } |
                Select-Object -Last 1

            if ($null -eq $result) {
                throw "E4.2-kafka did not return valid summary."
            }

            $allResults += $result
            Append-SummaryCsv -Rows $allResults -Path (Join-Path $ResultsRootFull "ALL-summary.csv")
        }
    }

    if (($E4NetworkTargets -contains "postgres") -and (Should-RunScenario -ScenarioCode "E4.2-postgres" -SeriesCode "E4")) {
        for ($i = 1; $i -le $E4Repetitions; $i++) {
            $resultRaw = @(Run-AuxiliaryChaosExperiment `
                -ScenarioCode "E4.2-postgres" `
                -ScenarioName "NetworkChaosPostgres" `
                -ChaosFile $NetworkPostgresChaosFile `
                -RunNumber $i)

            $result = $resultRaw |
                Where-Object { $_ -is [pscustomobject] -and $_.PSObject.Properties.Name -contains "scenario_code" } |
                Select-Object -Last 1

            if ($null -eq $result) {
                throw "E4.2-postgres did not return valid summary."
            }

            $allResults += $result
            Append-SummaryCsv -Rows $allResults -Path (Join-Path $ResultsRootFull "ALL-summary.csv")
        }
    }

    $allJsonPath = Join-Path $ResultsRootFull "ALL-summary.json"
    $allResults | ConvertTo-Json -Depth 20 | Out-File -FilePath $allJsonPath -Encoding utf8

    Write-Step "============================================================"
    Write-Step "Experiment series completed."
    Write-Step "Results root: $ResultsRootFull"
    Write-Step "Summary CSV: $(Join-Path $ResultsRootFull 'ALL-summary.csv')"
    Write-Step "Summary JSON: $allJsonPath"
    Write-Step "============================================================"
}
finally {
    Stop-PrometheusPortForward
}