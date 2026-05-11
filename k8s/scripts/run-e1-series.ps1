param(
    [int]$Repetitions = 3,

    # Очікувана повна кількість Kafka-подій у прогоні.
    # Якщо фактична кількість інша, зміни це значення після контрольного прогону.
    [int]$ExpectedEvents = 480,

    # Частка оброблених подій, після якої вноситься збій.
    [double]$FailureFraction = 0.75,

    [int]$MaxWaitForFailurePointSeconds = 600,
    [int]$GeneratorTimeoutSeconds = 900,

    [string]$ResultsRoot = "experiment-results\E1",

    # Якщо Prometheus port-forward уже запущений вручну, можна передати -SkipPrometheusPortForward.
    [switch]$SkipPrometheusPortForward,

    # Якщо потрібно запустити тільки окремі режими:
    # -Modes None
    # -Modes LogReplay
    # -Modes CheckpointThenReplay
    [string[]]$Modes = @("None", "LogReplay", "CheckpointThenReplay")
)

$ErrorActionPreference = "Stop"
$PSNativeCommandUseErrorActionPreference = $false

$Root = (Resolve-Path (Join-Path $PSScriptRoot "..\..")).Path
$ResultsRootFull = Join-Path $Root $ResultsRoot
$ChaosPodKillFile = Join-Path $Root "k8s\chaos\pod-kill-analytics.yaml"
$GeneratorJobFile = Join-Path $Root "k8s\jobs\order-event-generator-job.yaml"
$ApplyBaseScript = Join-Path $Root "k8s\scripts\apply-base.ps1"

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

    # Необов'язкові деталізовані метрики.
    # Якщо вони не експортуються твоїм кодом, у JSON буде null.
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
    Write-Step "Deleting previous PodChaos if it exists..."

    Invoke-CommandChecked "kubectl" @(
        "delete",
        "-f",
        $ChaosPodKillFile,
        "--ignore-not-found"
    ) -AllowFailure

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

function Apply-BaseStack {
    Write-Step "Applying base stack..."

    $output = & $ApplyBaseScript 2>&1
    $code = $LASTEXITCODE

    foreach ($line in $output) {
        Write-Host $line
    }

    if ($code -ne 0) {
        throw "apply-base.ps1 failed with exit code $code."
    }
}

function Set-RecoveryMode {
    param([string]$Mode)

    $checkpointInterval = "999999"

    if ($Mode -eq "CheckpointThenReplay") {
        $checkpointInterval = "15"
    }

    Write-Step "Setting recovery mode: $Mode, checkpoint interval: $checkpointInterval"

    $patchObj = [ordered]@{
        data = [ordered]@{
            RECOVERY_MODE = $Mode
            CHECKPOINT_INTERVAL_SECONDS = $checkpointInterval
        }
    }

    $patch = $patchObj | ConvertTo-Json -Compress -Depth 5

    $patchDir = Join-Path $ResultsRootFull "_patches"

    if (-not (Test-Path $patchDir)) {
        New-Item -ItemType Directory -Path $patchDir | Out-Null
    }

    $safeMode = $Mode -replace '[^a-zA-Z0-9_-]', '_'
    $patchFile = Join-Path $patchDir "analytics-config-patch-$safeMode.json"

    # Запис без BOM, щоб kubectl гарантовано прочитав файл як коректний JSON.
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

function Run-OneExperiment {
    param(
        [string]$ScenarioCode,
        [string]$Mode,
        [int]$RunNumber
    )

    $scenarioName = "${ScenarioCode}_${Mode}"
    $runName = "run-{0:D2}" -f $RunNumber
    $runDir = Join-Path $ResultsRootFull (Join-Path $scenarioName $runName)

    Ensure-Directory $runDir

    Write-Step "============================================================"
    Write-Step "Starting $scenarioName / $runName"
    Write-Step "Results directory: $runDir"
    Write-Step "============================================================"

    Clean-ThesisLab
    Apply-BaseStack
    Set-RecoveryMode $Mode

    $initialSnapshot = Collect-MetricSnapshot `
        -Path (Join-Path $runDir "T0_initial_metrics.json") `
        -Phase "T0_initial" `
        -Mode $Mode `
        -RunNumber $RunNumber

    Start-Generator

    if ($Mode -eq "CheckpointThenReplay") {
        Wait-CheckpointExists -TimeoutSeconds 180 | Out-Null
    }

    $processedAtFailurePoint = Wait-ProcessedEventsThreshold `
        -Target $TargetProcessedEvents `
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
    $oldPod = Get-AnalyticsPod

    if ($null -eq $oldPod) {
        throw "analytics-service pod was not found before failure."
    }

    $oldPodName = [string]$oldPod.metadata.name
    $oldPodUid = [string]$oldPod.metadata.uid

    Write-Step "Old analytics pod: $oldPodName / $oldPodUid"

    $failureInjectedUtc = (Get-Date).ToUniversalTime()

    Write-Step "Applying PodChaos..."
    Invoke-CommandChecked "kubectl" @(
        "apply",
        "-f", $ChaosPodKillFile
    )

    $newPod = Wait-NewAnalyticsPodRunning -OldUid $oldPodUid -TimeoutSeconds 240
    $newPodRunningUtc = (Get-Date).ToUniversalTime()

    $newPodName = [string]$newPod.metadata.name
    $newPodUid = [string]$newPod.metadata.uid

    Write-Step "New analytics pod is Running: $newPodName / $newPodUid"

    Invoke-CommandChecked "kubectl" @(
        "wait",
        "pod/$newPodName",
        "-n", "thesis-lab",
        "--for=condition=Ready",
        "--timeout=240s"
    )

    $newPodReadyUtc = (Get-Date).ToUniversalTime()
    Write-Step "Waiting 5 seconds for Prometheus scrape after readiness..."
    Start-Sleep -Seconds 5

    $afterReadySnapshot = Collect-MetricSnapshot `
        -Path (Join-Path $runDir "T2_after_readiness_metrics.json") `
        -Phase "T2_after_readiness" `
        -Mode $Mode `
        -RunNumber $RunNumber
    
    $afterReadyCheckpointDbSnapshot = Get-CheckpointDbSnapshot `
        -Phase "T2_after_readiness" `
        -Mode $Mode `
        -RunNumber $RunNumber `
        -Path (Join-Path $runDir "T2_after_readiness_checkpoint_db.json")
    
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

    Export-RunArtifacts -RunDir $runDir

    Invoke-CommandChecked "kubectl" @(
        "delete",
        "-f", $ChaosPodKillFile,
        "--ignore-not-found"
    ) -AllowFailure

    $podRestartTimeSeconds = [Math]::Round(($newPodRunningUtc - $failureInjectedUtc).TotalSeconds, 6)
    $timeToReadinessSeconds = [Math]::Round(($newPodReadyUtc - $failureInjectedUtc).TotalSeconds, 6)
    $podRunningToReadySeconds = [Math]::Round(($newPodReadyUtc - $newPodRunningUtc).TotalSeconds, 6)

    $runtimeBefore = Get-MetricFromSnapshot $preFailureSnapshot "runtime_orders_total"
    $runtimeAfterReady = Get-MetricFromSnapshot $afterReadySnapshot "runtime_orders_total"
    $runtimeFinal = Get-MetricFromSnapshot $finalSnapshot "runtime_orders_total"

    $lostAfterReady = Max-ZeroDifference $runtimeBefore $runtimeAfterReady
    $lostFinal = Max-ZeroDifference $runtimeBefore $runtimeFinal

    $ordersWithProblems = Get-MetricFromSnapshot $finalSnapshot "orders_with_problems"
    $slaViolations = Get-MetricFromSnapshot $finalSnapshot "sla_violations_total"
    $recoveryConsistencyViolations = Get-MetricFromSnapshot $finalSnapshot "recovery_consistency_violations_total"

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
        scenario_code = $ScenarioCode
        mode = $Mode
        run_number = $RunNumber

        expected_events = $ExpectedEvents
        failure_fraction = $FailureFraction
        target_processed_events = $TargetProcessedEvents
        processed_events_at_failure_point = $processedAtFailurePoint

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
        processed_events_before_failure = Get-MetricFromSnapshot $preFailureSnapshot "kafka_events_processed_total"
        runtime_orders_before_failure = $runtimeBefore
        active_orders_before_failure = Get-MetricFromSnapshot $preFailureSnapshot "active_orders"
        finished_orders_before_failure = Get-MetricFromSnapshot $preFailureSnapshot "finished_orders"

        runtime_orders_after_readiness = $runtimeAfterReady
        active_orders_after_readiness = Get-MetricFromSnapshot $afterReadySnapshot "active_orders"
        finished_orders_after_readiness = Get-MetricFromSnapshot $afterReadySnapshot "finished_orders"

        runtime_orders_final = $runtimeFinal
        active_orders_final = Get-MetricFromSnapshot $finalSnapshot "active_orders"
        finished_orders_final = Get-MetricFromSnapshot $finalSnapshot "finished_orders"

        lost_runtime_objects_after_readiness = $lostAfterReady
        lost_runtime_objects_final = $lostFinal

        total_recovery_time_metric_seconds = Get-MetricFromSnapshot $afterReadySnapshot "recovery_last_duration_seconds"
        restore_or_replay_duration_metric_seconds = Get-MetricFromSnapshot $afterReadySnapshot "recovery_last_restore_seconds"
        validation_duration_metric_seconds = Get-MetricFromSnapshot $afterReadySnapshot "recovery_last_validation_seconds"
        replayed_events_total_metric = Get-MetricFromSnapshot $afterReadySnapshot "recovery_last_replayed_events"
        restored_orders_total_metric = Get-MetricFromSnapshot $afterReadySnapshot "recovery_last_restored_orders"
        checkpoint_age_seconds_metric = Get-MetricFromSnapshot $afterReadySnapshot "recovery_last_checkpoint_age_seconds"

        checkpoint_payload_bytes_metric = Get-MetricFromSnapshot $afterReadySnapshot "checkpoint_payload_bytes"
        checkpoints_created_total_metric = Get-MetricFromSnapshot $afterReadySnapshot "checkpoints_created_total"

        checkpoint_load_duration_seconds_optional = Get-MetricFromSnapshot $afterReadySnapshot "checkpoint_load_duration_seconds"
        state_rehydration_duration_seconds_optional = Get-MetricFromSnapshot $afterReadySnapshot "state_rehydration_duration_seconds"
        tail_replay_duration_seconds_optional = Get-MetricFromSnapshot $afterReadySnapshot "tail_replay_duration_seconds"
        post_validation_duration_seconds_optional = Get-MetricFromSnapshot $afterReadySnapshot "post_validation_duration_seconds"
        checkpoint_count_db_before_failure = $preFailureCheckpointDbSnapshot.checkpoint_count_db
        checkpoint_payload_bytes_db_before_failure = $preFailureCheckpointDbSnapshot.latest_checkpoint_payload_bytes_db
        checkpoint_age_seconds_db_before_failure = $preFailureCheckpointDbSnapshot.latest_checkpoint_age_seconds_db
        latest_checkpoint_created_at_db_before_failure = $preFailureCheckpointDbSnapshot.latest_checkpoint_created_at_db
        
        checkpoint_count_db_after_readiness = $afterReadyCheckpointDbSnapshot.checkpoint_count_db
        checkpoint_payload_bytes_db_after_readiness = $afterReadyCheckpointDbSnapshot.latest_checkpoint_payload_bytes_db
        checkpoint_age_seconds_db_after_readiness = $afterReadyCheckpointDbSnapshot.latest_checkpoint_age_seconds_db
        latest_checkpoint_created_at_db_after_readiness = $afterReadyCheckpointDbSnapshot.latest_checkpoint_created_at_db
        
        checkpoint_count_db_final = $finalCheckpointDbSnapshot.checkpoint_count_db
        checkpoint_payload_bytes_db_final = $finalCheckpointDbSnapshot.latest_checkpoint_payload_bytes_db
        checkpoint_age_seconds_db_final = $finalCheckpointDbSnapshot.latest_checkpoint_age_seconds_db
        latest_checkpoint_created_at_db_final = $finalCheckpointDbSnapshot.latest_checkpoint_created_at_db
        
        consistency_violations_proxy = $consistencyProxy

        files = [ordered]@{
            t0_initial_metrics = "T0_initial_metrics.json"
            t1_before_failure_metrics = "T1_before_failure_metrics.json"
            t2_after_readiness_metrics = "T2_after_readiness_metrics.json"
            t3_final_metrics = "T3_final_metrics.json"
            t1_before_failure_checkpoint_db = "T1_before_failure_checkpoint_db.json"
            t2_after_readiness_checkpoint_db = "T2_after_readiness_checkpoint_db.json"
            t3_final_checkpoint_db = "T3_final_checkpoint_db.json"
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

function Append-SummaryCsv {
    param(
        [object[]]$Rows,
        [string]$Path
    )

    $Rows |
        Select-Object `
            scenario_code,
            mode,
            run_number,
            expected_events,
            failure_fraction,
            target_processed_events,
            processed_events_at_failure_point,
            pod_restart_time_seconds,
            time_to_readiness_seconds,
            pod_running_to_ready_seconds,
            processed_events_before_failure,
            runtime_orders_before_failure,
            active_orders_before_failure,
            finished_orders_before_failure,
            runtime_orders_after_readiness,
            active_orders_after_readiness,
            finished_orders_after_readiness,
            runtime_orders_final,
            active_orders_final,
            finished_orders_final,
            lost_runtime_objects_after_readiness,
            lost_runtime_objects_final,
            total_recovery_time_metric_seconds,
            restore_or_replay_duration_metric_seconds,
            validation_duration_metric_seconds,
            replayed_events_total_metric,
            restored_orders_total_metric,
            checkpoint_age_seconds_metric,
            checkpoint_payload_bytes_metric,
            checkpoints_created_total_metric,
            checkpoint_count_db_before_failure,
            checkpoint_payload_bytes_db_before_failure,
            checkpoint_age_seconds_db_before_failure,
            latest_checkpoint_created_at_db_before_failure,
            checkpoint_count_db_after_readiness,
            checkpoint_payload_bytes_db_after_readiness,
            checkpoint_age_seconds_db_after_readiness,
            latest_checkpoint_created_at_db_after_readiness,
            checkpoint_count_db_final,
            checkpoint_payload_bytes_db_final,
            checkpoint_age_seconds_db_final,
            latest_checkpoint_created_at_db_final,
            checkpoint_load_duration_seconds_optional,
            state_rehydration_duration_seconds_optional,
            tail_replay_duration_seconds_optional,
            post_validation_duration_seconds_optional,
            consistency_violations_proxy |
        Export-Csv -Path $Path -NoTypeInformation -Encoding UTF8
}

try {
    Ensure-Directory $ResultsRootFull

    Start-PrometheusPortForward

    $allResults = @()

    foreach ($mode in $Modes) {
        $scenarioCode = switch ($mode) {
            "None" { "E1.1" }
            "LogReplay" { "E1.2" }
            "CheckpointThenReplay" { "E1.3" }
            default { throw "Unsupported mode: $mode" }
        }

        for ($i = 1; $i -le $Repetitions; $i++) {
            $resultRaw = @(Run-OneExperiment `
                -ScenarioCode $scenarioCode `
                -Mode $mode `
                -RunNumber $i)
            
            $result = $resultRaw |
                Where-Object {
                    $_ -is [pscustomobject] -and
                    $_.PSObject.Properties.Name -contains "scenario_code"
                } |
                Select-Object -Last 1
            
            if ($null -eq $result) {
                throw "Run-OneExperiment did not return a valid summary object for mode=$mode run=$i."
            }
            
            $allResults += $result

            $summaryCsvPath = Join-Path $ResultsRootFull "E1-summary.csv"
            Append-SummaryCsv -Rows $allResults -Path $summaryCsvPath

            Write-Step "Run completed: $scenarioCode / $mode / run $i"
            Write-Step "Summary CSV updated: $summaryCsvPath"
        }
    }

    $allJsonPath = Join-Path $ResultsRootFull "E1-summary.json"
    $allResults | ConvertTo-Json -Depth 10 | Out-File -FilePath $allJsonPath -Encoding utf8

    Write-Step "============================================================"
    Write-Step "E1 series completed."
    Write-Step "Results root: $ResultsRootFull"
    Write-Step "Summary CSV: $(Join-Path $ResultsRootFull 'E1-summary.csv')"
    Write-Step "Summary JSON: $allJsonPath"
    Write-Step "============================================================"
}
finally {
    Stop-PrometheusPortForward
}