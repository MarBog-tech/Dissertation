$ErrorActionPreference = "Stop"

$Root = Split-Path -Parent (Split-Path -Parent $PSScriptRoot)

function Invoke-Native {
    param(
        [Parameter(Mandatory = $true)]
        [string]$File,

        [Parameter(Mandatory = $true)]
        [string[]]$Arguments,

        [switch]$AllowFailure
    )

    $stdoutFile = [System.IO.Path]::GetTempFileName()
    $stderrFile = [System.IO.Path]::GetTempFileName()

    try {
        $process = Start-Process `
            -FilePath $File `
            -ArgumentList $Arguments `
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

        if ($process.ExitCode -ne 0 -and -not $AllowFailure) {
            throw "Native command failed with exit code $($process.ExitCode): $File $($Arguments -join ' ')"
        }

        return $process.ExitCode
    }
    finally {
        Remove-Item $stdoutFile -ErrorAction SilentlyContinue
        Remove-Item $stderrFile -ErrorAction SilentlyContinue
    }
}

Write-Host "Applying namespace..."
Invoke-Native "kubectl" @(
    "apply",
    "-f",
    "$Root/k8s/base/00-namespace.yaml"
)

Write-Host "Installing or upgrading Kafka Helm release..."
Invoke-Native "helm" @(
    "upgrade",
    "--install",
    "kafka",
    "oci://registry-1.docker.io/bitnamicharts/kafka",
    "-n",
    "thesis-lab",
    "-f",
    "$Root/helm/kafka-values.yaml"
)

Write-Host "Waiting for Kafka controller pod..."
Invoke-Native "kubectl" @(
    "wait",
    "--namespace",
    "thesis-lab",
    "--for=condition=Ready",
    "pod",
    "-l",
    "app.kubernetes.io/name=kafka,app.kubernetes.io/instance=kafka",
    "--timeout=300s"
)

Write-Host "Applying base Kubernetes resources..."
Invoke-Native "kubectl" @("apply", "-f", "$Root/k8s/base/01-configmap.yaml")
Invoke-Native "kubectl" @("apply", "-f", "$Root/k8s/base/02-secret.yaml")
Invoke-Native "kubectl" @("apply", "-f", "$Root/k8s/base/03-postgres-pvc.yaml")
Invoke-Native "kubectl" @("apply", "-f", "$Root/k8s/base/04-postgres-statefulset.yaml")
Invoke-Native "kubectl" @("apply", "-f", "$Root/k8s/base/05-postgres-service.yaml")
Invoke-Native "kubectl" @("apply", "-f", "$Root/k8s/base/06-postgres-schema-configmap.yaml")

Write-Host "Waiting for PostgreSQL..."
Invoke-Native "kubectl" @(
    "wait",
    "--namespace",
    "thesis-lab",
    "--for=condition=Ready",
    "pod",
    "-l",
    "app=postgres",
    "--timeout=180s"
)

Write-Host "Running PostgreSQL schema Job..."
Invoke-Native "kubectl" @(
    "delete",
    "job",
    "postgres-schema-init",
    "-n",
    "thesis-lab",
    "--ignore-not-found"
) -AllowFailure

Invoke-Native "kubectl" @(
    "apply",
    "-f",
    "$Root/k8s/base/07-postgres-schema-job.yaml"
)

Invoke-Native "kubectl" @(
    "wait",
    "--namespace",
    "thesis-lab",
    "--for=condition=complete",
    "job/postgres-schema-init",
    "--timeout=180s"
)

Write-Host "Running Kafka topics Job..."
Invoke-Native "kubectl" @(
    "delete",
    "job",
    "kafka-topics-init",
    "-n",
    "thesis-lab",
    "--ignore-not-found"
) -AllowFailure

Invoke-Native "kubectl" @(
    "apply",
    "-f",
    "$Root/k8s/base/10-kafka-topics-job.yaml"
)

Invoke-Native "kubectl" @(
    "wait",
    "--namespace",
    "thesis-lab",
    "--for=condition=complete",
    "job/kafka-topics-init",
    "--timeout=180s"
)

Write-Host "Deploying AnalyticsService..."
Invoke-Native "kubectl" @("apply", "-f", "$Root/k8s/base/08-analytics-service-deployment.yaml")
Invoke-Native "kubectl" @("apply", "-f", "$Root/k8s/base/09-analytics-service-service.yaml")

Write-Host "Waiting for AnalyticsService..."
Invoke-Native "kubectl" @(
    "rollout",
    "status",
    "deployment/analytics-service",
    "-n",
    "thesis-lab",
    "--timeout=240s"
)

Write-Host "Applying monitoring objects if monitoring namespace exists..."

$monitoringNamespace = & kubectl get namespace monitoring --ignore-not-found -o name 2>$null

if (-not [string]::IsNullOrWhiteSpace(($monitoringNamespace | Out-String))) {
    Invoke-Native "kubectl" @(
        "apply",
        "-f",
        "$Root/k8s/monitoring/analytics-servicemonitor.yaml"
    )

    Invoke-Native "kubectl" @(
        "apply",
        "-f",
        "$Root/k8s/monitoring/grafana-dashboard-configmap.yaml"
    )
}
else {
    Write-Host "Namespace 'monitoring' not found. Skipping ServiceMonitor and Grafana dashboard."
}

Write-Host "Base stack is ready."