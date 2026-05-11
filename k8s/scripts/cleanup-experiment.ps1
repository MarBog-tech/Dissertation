$ErrorActionPreference = "Stop"

$Root = Split-Path -Parent (Split-Path -Parent $PSScriptRoot)

Write-Host "Deleting Chaos Mesh experiments..."
kubectl delete -f "$Root/k8s/chaos/pod-kill-analytics.yaml" --ignore-not-found
kubectl delete -f "$Root/k8s/chaos/network-delay-kafka.yaml" --ignore-not-found
kubectl delete -f "$Root/k8s/chaos/network-delay-postgres.yaml" --ignore-not-found
kubectl delete -f "$Root/k8s/chaos/stress-analytics-cpu-memory.yaml" --ignore-not-found

Write-Host "Deleting generator Job..."
kubectl delete job order-event-generator -n thesis-lab --ignore-not-found

Write-Host "Cleanup completed. Base services were not deleted."