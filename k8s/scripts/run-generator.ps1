$ErrorActionPreference = "Stop"

$Root = Split-Path -Parent (Split-Path -Parent $PSScriptRoot)

Write-Host "Deleting previous order-event-generator Job if it exists..."
kubectl delete job order-event-generator -n thesis-lab --ignore-not-found

Write-Host "Starting order-event-generator Job..."
kubectl apply -f "$Root/k8s/jobs/order-event-generator-job.yaml"

Write-Host "Waiting for order-event-generator completion..."
kubectl wait `
  --namespace thesis-lab `
  --for=condition=complete job/order-event-generator `
  --timeout=900s

Write-Host "Generator logs:"
kubectl logs job/order-event-generator -n thesis-lab