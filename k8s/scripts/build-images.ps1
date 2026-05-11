$ErrorActionPreference = "Stop"

$Root = Split-Path -Parent (Split-Path -Parent $PSScriptRoot)

$AnalyticsImage = "thesis/analytics-service:1.0.1"
$GeneratorImage = "thesis/order-event-generator:1.0.0"

Write-Host "Repository root: $Root"
Write-Host "Building $AnalyticsImage ..."
docker build `
  -f "$Root/AnalyticsService/Dockerfile" `
  -t $AnalyticsImage `
  "$Root"

Write-Host "Building $GeneratorImage ..."
docker build `
  -f "$Root/OrderEventGenerator/Dockerfile" `
  -t $GeneratorImage `
  "$Root"

$MinikubeExists = Get-Command minikube -ErrorAction SilentlyContinue

if ($null -ne $MinikubeExists) {
    Write-Host "Loading images into Minikube ..."
    minikube image load $AnalyticsImage
    minikube image load $GeneratorImage
}
else {
    Write-Host "Minikube was not found. Images were built only in the local Docker daemon."
}

Write-Host "Images are ready."