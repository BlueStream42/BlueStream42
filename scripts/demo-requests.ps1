param(
    [ValidateSet("normal", "404", "503")]
    [string]$Scenario = "normal",

    [ValidateRange(1, 10000)]
    [int]$Count = 25,

    [string]$BaseUrl = "http://localhost:8080"
)

$ErrorActionPreference = "Stop"
Get-Command curl.exe -ErrorAction Stop | Out-Null

$runId = Get-Date -Format "yyyyMMdd-HHmmss"
$base = $BaseUrl.TrimEnd("/")

switch ($Scenario) {
    "normal" {
        $url = "$base/?demo=$runId"
        $expectedStatus = "200"
    }
    "404" {
        $url = "$base/demo-missing-$runId"
        $expectedStatus = "404"
    }
    "503" {
        $url = "$base/demo-server-error?demo=$runId"
        $expectedStatus = "503"
    }
}

Write-Host "Sending $Count requests: scenario=$Scenario, run=$runId"

$matched = 0

for ($i = 1; $i -le $Count; $i++) {
    $curlArgs = @(
        "--silent", "--show-error",
        "--connect-timeout", "5",
        "--max-time", "10",
        "--output", "NUL",
        "--write-out", "%{http_code}"
    )

    if ($Scenario -eq "503") {
        $curlArgs += @("--header", "Host: demo.local")
    }

    $status = & curl.exe @curlArgs $url

    if ($LASTEXITCODE -ne 0) {
        throw "Request $i failed to connect or complete."
    }

    Write-Host "Request ${i}: HTTP $status"

    if ($status -eq $expectedStatus) {
        $matched++
    }
}

Write-Host "Finished: $matched/$Count returned expected HTTP $expectedStatus."

if ($matched -ne $Count) {
    throw "Some responses were unexpected. Check NGINX and the demo configuration."
}