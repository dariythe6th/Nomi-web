$ErrorActionPreference = 'Stop'
$workerUrl = 'https://nomi-practice6.dunya-rodionova.workers.dev'

Write-Host 'Cloudflare Worker deployment and live security check' -ForegroundColor Cyan
Write-Host "Worker URL: $workerUrl"
npm run deploy
if ($LASTEXITCODE -ne 0) { throw 'Cloudflare deployment failed.' }

$page = Invoke-WebRequest -Uri $workerUrl -UseBasicParsing
Write-Host "GET / -> HTTP $([int]$page.StatusCode)"
$assets = Invoke-WebRequest -Uri "$workerUrl/shared/crypto.mjs" -UseBasicParsing
Write-Host "GET /shared/crypto.mjs -> HTTP $([int]$assets.StatusCode), $($assets.Headers['Content-Type'])"

$env:NOMI_ORIGIN = $workerUrl
npm run verify:live-tamper
$verificationExit = $LASTEXITCODE
Remove-Item Env:NOMI_ORIGIN -ErrorAction SilentlyContinue
if ($verificationExit -ne 0) { throw 'Live WebSocket security check failed.' }

$stats = Invoke-RestMethod -Uri "$workerUrl/stats"
Write-Host 'Final live Worker counters:'
$stats | ConvertTo-Json -Depth 3
Read-Host 'Press Enter to close this evidence window'
