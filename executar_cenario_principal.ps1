# Cenário principal: 1 produtor (5 mensagens, 60 s de intervalo) + 5 consumidores concorrentes
$ErrorActionPreference = "Stop"
$base = Split-Path -Parent $PSScriptRoot
$py = Join-Path $PSScriptRoot ".venv\Scripts\python.exe"
$logs = Join-Path $base "logs"
New-Item -ItemType Directory -Force $logs | Out-Null
Remove-Item "$logs\c*.log","$logs\produtor.log","$logs\principal.log" -ErrorAction SilentlyContinue

$procs = @()
foreach ($i in 1..5) {
    $procs += Start-Process -FilePath $py `
        -ArgumentList "consumidor.py --id C$i --destino queue://trabalho.fila --timeout 300" `
        -WorkingDirectory $PSScriptRoot `
        -RedirectStandardOutput "$logs\c$i.log" `
        -NoNewWindow -PassThru
}

Start-Sleep -Seconds 2
& $py (Join-Path $PSScriptRoot "produtor.py") --destino queue://trabalho.fila --quantidade 5 --intervalo 60 |
    Tee-Object -FilePath "$logs\produtor.log"

$procs | Wait-Process
Get-Content "$logs\c*.log","$logs\produtor.log" | Sort-Object | Set-Content "$logs\principal.log"
Write-Host "`n--- LOG CONSOLIDADO ---"
Get-Content "$logs\principal.log"
