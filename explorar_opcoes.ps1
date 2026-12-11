# Exploração de opções de envio no ActiveMQ via AMQP 1.0
# 1) Fan-out (Topic): 1 produtor -> 3 assinantes simultâneos
# 2) Persistência (durable=True vs durable=False) sobrevivendo a docker restart
# 3) Assinatura durável (DurableSubscription) com assinante offline
# 4) Seletor JMS + Prioridade + TTL (expiração)
$ErrorActionPreference = "Stop"
$base = Split-Path -Parent $PSScriptRoot
$py = Join-Path $PSScriptRoot ".venv\Scripts\python.exe"
$logs = Join-Path $base "logs"
New-Item -ItemType Directory -Force $logs | Out-Null

Write-Host "=== 1. FAN-OUT (topic://eventos.fanout) ==="
Remove-Item "$logs\fan_*.log" -ErrorAction SilentlyContinue
$subs = @()
foreach ($i in 1..3) {
    $subs += Start-Process -FilePath $py `
        -ArgumentList "consumidor.py --id S$i --destino topic://eventos.fanout --quantidade 2 --timeout 15" `
        -WorkingDirectory $PSScriptRoot -RedirectStandardOutput "$logs\fan_s$i.log" -NoNewWindow -PassThru
}
Start-Sleep -Seconds 2
& $py (Join-Path $PSScriptRoot "produtor.py") --destino topic://eventos.fanout --quantidade 2 --intervalo 1 |
    Tee-Object -FilePath "$logs\fan_pub.log"
$subs | Wait-Process
Get-Content "$logs\fan_s*.log","$logs\fan_pub.log" | Sort-Object | Set-Content "$logs\opcao1_fanout.log"

Write-Host "`n=== 2. PERSISTENCIA (durable=True vs False + docker restart) ==="
& $py (Join-Path $PSScriptRoot "produtor.py") --destino queue://teste.persistencia --quantidade 2 --intervalo 0.5 |
    Tee-Object -FilePath "$logs\pers_pub1.log"
& $py (Join-Path $PSScriptRoot "produtor.py") --destino queue://teste.persistencia --quantidade 2 --intervalo 0.5 --nao-persistente |
    Tee-Object -FilePath "$logs\pers_pub2.log"
Write-Host "[DOCKER] Reiniciando container activemq..."
wsl -d Ubuntu -u root -- /usr/bin/docker restart activemq | Out-Null
Start-Sleep -Seconds 10
& $py (Join-Path $PSScriptRoot "consumidor.py") --id P_POS_RESTART --destino queue://teste.persistencia --quantidade 4 --timeout 5 |
    Tee-Object -FilePath "$logs\pers_cons.log"
Get-Content "$logs\pers_pub1.log","$logs\pers_pub2.log","$logs\pers_cons.log" | Set-Content "$logs\opcao2_persistencia.log"

Write-Host "`n=== 3. ASSINATURA DURAVEL (DurableSubscription) ==="
# Registra a assinatura durável e fecha antes da publicação
& $py (Join-Path $PSScriptRoot "consumidor.py") --id D1 --destino topic://eventos.duravel --duravel --timeout 2 |
    Tee-Object -FilePath "$logs\dur_reg.log"
# Publica enquanto D1 está offline
& $py (Join-Path $PSScriptRoot "produtor.py") --destino topic://eventos.duravel --quantidade 2 --intervalo 0.5 |
    Tee-Object -FilePath "$logs\dur_pub.log"
# D1 reconecta e recebe as mensagens acumuladas
& $py (Join-Path $PSScriptRoot "consumidor.py") --id D1 --destino topic://eventos.duravel --duravel --quantidade 2 --timeout 5 |
    Tee-Object -FilePath "$logs\dur_rec.log"
Get-Content "$logs\dur_reg.log","$logs\dur_pub.log","$logs\dur_rec.log" | Set-Content "$logs\opcao3_duravel.log"

Write-Host "`n=== 4. SELETOR JMS + PRIORIDADE + TTL ==="
# Envia 1 mensagem normal (prio 2), 1 urgente (prio 9) e 1 com TTL=2000ms
& $py (Join-Path $PSScriptRoot "produtor.py") --destino queue://teste.filtros --quantidade 1 --intervalo 0 --prioridade 2 --tipo normal |
    Tee-Object -FilePath "$logs\fil_pub1.log"
& $py (Join-Path $PSScriptRoot "produtor.py") --destino queue://teste.filtros --quantidade 1 --intervalo 0 --prioridade 9 --tipo urgente |
    Tee-Object -FilePath "$logs\fil_pub2.log"
& $py (Join-Path $PSScriptRoot "produtor.py") --destino queue://teste.filtros --quantidade 1 --intervalo 0 --prioridade 5 --tipo urgente --ttl 2000 |
    Tee-Object -FilePath "$logs\fil_pub3.log"
Start-Sleep -Seconds 3  # aguarda a 3a mensagem (TTL 2s) expirar no broker
& $py (Join-Path $PSScriptRoot "consumidor.py") --id F_URGENTE --destino queue://teste.filtros --seletor "tipo = 'urgente'" --quantidade 2 --timeout 4 |
    Tee-Object -FilePath "$logs\fil_cons_urg.log"
& $py (Join-Path $PSScriptRoot "consumidor.py") --id F_RESTO --destino queue://teste.filtros --quantidade 2 --timeout 4 |
    Tee-Object -FilePath "$logs\fil_cons_resto.log"
Get-Content "$logs\fil_pub*.log","$logs\fil_cons_*.log" | Set-Content "$logs\opcao4_filtros_ttl.log"
