# Registers the Hub as a scheduled task that starts at boot, for a VPS that
# must come back up on its own after a restart. Run once, as Administrator:
#   powershell -ExecutionPolicy Bypass -File scripts\install-autostart.ps1
# Remove it with:  Unregister-ScheduledTask -TaskName TradeReplicatorHub
$ErrorActionPreference = "Stop"
$root = Split-Path -Parent $PSScriptRoot
$bat  = Join-Path $root "scripts\start-hub.bat"
if (-not (Test-Path $bat)) { throw "start-hub.bat not found at $bat" }

$action  = New-ScheduledTaskAction -Execute $bat -WorkingDirectory $root
$trigger = New-ScheduledTaskTrigger -AtStartup
$settings = New-ScheduledTaskSettingsSet -AllowStartIfOnBatteries `
            -DontStopIfGoingOnBatteries -RestartCount 3 -RestartInterval (New-TimeSpan -Minutes 1)

Register-ScheduledTask -TaskName "TradeReplicatorHub" -Action $action -Trigger $trigger `
  -Settings $settings -RunLevel Highest -Force | Out-Null

Write-Host "Registered. The Hub will start at boot."
Write-Host "MetaTrader terminals are NOT started by this task: a broker that asks"
Write-Host "for a one-time code needs a person at the first login after a reboot."
