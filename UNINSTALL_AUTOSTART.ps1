[CmdletBinding()]
param()
$ErrorActionPreference = "SilentlyContinue"
$TaskName = "Neutral Compute Pipeline"
Unregister-ScheduledTask -TaskName $TaskName -Confirm:$false
Write-Host "Autostart removed: $TaskName"
