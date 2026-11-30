param(
    [ValidateSet('Install', 'Start', 'Stop', 'Status', 'FlashOn', 'FlashOff', 'FlashCheck')]
    [string]$Action = 'Status'
)
# A per-user, persistent foreground Compose task. No credentials are stored here.
$ErrorActionPreference = 'Stop'
$TaskName = 'BookTrade-Demo'
$Repo = Split-Path -Parent $PSScriptRoot
$WslRepo = (& wsl.exe -d Ubuntu-24.04 -u root --exec wslpath -a ($Repo.Replace('\', '/')) | Out-String).Trim()
if ($LASTEXITCODE -ne 0 -or -not $WslRepo.StartsWith('/mnt/')) { throw 'Cannot resolve the fixed worktree in Ubuntu-24.04.' }
$Arguments = '-d Ubuntu-24.04 -u root -- bash "' + $WslRepo + '/scripts/demo.sh" serve'
$Task = Get-ScheduledTask -TaskName $TaskName -ErrorAction SilentlyContinue
if ($Task -and ($Task.Actions.Arguments -ne $Arguments)) {
    throw 'A different BookTrade-Demo task exists. Inspect it; this script will not overwrite it.'
}
if ($Action -in @('Install', 'Start') -and -not $Task) {
    $Identity = [System.Security.Principal.WindowsIdentity]::GetCurrent().Name
    $Principal = New-ScheduledTaskPrincipal -UserId $Identity -LogonType Interactive -RunLevel Limited
    $Trigger = New-ScheduledTaskTrigger -AtLogOn -User $Identity
    $TaskAction = New-ScheduledTaskAction -Execute "$env:WINDIR\System32\wsl.exe" -Argument $Arguments -WorkingDirectory $Repo
    $Settings = New-ScheduledTaskSettingsSet -ExecutionTimeLimit ([TimeSpan]::Zero) -MultipleInstances IgnoreNew -AllowStartIfOnBatteries -DontStopIfGoingOnBatteries -RestartCount 3 -RestartInterval (New-TimeSpan -Minutes 1)
    Register-ScheduledTask -TaskName $TaskName -Action $TaskAction -Trigger $Trigger -Principal $Principal -Settings $Settings -Description 'BookTrade demo: foreground Compose, one API, static Vue, retained demo database; no monitoring or Stream.' | Out-Null
    $Task = Get-ScheduledTask -TaskName $TaskName
}
if ($Action -eq 'Start') {
    if ($Task.State -ne 'Running') { Start-ScheduledTask -TaskName $TaskName }
    $Client = New-Object System.Net.WebClient
    $Client.Proxy = $null
    $Ready = $false
    try {
        for ($Attempt = 0; $Attempt -lt 90; $Attempt++) {
            try {
                $Health = $Client.DownloadString('http://127.0.0.1:5181/health/ready') | ConvertFrom-Json
                if ($Health.status -eq 'ready') { $Ready = $true; break }
            } catch { }
            if ((Get-ScheduledTask -TaskName $TaskName).State -ne 'Running') {
                $Result = (Get-ScheduledTaskInfo -TaskName $TaskName).LastTaskResult
                throw "BookTrade task exited before readiness (result=$Result); inspect scripts/demo.sh logs."
            }
            Start-Sleep -Seconds 1
        }
    } finally { $Client.Dispose() }
    if (-not $Ready) { throw 'Demo did not become HTTP-ready within 90 attempts; inspect scoped container logs.' }
} elseif ($Action -in @('FlashOn', 'FlashOff', 'FlashCheck')) {
    if (-not $Task -or $Task.State -ne 'Running') { throw 'Start the persistent demo task before changing flash mode.' }
    $Operation = @{ FlashOn = 'flash-on'; FlashOff = 'flash-off'; FlashCheck = 'flash-check' }[$Action]
    & wsl.exe -d Ubuntu-24.04 -u root -- bash "$WslRepo/scripts/demo.sh" $Operation
    if ($LASTEXITCODE -ne 0) { throw "Demo operation $Operation failed; inspect scoped logs and preserve pending requests." }
} elseif ($Action -eq 'Stop') {
    & wsl.exe -d Ubuntu-24.04 -u root -- bash "$WslRepo/scripts/demo.sh" stop
    if ($LASTEXITCODE -ne 0) { throw 'Compose stop failed; task was not forcibly terminated.' }
    if ($Task) { Stop-ScheduledTask -TaskName $TaskName }
}
Get-ScheduledTask -TaskName $TaskName -ErrorAction SilentlyContinue | Select-Object TaskName, State
if ($Action -ne 'Install') {
    & wsl.exe -d Ubuntu-24.04 -u root -- bash "$WslRepo/scripts/demo.sh" status
    if ($LASTEXITCODE -ne 0) { throw 'Compose status failed.' }
}
