<# Plan only. Uses an EXISTING logon token. Never registers or starts a task. #>
[CmdletBinding()]
param(
    [Parameter(Mandatory=$true)][string] $Root,
    [Parameter(Mandatory=$true)][string] $Sid,
    [Parameter(Mandatory=$true)][int] $SessionId,
    [Parameter(Mandatory=$true)][string] $PlanDir,
    [string] $Name = 'CrawlerInteractiveRunner'
)
Set-StrictMode -Version Latest
$ErrorActionPreference = 'Stop'
function Reject { throw 'RUNNER_PLAN_INPUT_REJECTED' }
if ($Sid -notmatch '^S-1-5-21-(?:[0-9]+-){2}[0-9]+-[0-9]+$' -or $SessionId -le 0) { Reject }
if ($Name -notmatch '^CrawlerInteractiveRunner(?:-[A-Za-z0-9_-]+)?$') { Reject }
if ($Root -notmatch '^[A-Za-z]:[\\/][A-Za-z0-9_\\/.-]+$' -or
    ($Root -split '[\\/]') -contains '..' -or ($Root -split '[\\/]') -contains '.') { Reject }
$Root = [System.IO.Path]::GetFullPath($Root).TrimEnd('\')
if ($Root.Length -lt 4 -or $Root.StartsWith('C:\Windows', [System.StringComparison]::OrdinalIgnoreCase)) { Reject }
if (Test-Path -LiteralPath $PlanDir) { throw 'RUNNER_PLAN_FRESH_DIRECTORY_REQUIRED' }
$parent = Split-Path -Parent ([System.IO.Path]::GetFullPath($PlanDir))
if (-not (Test-Path -LiteralPath $parent -PathType Container)) { Reject }
$binary = Join-Path $Root 'bin\interactive-runner.exe'
$config = Join-Path $Root 'etc\runner.json'
$command = [System.Security.SecurityElement]::Escape($binary)
$arguments = [System.Security.SecurityElement]::Escape('--config "' + $config + '"')
$working = [System.Security.SecurityElement]::Escape($Root)
$xml = @"
<?xml version="1.0" encoding="UTF-16"?>
<Task version="1.2" xmlns="http://schemas.microsoft.com/windows/2004/02/mit/task">
  <RegistrationInfo><Description>REVIEW ONLY: existing Session $SessionId; no automatic logon.</Description></RegistrationInfo>
  <Triggers />
  <Principals><Principal id="Runner"><UserId>$Sid</UserId><LogonType>InteractiveToken</LogonType><RunLevel>LeastPrivilege</RunLevel></Principal></Principals>
  <Settings><MultipleInstancesPolicy>IgnoreNew</MultipleInstancesPolicy><DisallowStartIfOnBatteries>false</DisallowStartIfOnBatteries><StopIfGoingOnBatteries>false</StopIfGoingOnBatteries><AllowStartOnDemand>true</AllowStartOnDemand><Enabled>true</Enabled><ExecutionTimeLimit>PT0S</ExecutionTimeLimit><RestartOnFailure><Interval>PT1M</Interval><Count>3</Count></RestartOnFailure></Settings>
  <Actions Context="Runner"><Exec><Command>$command</Command><Arguments>$arguments</Arguments><WorkingDirectory>$working</WorkingDirectory></Exec></Actions>
</Task>
"@
$null = New-Item -ItemType Directory -Path $PlanDir
$utf8 = New-Object System.Text.UTF8Encoding($false)
$utf16 = New-Object System.Text.UnicodeEncoding($false, $true)
[System.IO.File]::WriteAllText((Join-Path $PlanDir ($Name + '.xml')), $xml, $utf16)
$plan = @"
STAGED_NOT_INSTALLED. actions_executed=false; tasks_registered=false; services_started=false.
Existing identity SID=$Sid, Session=$SessionId. These are suggestions, not live verification.
After separate approval: verify the current token SID and the existing WTS Session; compare runner.json allowed_session_ids/user/caller SIDs.
Run interactive-runner.exe --config <absolute runner.json> --check-config IN THAT SESSION first.
Only then may an operator register this XML and explicitly start the named task.
InteractiveToken uses an existing token, stores no password and creates no logon Session.
No trigger is installed by this plan. Missing/mismatched Session must refuse headed work; never fall back to Session0.
Rollback: stop ONLY this newly approved task; verify its process tree exited, then unregister ONLY that exact task if created by this release.
Do not unregister a pre-existing task; restore its exported XML only after ownership and approval checks.
Task stop/cgroup-equivalent graceful behavior has NOT been verified on the target.
"@
[System.IO.File]::WriteAllText((Join-Path $PlanDir 'runner-plan.txt'), $plan, $utf8)
Write-Output 'RUNNER_PLAN_STAGED_NOT_INSTALLED'
