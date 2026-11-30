<#
.SYNOPSIS
    Renders the Worker Windows-service install PLAN and the exact controlled
    commands an operator would run.

.DESCRIPTION
    Default mode is Plan. This script never calls CreateService, never starts,
    stops, deletes, or reconfigures a service, and never elevates. The Worker
    process itself only ever asks the SCM whether it was already launched as a
    service (svc.IsWindowsService) and then reports its lifecycle states.

    Path ownership is enforced: the binary and --config must both live under the
    approved installation root, and neither may contain a traversal segment.

.PARAMETER Name
    Registered service name. It is only used to render the plan.

.EXAMPLE
    ./install-worker-service.ps1 -Root 'D:\crawler-worker' `
      -Binary 'D:\crawler-worker\bin\worker-agent.exe' `
      -Config 'D:\crawler-worker\etc\agent.json' `
      -RunAs '.\crawlerworker'

.EXAMPLE
    ./install-worker-service.ps1 ... -Execute -ConfirmOwnsHost
    # Still only stages the plan; it performs no system change.
#>
[CmdletBinding()]
param(
	[string] $Name = 'CrawlerWorkerAgent',
	[string] $Root = '',
	[string] $Binary = '',
	[string] $Config = '',
	[string] $RunAs = '',
	[string] $DisplayName = 'Crawler Monitoring Platform Worker Agent',
	[string] $Description = 'Outbound mTLS Worker agent for the crawler monitoring platform.',
	[int] $StopTimeoutSeconds = 40,
	[ValidateSet('demand', 'auto')][string] $StartMode = 'demand',
	[switch] $Execute,
	[switch] $ConfirmOwnsHost,
	[string] $PlanDir = 'plan'
)

Set-StrictMode -Version Latest
$ErrorActionPreference = 'Stop'

function Stop-Plan {
	param([string] $Reason)
	Write-Output ('WORKER_SERVICE_PLAN_REJECTED: ' + $Reason)
	exit 2
}

function Test-UnsafePath {
	param([string] $Value)
	if ([string]::IsNullOrWhiteSpace($Value)) { return $true }
	if ($Value.Contains("`n") -or $Value.Contains("`t")) { return $true }
	# Reject any traversal segment and any character that could widen a command.
	foreach ($segment in $Value -split '[\\/]+') {
		if ($segment -eq '..') { return $true }
	}
	if ($Value -match '[;"''`$|&<>]') { return $true }
	return $false
}

function Test-UnderRoot {
	param([string] $Candidate, [string] $Base)
	$full = [System.IO.Path]::GetFullPath($Candidate)
	$rootFull = [System.IO.Path]::GetFullPath($Base)
	if (-not $rootFull.EndsWith([System.IO.Path]::DirectorySeparatorChar)) {
		$rootFull += [System.IO.Path]::DirectorySeparatorChar
	}
	return $full.StartsWith($rootFull, [System.StringComparison]::OrdinalIgnoreCase) -and
		$full.Length -gt $rootFull.Length
}

if ($Execute -and -not $ConfirmOwnsHost) {
	Stop-Plan 'Execute requires -ConfirmOwnsHost: no system service may be touched without an explicit operator decision'
}

if ([string]::IsNullOrWhiteSpace($Root)) { Stop-Plan '-Root is required' }
if ([string]::IsNullOrWhiteSpace($Binary)) { Stop-Plan '-Binary is required' }
if ([string]::IsNullOrWhiteSpace($Config)) { Stop-Plan '-Config is required' }
if ([string]::IsNullOrWhiteSpace($RunAs)) { Stop-Plan '-RunAs is required: a Worker must not default to LocalSystem' }

foreach ($pair in @(
		@('-Root', $Root),
		@('-Binary', $Binary),
		@('-Config', $Config)
	)) {
	if (Test-UnsafePath $pair[1]) { Stop-Plan ($pair[0] + ' is not a safe path') }
	if (-not [System.IO.Path]::IsPathRooted($pair[1])) { Stop-Plan ($pair[0] + ' must be absolute') }
}

if (-not (Test-UnderRoot $Binary $Root)) { Stop-Plan '-Binary must live under -Root' }
if (-not (Test-UnderRoot $Config $Root)) { Stop-Plan '-Config must live under -Root' }

if ($Name -match '[^A-Za-z0-9._-]' -or $Name.StartsWith('-')) { Stop-Plan '-Name has unsupported characters' }
foreach ($forbidden in @('LocalSystem', 'localsystem', 'LocalService', 'NetworkService')) {
	if ($RunAs -ieq $forbidden) { Stop-Plan ('-RunAs must not be ' + $forbidden) }
}
if ($StopTimeoutSeconds -lt 5 -or $StopTimeoutSeconds -gt 3600) { Stop-Plan '-StopTimeoutSeconds must be between 5 and 3600' }
if ($PlanDir.StartsWith('/') -or $PlanDir.StartsWith('\') -or [System.IO.Path]::IsPathRooted($PlanDir) -or $PlanDir.Contains('..')) {
	Stop-Plan '-PlanDir must be a relative path inside the working directory'
}

$planPath = Join-Path $PlanDir ($Name + '.plan.txt')
$null = New-Item -ItemType Directory -Force -Path ([System.IO.Path]::GetDirectoryName($planPath))

if (Test-Path -LiteralPath $Binary) {
	$binaryState = 'present on this host'
} else {
	$binaryState = 'NOT PRESENT on this host (plan still rendered; verify before any operator action)'
}
if (Test-Path -LiteralPath $Config) {
	$configState = 'present on this host'
} else {
	$configState = 'NOT PRESENT on this host (plan still rendered; verify before any operator action)'
}

$lines = @(
	'# Worker Windows service plan for ' + $Name
	'# mode=' + $(if ($Execute) { 'execute-staged' } else { 'plan' })
	'# This plan performs NO system change: no service is created, started, stopped, deleted, or reconfigured.'
	'# The Worker process never self-registers; it only answers the SCM that already launched it.'
	''
	'# Service identity: ' + $RunAs
	'# Installation root: ' + $Root
	'# Binary: ' + $Binary + ' -> ' + $binaryState
	'# Config: ' + $Config + ' -> ' + $configState
	''
	'1. register the service ONLY on an explicit operator decision (binaryPath must be quoted):'
	'   sc.exe create ' + $Name + ' binPath= "\"' + $Binary + '\" --config \"' + $Config + '\"" start= ' + $StartMode + ' obj= ' + $RunAs + ' DisplayName= "' + $DisplayName + '"'
	'2. describe the service:'
	'   sc.exe description ' + $Name + ' "' + $Description + '"'
	'2b. the stop wait is enforced inside the process: service.Options.StopTimeout'
	'    (' + $StopTimeoutSeconds + 's here) bounds cancel-and-settle and the process reports SERVICE_STOP_TIMEOUT with a non-zero exit if it cannot'
	'    settle. This plan writes NO registry value and never suggests changing the'
	'    machine-wide WaitToKillServiceTimeout. The SCM host-side stop budget is'
	'    separate operator policy and must be measured on the target host before it'
	'    is relied upon.'
	'3. restart only on failure, matching the process lifecycle contract:'
	'   sc.exe failure ' + $Name + ' reset= 86400 actions= restart/60000/restart/60000/none/0'
	'4. start and verify:'
	'   sc.exe start ' + $Name
	'   sc.exe query ' + $Name
	'   # expected transitions: START_PENDING -> RUNNING -> STOP_PENDING -> STOPPED'
	'5. stop under control and confirm the bounded wait:'
	'   sc.exe stop ' + $Name
	''
	'# rollback (operator action, never automatic):'
	'#   sc.exe delete ' + $Name
	'# Note: SCM stop is a SHUTDOWN request to the process; the process cancels its'
	'# agent runner and reports a coded SERVICE_STOP_TIMEOUT if it cannot settle in time.'
)

Set-Content -LiteralPath $planPath -Value $lines -Encoding UTF8
Get-Content -LiteralPath $planPath
Write-Output ''
Write-Output ('# rendered plan: ' + $planPath)

if (-not $Execute) {
	Write-Output 'WORKER_SERVICE_PLAN_READY: actions_executed=false services_touched=none'
	exit 0
}

Write-Output 'WORKER_SERVICE_EXECUTE_STAGED: actions_executed=false services_touched=none'
Write-Output '# execute mode still performs no system change; the operator applies the numbered steps above.'
exit 0
