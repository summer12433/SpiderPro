# Read-only pre-install inventory for the Windows Worker target.
# This script does not create, start, stop, delete, or reconfigure services,
# scheduled tasks, directories, ACLs, certificates, or firewall settings.
[CmdletBinding()]
param(
    [Parameter(Mandatory=$true)][string] $Root,
    [Parameter(Mandatory=$true)][string] $ExpectedSid,
    [Parameter(Mandatory=$true)][int] $ExpectedSessionId,
    [Parameter(Mandatory=$true)][string] $ExpectedComputer,
    [string] $ServiceName = 'CrawlerWorkerAgent',
    [string] $TaskName = 'CrawlerInteractiveRunner',
    [Parameter(Mandatory=$true)][string] $GatewayAddress,
    [int] $GatewayPort = 443
)

function Inspect-WorkerHost {
    [CmdletBinding()]
    param(
        [Parameter(Mandatory=$true)][string] $Root,
        [Parameter(Mandatory=$true)][string] $ExpectedSid,
        [Parameter(Mandatory=$true)][int] $ExpectedSessionId,
        [Parameter(Mandatory=$true)][string] $ExpectedComputer,
        [string] $ServiceName = 'CrawlerWorkerAgent',
        [string] $TaskName = 'CrawlerInteractiveRunner',
        [Parameter(Mandatory=$true)][string] $GatewayAddress,
        [int] $GatewayPort = 443
    )

    Set-StrictMode -Version Latest
    $ErrorActionPreference = 'Stop'
    $ProgressPreference = 'SilentlyContinue'

if ($ExpectedSid -notmatch '^S-1-5-21-(?:[0-9]+-){2}[0-9]+-[0-9]+$') {
    throw 'EXPECTED_SID_INVALID'
}
if ($ExpectedSessionId -le 0 -or $ExpectedSessionId -gt 65535) {
    throw 'EXPECTED_SESSION_INVALID'
}
if ($ExpectedComputer -notmatch '^[A-Za-z0-9._-]+$') {
    throw 'EXPECTED_COMPUTER_INVALID'
}
if ($ServiceName -notmatch '^[A-Za-z0-9._-]+$' -or $TaskName -notmatch '^[A-Za-z0-9._-]+$') {
    throw 'SERVICE_OR_TASK_NAME_INVALID'
}
if ($GatewayAddress -notmatch '^(?:[0-9]{1,3}\.){3}[0-9]{1,3}$') {
    throw 'GATEWAY_ADDRESS_INVALID'
}
if ($GatewayPort -lt 1 -or $GatewayPort -gt 65535) {
    throw 'GATEWAY_PORT_INVALID'
}
if ($Root -notmatch '^[A-Za-z]:[\\/]' -or
    ($Root -split '[\\/]') -contains '..' -or
    ($Root -split '[\\/]') -contains '.') {
    throw 'ROOT_INVALID'
}
$Root = [IO.Path]::GetFullPath($Root).TrimEnd('\')
if ($Root.Length -lt 4 -or $Root.StartsWith('C:\Windows', [StringComparison]::OrdinalIgnoreCase)) {
    throw 'ROOT_INVALID'
}

function Get-PathOwner([string] $Path) {
    try { return (Get-Acl -LiteralPath $Path).Owner } catch { return $null }
}

function Get-PathSha256([string] $Path) {
    if (-not (Test-Path -LiteralPath $Path -PathType Leaf)) { return $null }
    try { return (Get-FileHash -LiteralPath $Path -Algorithm SHA256).Hash.ToLowerInvariant() }
    catch { return $null }
}

function Get-PathRecord([string] $Path) {
    $item = Get-Item -LiteralPath $Path -Force -ErrorAction SilentlyContinue
    if ($null -eq $item) {
        return [ordered]@{
            path = $Path
            exists = $false
            sha256 = $null
            bytes = $null
            owner = $null
            attributes = $null
            reparse_point = $false
        }
    }
    return [ordered]@{
        path = $Path
        exists = $true
        sha256 = if ($item.PSIsContainer) { $null } else { Get-PathSha256 $Path }
        bytes = if ($item.PSIsContainer) { $null } else { $item.Length }
        owner = Get-PathOwner $Path
        attributes = $item.Attributes.ToString()
        reparse_point = (($item.Attributes -band [IO.FileAttributes]::ReparsePoint) -ne 0)
    }
}

$identity = [Security.Principal.WindowsIdentity]::GetCurrent()
$principal = New-Object Security.Principal.WindowsPrincipal($identity)
try {
    $adminSid = (New-Object Security.Principal.NTAccount('admin')).Translate(
        [Security.Principal.SecurityIdentifier]
    ).Value
} catch {
    $adminSid = $null
}

$sessionLines = @(query user 2>$null)
$sessionPattern = '^\s*admin\s+.*\s+' + [regex]::Escape([string]$ExpectedSessionId) +
    '\s+(Active|Disc|Conn|Disconnected)\b'
$matchingSessions = @($sessionLines | Where-Object { $_ -match $sessionPattern })

$rootExists = Test-Path -LiteralPath $Root -PathType Container
$rootRecord = Get-PathRecord $Root
$rootTopLevel = @()
if ($rootExists) {
    $rootTopLevel = @(Get-ChildItem -LiteralPath $Root -Force -ErrorAction SilentlyContinue |
        Select-Object -First 30 -ExpandProperty Name)
}

$expectedFiles = @(
    'bin\worker-agent.exe',
    'bin\interactive-runner.exe',
    'etc\worker.json',
    'etc\runner.json',
    'tls\ca.pem',
    'tls\worker.pem',
    'tls\worker-key.pem'
)
$fileRecords = @()
foreach ($relative in $expectedFiles) {
    $fileRecords += Get-PathRecord (Join-Path $Root $relative)
}

$runtimeRecords = @()
foreach ($path in @(
    'C:\ProgramData\miniconda3\python.exe',
    'C:\nvm4w\nodejs\node.exe',
    'C:\Program Files\Google\Chrome\Application\chrome.exe'
)) {
    $runtimeRecords += Get-PathRecord $path
}

$serviceRows = @(Get-CimInstance Win32_Service -Filter ("Name='" + $ServiceName + "'") -ErrorAction SilentlyContinue)
$service = $null
if ($serviceRows.Count -gt 0) {
    $row = $serviceRows[0]
    $service = [ordered]@{
        name = $row.Name
        state = $row.State
        start_mode = $row.StartMode
        start_name = $row.StartName
        process_id = $row.ProcessId
    }
}

$task = $null
$taskRows = @(Get-ScheduledTask -TaskName $TaskName -ErrorAction SilentlyContinue)
if ($taskRows.Count -gt 0) {
    $row = $taskRows[0]
    $task = [ordered]@{
        name = $row.TaskName
        path = $row.TaskPath
        state = [string]$row.State
        user_id = [string]$row.Principal.UserId
        logon_type = [string]$row.Principal.LogonType
        run_level = [string]$row.Principal.RunLevel
        action_arguments_collected = $false
    }
}

$workerProcesses = @(Get-CimInstance Win32_Process -ErrorAction SilentlyContinue |
    Where-Object { $_.Name -in @('worker-agent.exe', 'interactive-runner.exe') } |
    Select-Object ProcessId, Name, SessionId)

$listenerRows = @(Get-NetTCPConnection -State Listen -ErrorAction SilentlyContinue |
    Where-Object { $_.LocalPort -in @(443, 3389, 5985, 5986) } |
    Select-Object LocalAddress, LocalPort, OwningProcess)

$gatewayReachable = $false
$gatewayError = $null
$tcp = New-Object Net.Sockets.TcpClient
try {
    $pending = $tcp.BeginConnect($GatewayAddress, $GatewayPort, $null, $null)
    if ($pending.AsyncWaitHandle.WaitOne(5000, $false)) {
        $tcp.EndConnect($pending)
        $gatewayReachable = $true
    } else {
        $gatewayError = 'TIMEOUT'
    }
} catch {
    $gatewayError = $_.Exception.GetType().Name
} finally {
    $tcp.Close()
}

$checks = [ordered]@{
    expected_computer = ($env:COMPUTERNAME -ieq $ExpectedComputer)
    current_identity_is_administrator = $principal.IsInRole(
        [Security.Principal.WindowsBuiltInRole]::Administrator
    )
    expected_admin_sid = ($adminSid -eq $ExpectedSid)
    expected_session_present = ($matchingSessions.Count -gt 0)
    root_absent_before_install = (-not $rootExists)
    service_absent_before_install = ($null -eq $service)
    task_absent_before_install = ($null -eq $task)
    no_worker_or_runner_process = ($workerProcesses.Count -eq 0)
    gateway_reachable = $gatewayReachable
    required_runtimes_present = (@($runtimeRecords | Where-Object { -not $_.exists }).Count -eq 0)
}
$pass = -not ($checks.Values -contains $false)

    [ordered]@{
        schema = 'crawler.windows-worker-preinstall-inventory.v1'
        generated_utc = [DateTime]::UtcNow.ToString('o')
        pass = $pass
        read_only = $true
        actions_executed = $false
        computer = $env:COMPUTERNAME
        account = $identity.Name
        account_sid = $identity.User.Value
        administrator = $principal.IsInRole([Security.Principal.WindowsBuiltInRole]::Administrator)
        process_session_id = [Diagnostics.Process]::GetCurrentProcess().SessionId
        expected_computer = $ExpectedComputer
        expected_sid = $ExpectedSid
        expected_session_id = $ExpectedSessionId
        admin_sid = $adminSid
        interactive_sessions = $sessionLines
        matching_sessions = $matchingSessions
        root = $Root
        root_exists = $rootExists
        root_record = $rootRecord
        root_top_level_names = $rootTopLevel
        expected_files = $fileRecords
        runtimes = $runtimeRecords
        service_name = $ServiceName
        service = $service
        task_name = $TaskName
        task = $task
        worker_processes = $workerProcesses
        listeners = $listenerRows
        gateway = [ordered]@{
            address = $GatewayAddress
            port = $GatewayPort
            reachable = $gatewayReachable
            error_type = $gatewayError
        }
        checks = $checks
    } | ConvertTo-Json -Depth 10 -Compress
}

Inspect-WorkerHost -Root $Root -ExpectedSid $ExpectedSid -ExpectedSessionId $ExpectedSessionId -ExpectedComputer $ExpectedComputer -ServiceName $ServiceName -TaskName $TaskName -GatewayAddress $GatewayAddress -GatewayPort $GatewayPort
