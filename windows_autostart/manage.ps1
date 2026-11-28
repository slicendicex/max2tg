param(
    [Parameter(Mandatory = $true, Position = 0)]
    [ValidateSet('install', 'remove', 'start', 'stop', 'status', 'run')]
    [string]$Command,
    [string]$Distro = 'Ubuntu',
    [string]$Project
)

$ErrorActionPreference = 'Stop'
$taskName = 'max2tg-windows-autostart'
$authRequiredExitCode = 78
$ruleName = 'max2tg-wsl-happ-20808'
$root = Join-Path ([Environment]::GetFolderPath('CommonApplicationData')) $taskName
$configFile = Join-Path $root 'config.json'
$ownedFile = Join-Path $root 'owned-portproxy.txt'
$stopFile = Join-Path $root 'stop.request'
$logFile = Join-Path $root 'autostart.log'
$wsl = Join-Path $env:SystemRoot 'System32\wsl.exe'
$netsh = Join-Path $env:SystemRoot 'System32\netsh.exe'
$portKey = 'HKLM:\SYSTEM\CurrentControlSet\Services\PortProxy\v4tov4\tcp'
$target = '127.0.0.1/10808'
$identity = [Security.Principal.WindowsIdentity]::GetCurrent()
$principal = New-Object Security.Principal.WindowsPrincipal($identity)
$admins = New-Object Security.Principal.SecurityIdentifier('S-1-5-32-544')
$system = New-Object Security.Principal.SecurityIdentifier('S-1-5-18')
if (-not $principal.IsInRole($admins)) {
    throw 'Open Windows PowerShell as administrator using the account that owns the WSL distribution.'
}

function Initialize-Directory {
    if (-not (Test-Path -LiteralPath $root)) {
        $acl = New-Object Security.AccessControl.DirectorySecurity
        $acl.SetOwner($admins)
        $acl.SetAccessRuleProtection($true, $false)
        foreach ($sid in @($admins, $system)) {
            $access = New-Object Security.AccessControl.FileSystemAccessRule(
                $sid, 'FullControl', 'ContainerInherit,ObjectInherit', 'None', 'Allow'
            )
            $acl.AddAccessRule($access)
        }
        [void][IO.Directory]::CreateDirectory($root, $acl)
    }

    $item = Get-Item -LiteralPath $root -Force
    $acl = Get-Acl -LiteralPath $root
    if (-not $item.PSIsContainer -or ($item.Attributes -band [IO.FileAttributes]::ReparsePoint) -or
        -not $acl.AreAccessRulesProtected -or
        $acl.GetOwner([Security.Principal.SecurityIdentifier]) -notin @($admins, $system)) {
        throw 'The installation directory is not secured for an elevated scheduled task.'
    }
    foreach ($access in $acl.GetAccessRules($true, $true, [Security.Principal.SecurityIdentifier])) {
        if ($access.AccessControlType -eq 'Allow' -and $access.IdentityReference -notin @($admins, $system)) {
            throw 'Unexpected access to the installation directory.'
        }
    }
}

function Write-Event([string]$Message) {
    if ((Test-Path -LiteralPath $logFile) -and (Get-Item -LiteralPath $logFile).Length -ge 262144) {
        Move-Item -LiteralPath $logFile -Destination "$logFile.1" -Force
    }
    Add-Content -LiteralPath $logFile -Encoding Ascii -Value ("{0:o} {1}" -f [DateTimeOffset]::Now, $Message)
}

function Get-Task {
    Get-ScheduledTask -TaskPath '\' -TaskName $taskName -ErrorAction SilentlyContinue
}

function Get-FirewallRule {
    Get-NetFirewallRule -PolicyStore PersistentStore -Name $ruleName -ErrorAction SilentlyContinue
}

function Test-IPv4([string]$Value) {
    $address = $null
    [Net.IPAddress]::TryParse($Value, [ref]$address) -and
        $address.AddressFamily -eq [Net.Sockets.AddressFamily]::InterNetwork -and
        $address.ToString() -ceq $Value -and
        $address.GetAddressBytes()[0] -in (1..223) -and $address.GetAddressBytes()[0] -ne 127
}

function Get-PortTarget([string]$Address) {
    if (Test-Path -LiteralPath $portKey) {
        (Get-Item -LiteralPath $portKey).GetValue("$Address/20808")
    }
}

function Invoke-PortProxy([string]$Action, [string]$Address) {
    $arguments = @('interface', 'portproxy', $Action, 'v4tov4', "listenaddress=$Address", 'listenport=20808')
    if ($Action -ne 'delete') {
        $arguments += 'connectaddress=127.0.0.1', 'connectport=10808'
    }
    & $netsh @arguments | Out-Null
    if ($LASTEXITCODE -ne 0) { throw 'PortProxy command failed.' }
}

function Get-OwnedPortProxy {
    if (Test-Path -LiteralPath $ownedFile) {
        $value = (Get-Content -LiteralPath $ownedFile -Raw).Trim()
        if (-not (Test-IPv4 $value)) { throw 'Invalid PortProxy ownership record.' }
        $value
    }
}

function Remove-OwnedPortProxy {
    $address = Get-OwnedPortProxy
    if ($address) {
        if ((Get-PortTarget $address) -eq $target) {
            Invoke-PortProxy 'delete' $address
            if ((Get-PortTarget $address) -eq $target) { throw 'PortProxy entry was not deleted.' }
        }
        Remove-Item -LiteralPath $ownedFile
    }
}

function Get-PortListeners {
    [Net.NetworkInformation.IPGlobalProperties]::GetIPGlobalProperties().GetActiveTcpListeners() |
        Where-Object Port -eq 20808
}

function Sync-Network([string]$Gateway, [string]$Guest) {
    $phase = 'wsl-route'
    try {
        if (-not (Test-IPv4 $Gateway) -or -not (Test-IPv4 $Guest) -or $Gateway -eq $Guest) {
            throw 'Invalid WSL NAT addresses.'
        }
        $adapter = Get-NetIPAddress -AddressFamily IPv4 -IPAddress $Gateway |
            Where-Object InterfaceAlias -like 'vEthernet (WSL*' | Select-Object -First 1
        if (-not $adapter -or $adapter.PrefixLength -le 0 -or $adapter.PrefixLength -ge 32) {
            throw 'Gateway is not assigned to the WSL NAT adapter.'
        }
        $local = ([Net.IPAddress]::Parse($Gateway)).GetAddressBytes()
        $remote = ([Net.IPAddress]::Parse($Guest)).GetAddressBytes()
        for ($bit = 0; $bit -lt $adapter.PrefixLength; $bit++) {
            $index = [int][Math]::Floor($bit / 8)
            $mask = 128 -shr ($bit % 8)
            if (($local[$index] -band $mask) -ne ($remote[$index] -band $mask)) {
                throw 'Guest is outside the WSL NAT subnet.'
            }
        }

        $phase = 'portproxy'
        $owned = Get-OwnedPortProxy
        if ($owned -and $owned -ne $Gateway) { Remove-OwnedPortProxy }
        $current = Get-PortTarget $Gateway
        $listeners = Get-PortListeners
        $anyListener = $listeners | Where-Object { $_.Address.ToString() -in @('0.0.0.0', '::') }
        if ((Get-PortTarget '0.0.0.0') -or (Get-PortTarget '*') -or $anyListener) {
            throw 'A wildcard listener already uses port 20808.'
        }
        if ($current -and $current -ne $target) { throw 'A conflicting PortProxy entry already exists.' }
        $listening = $listeners | Where-Object { $_.Address.ToString() -eq $Gateway }
        if (-not $current -and $listening) { throw 'A conflicting listener already uses the WSL gateway port.' }

        $phase = 'firewall'
        $firewall = Get-FirewallRule
        $matches = $false
        if ($firewall) {
            $addresses = $firewall | Get-NetFirewallAddressFilter
            $ports = $firewall | Get-NetFirewallPortFilter
            $interfaces = $firewall | Get-NetFirewallInterfaceFilter
            $matches = (
                $firewall.Enabled -eq 'True' -and $firewall.Direction -eq 'Inbound' -and
                $firewall.Action -eq 'Allow' -and $firewall.Profile -eq 'Any' -and
                $firewall.EdgeTraversalPolicy -eq 'Block' -and $ports.Protocol -in @('TCP', '6') -and
                ($ports.LocalPort -join ',') -eq '20808' -and ($ports.RemotePort -join ',') -eq 'Any' -and
                (($addresses.LocalAddress -join ',') -replace '/32$') -eq $Gateway -and
                (($addresses.RemoteAddress -join ',') -replace '/32$') -eq $Guest -and
                ($interfaces.InterfaceAlias -join ',') -eq $adapter.InterfaceAlias
            )
        }
        if (-not $matches) {
            if ($firewall) { $firewall | Remove-NetFirewallRule }
            New-NetFirewallRule -PolicyStore PersistentStore -Name $ruleName -DisplayName 'max2tg WSL to Happ' -Enabled True -Direction Inbound -Action Allow -Profile Any -EdgeTraversalPolicy Block -InterfaceAlias $adapter.InterfaceAlias -Protocol TCP -LocalPort 20808 -LocalAddress $Gateway -RemoteAddress $Guest | Out-Null
        }

        $phase = 'ip-helper'
        if ((Get-Service -Name iphlpsvc).Status -ne 'Running') { Start-Service -Name iphlpsvc }
        $phase = 'portproxy'
        if (-not $current) {
            # Record ownership before mutation so uninstall can recover after an interruption.
            [IO.File]::WriteAllText($ownedFile, $Gateway)
            Invoke-PortProxy 'add' $Gateway
        } elseif (-not $listening) {
            Invoke-PortProxy 'set' $Gateway
        }
        if ((Get-PortTarget $Gateway) -ne $target) { throw 'PortProxy entry could not be verified.' }
    } catch {
        $_.Exception.Data['max2tg-network-stage'] = $phase
        throw
    }
}

function Get-NetworkHeartbeatReply([string]$Message) {
    if ($Message -ceq 'route unavailable') {
        return @{ Reply = 'blocked'; Event = 'network-wsl-route-unavailable' }
    }
    if ($Message -cnotmatch '^route (?<gateway>[0-9.]+) (?<guest>[0-9.]+)$') { return }
    $gateway = $Matches.gateway
    $guest = $Matches.guest
    try {
        # Reconcile even when the address pair is identical to the previous heartbeat.
        Sync-Network $gateway $guest
        return @{ Reply = "ready $gateway $guest"; Event = 'network-ready' }
    } catch {
        # Never log an error message or an IP address. Only the stage is public.
        $phase = $_.Exception.Data['max2tg-network-stage']
        if ($phase -notin @('wsl-route', 'portproxy', 'firewall', 'ip-helper')) { $phase = 'unknown' }
        return @{ Reply = 'blocked'; Event = "network-setup-failed-$phase" }
    }
}

function New-WorkerProcess($Config) {
    $process = New-Object Diagnostics.Process
    $info = $process.StartInfo
    $info.FileName = $wsl
    # Windows 10 wsl.exe treats quotes around the distribution name as part of its name.
    $info.Arguments = '--distribution {0} --cd "{1}" --exec ./.venv/bin/python -m windows_autostart.supervisor' -f $Config.Distro, $Config.Project
    $info.WorkingDirectory = $env:SystemRoot
    $info.UseShellExecute = $false
    $info.CreateNoWindow = $true
    $info.RedirectStandardInput = $true
    $info.RedirectStandardOutput = $true
    $info.RedirectStandardError = $true
    return $process
}

function Invoke-Worker($Config) {
    $process = New-WorkerProcess $Config
    $started = $false
    $exitCode = $null
    try {
        $started = $process.Start()
        if (-not $started) { throw 'WSL launcher failed to start.' }
        $process.StandardInput.AutoFlush = $true
        # Drain stderr without writing its contents to a log.
        $stderr = $process.StandardError.BaseStream.CopyToAsync([IO.Stream]::Null)
        $line = $process.StandardOutput.ReadLineAsync()
        $routeTimer = [Diagnostics.Stopwatch]::StartNew()
        $networkState = ''
        while (-not (Test-Path -LiteralPath $stopFile)) {
            if ($routeTimer.Elapsed.TotalSeconds -ge 45) {
                Write-Event 'wsl-route-heartbeat-expired'
                throw 'WSL route heartbeat expired.'
            }
            if (-not $line.Wait(500)) { continue }
            $message = $line.Result
            if ($null -eq $message) { break }
            $line = $process.StandardOutput.ReadLineAsync()

            if ($message -clike 'route *' -and -not $process.HasExited) {
                $heartbeat = Get-NetworkHeartbeatReply $message
                if (-not $heartbeat) { continue }
                # Both ready and blocked renew the WSL worker lease.
                $process.StandardInput.WriteLine($heartbeat.Reply)
                $routeTimer.Restart()
                if ($heartbeat.Event -ne $networkState) {
                    Write-Event $heartbeat.Event
                    $networkState = $heartbeat.Event
                }
            } elseif ($message -cmatch '^state (waiting-network|waiting-telegram|telegram-unavailable|bot-running|bot-exited|wsl-control-closed|wsl-control-invalid|wsl-lease-expired|wsl-worker-error)$') {
                Write-Event $Matches[1]
            } elseif ($message -cmatch '^diagnostic (max-authorized|max-connection-failed|max-reconnecting|telegram-polling-error|telegram-rate-limited|telegram-send-failed|telegram-send-timeout)$') {
                Write-Event $Matches[1]
            }
        }
    } catch {
        # An authorization exit can close the pipe while a network reply is in flight.
        if (-not $started -or -not $process.WaitForExit(1000) -or $process.ExitCode -ne $authRequiredExitCode) {
            throw
        }
    } finally {
        if ($started -and -not $process.HasExited) {
            try { $process.StandardInput.WriteLine('stop') } catch {}
            try { $process.StandardInput.Close() } catch {}
            if (-not $process.WaitForExit(15000)) { $process.Kill() }
        }
        if ($started -and $process.HasExited) { $exitCode = $process.ExitCode }
        $process.Dispose()
    }
    return $exitCode
}

function Stop-Task {
    $task = Get-Task
    if ($task -and $task.State -in @('Running', 'Queued')) {
        [IO.File]::WriteAllText($stopFile, '')
        $wait = [Diagnostics.Stopwatch]::StartNew()
        while ((Get-Task).State -in @('Running', 'Queued')) {
            if ($wait.Elapsed.TotalSeconds -ge 25) {
                Stop-ScheduledTask -InputObject $task
                if ((Get-Task).State -in @('Running', 'Queued')) {
                    throw 'The scheduled task is still running. Retry stop before removing it.'
                }
                break
            }
            # A concurrent logon startup may have consumed the previous stop marker.
            if (-not (Test-Path -LiteralPath $stopFile)) { [IO.File]::WriteAllText($stopFile, '') }
            Start-Sleep -Milliseconds 500
        }
    }
}

if ($Command -ne 'install' -and -not (Test-Path -LiteralPath $root)) {
    if ($Command -eq 'run' -or $Command -eq 'start') { throw 'max2tg is not installed.' }
    Write-Output 'max2tg is not installed.'
    return
}
Initialize-Directory
$config = $null
if (Test-Path -LiteralPath $configFile) {
    $config = Get-Content -LiteralPath $configFile -Raw | ConvertFrom-Json
    if ($config.OwnerSid -ne $identity.User.Value) { throw 'Use the Windows account that installed max2tg.' }
} elseif ((Get-Task) -or (Get-FirewallRule) -or (Test-Path -LiteralPath $ownedFile)) {
    throw 'Existing max2tg resources have no matching installation record.'
}

switch ($Command) {
    'install' {
        if (-not $Project -or $Project -notmatch '^/[^"\\\x00-\x1f]+$' -or $Distro -notmatch '^[a-zA-Z0-9_.-]+$') {
            throw 'Provide an absolute Linux project path and a WSL distribution name without spaces.'
        }
        $info = Get-Item -LiteralPath $PSCommandPath
        if ($info.FullName -eq (Join-Path $root 'manage.ps1')) { throw 'Run install from the repository copy.' }
        & $wsl --distribution $Distro --cd $Project --exec /usr/bin/test -x './.venv/bin/python'
        if ($LASTEXITCODE -ne 0) { throw 'Cannot find the project virtual environment in the selected WSL distribution.' }

        $task = Get-Task
        $sourceVbs = Join-Path $PSScriptRoot 'hidden.vbs'
        $installedPs = Join-Path $root 'manage.ps1'
        $installedVbs = Join-Path $root 'hidden.vbs'
        if ($task -and $config.Distro -ceq $Distro -and $config.Project -ceq $Project -and
            (Test-Path -LiteralPath $installedPs) -and (Test-Path -LiteralPath $installedVbs) -and
            (Get-FileHash -LiteralPath $PSCommandPath).Hash -eq (Get-FileHash -LiteralPath $installedPs).Hash -and
            (Get-FileHash -LiteralPath $sourceVbs).Hash -eq (Get-FileHash -LiteralPath $installedVbs).Hash) {
            Write-Output 'max2tg is already installed.'
            return
        }
        $wasRunning = $task -and $task.State -in @('Running', 'Queued')
        Stop-Task
        Copy-Item -LiteralPath $PSCommandPath -Destination $installedPs -Force
        Copy-Item -LiteralPath $sourceVbs -Destination $installedVbs -Force
        @{ Distro = $Distro; Project = $Project; OwnerSid = $identity.User.Value } |
            ConvertTo-Json | Set-Content -LiteralPath $configFile -Encoding UTF8
        $trigger = New-ScheduledTaskTrigger -AtLogOn -User $identity.Name
        $taskUser = New-ScheduledTaskPrincipal -UserId $identity.Name -LogonType Interactive -RunLevel Highest
        $action = New-ScheduledTaskAction -Execute (Join-Path $env:SystemRoot 'System32\wscript.exe') -Argument ('//B //Nologo "{0}" "{1}"' -f (Join-Path $root 'hidden.vbs'), (Join-Path $root 'manage.ps1'))
        $settings = New-ScheduledTaskSettingsSet -Hidden -MultipleInstances IgnoreNew -ExecutionTimeLimit ([TimeSpan]::Zero) -RestartCount 999 -RestartInterval (New-TimeSpan -Minutes 1) -AllowStartIfOnBatteries -DontStopIfGoingOnBatteries -StartWhenAvailable
        Register-ScheduledTask -TaskPath '\' -TaskName $taskName -Trigger $trigger -Principal $taskUser -Action $action -Settings $settings -Force | Out-Null
        if ($wasRunning) { Start-ScheduledTask -TaskPath '\' -TaskName $taskName }
        Write-Output 'max2tg installed. Use start to run it now.'
    }
    'start' {
        $task = Get-Task
        if (-not $task) { throw 'max2tg is not installed.' }
        if ($task.State -notin @('Running', 'Queued')) { Start-ScheduledTask -InputObject $task }
    }
    'stop' { Stop-Task }
    'status' {
        $task = Get-Task
        if ($task) {
            $task | Select-Object TaskName, State
            Get-ScheduledTaskInfo -InputObject $task | Select-Object LastRunTime, LastTaskResult
        } else {
            Write-Output 'max2tg is not installed.'
        }
        if (Test-Path -LiteralPath $logFile) { Get-Content -LiteralPath $logFile -Tail 12 }
    }
    'remove' {
        Stop-Task
        $task = Get-Task
        if ($task) { Unregister-ScheduledTask -InputObject $task -Confirm:$false }
        $firewall = Get-FirewallRule
        if ($firewall) { $firewall | Remove-NetFirewallRule }
        Remove-OwnedPortProxy
        foreach ($file in @('manage.ps1', 'hidden.vbs', 'stop.request', 'autostart.log', 'autostart.log.1', 'config.json')) {
            $path = Join-Path $root $file
            if (Test-Path -LiteralPath $path) { Remove-Item -LiteralPath $path -Force }
        }
        if (-not (Get-ChildItem -LiteralPath $root -Force)) { Remove-Item -LiteralPath $root }
        Write-Output 'max2tg removed.'
    }
    'run' {
        if (-not $config) { throw 'max2tg is not installed.' }
        # Ignore direct duplicate launches in addition to Task Scheduler's IgnoreNew policy.
        $mutex = New-Object Threading.Mutex($false, "Global\$taskName")
        $locked = $false
        try {
            try { $locked = $mutex.WaitOne(0) } catch [Threading.AbandonedMutexException] { $locked = $true }
            if (-not $locked) { return }
            if (Test-Path -LiteralPath $stopFile) { Remove-Item -LiteralPath $stopFile }
            Write-Event 'supervisor-started'
            $delay = 2
            while (-not (Test-Path -LiteralPath $stopFile)) {
                $watch = [Diagnostics.Stopwatch]::StartNew()
                $exitCode = $null
                try { $exitCode = Invoke-Worker $config } catch { Write-Event 'wsl-control-error' }
                if (Test-Path -LiteralPath $stopFile) { break }
                if ($exitCode -eq $authRequiredExitCode) {
                    Write-Event 'max-auth-required'
                    break
                }
                Write-Event 'wsl-worker-retry'
                if ($watch.Elapsed.TotalSeconds -ge 60) { $delay = 2 }
                for ($second = 0; $second -lt $delay -and -not (Test-Path -LiteralPath $stopFile); $second++) {
                    Start-Sleep -Seconds 1
                }
                $delay = [Math]::Min(60, $delay * 2)
            }
            Write-Event 'supervisor-stopped'
        } finally {
            if ($locked) { $mutex.ReleaseMutex() }
            $mutex.Dispose()
        }
    }
}
