$ErrorActionPreference = 'Stop'
$tokens = $null
$errorsFound = $null
$ast = [Management.Automation.Language.Parser]::ParseFile(
    (Join-Path $PSScriptRoot 'manage.ps1'), [ref]$tokens, [ref]$errorsFound
)
if ($errorsFound) { throw ($errorsFound | Out-String) }
$functions = $ast.EndBlock.Statements | Where-Object {
    $_.Name -in @('Test-IPv4', 'Get-OwnedPortProxy', 'Remove-OwnedPortProxy', 'Sync-Network', 'Get-NetworkHeartbeatReply')
}
foreach ($functionAst in $functions) { . ([scriptblock]::Create($functionAst.Extent.Text)) }

# The real reconciliation and ownership logic run against in-memory Windows mocks.
$target = '127.0.0.1/10808'
$ruleName = 'test'
$script:proxyEntries = @{}
$script:missingListener = $null
$script:firewall = $null
$script:firewallWrites = 0
$script:failFirewallOnce = $false
$script:adapterReads = 0
$script:portWrites = 0
$ownedFile = Join-Path ([IO.Path]::GetTempPath()) ('max2tg-test-' + [guid]::NewGuid())

function Get-NetIPAddress($AddressFamily, $IPAddress) {
    $script:adapterReads++
    [pscustomobject]@{ InterfaceAlias = 'vEthernet (WSL)'; PrefixLength = 24 }
}
function Get-PortListeners {
    foreach ($address in $script:proxyEntries.Keys) {
        if ($address -ne $script:missingListener) {
            [Net.IPEndPoint]::new([Net.IPAddress]::Parse($address), 20808)
        }
    }
}
function Get-PortTarget($Address) { $script:proxyEntries[$Address] }
function Invoke-PortProxy($Action, $Address) {
    $script:portWrites++
    if ($Action -eq 'delete') { $script:proxyEntries.Remove($Address) }
    else { $script:proxyEntries[$Address] = $target }
}
function Get-Service { [pscustomobject]@{ Status = 'Running' } }
function Start-Service { throw 'Unexpected service start.' }
function Get-FirewallRule { $script:firewall }
function Get-NetFirewallAddressFilter {
    param([Parameter(ValueFromPipeline = $true)]$Rule)
    process { $Rule.Addresses }
}
function Get-NetFirewallPortFilter {
    param([Parameter(ValueFromPipeline = $true)]$Rule)
    process { $Rule.Ports }
}
function Get-NetFirewallInterfaceFilter {
    param([Parameter(ValueFromPipeline = $true)]$Rule)
    process { $Rule.Interfaces }
}
function Remove-NetFirewallRule {
    param([Parameter(ValueFromPipeline = $true)]$Rule)
    process { $script:firewall = $null }
}
function New-NetFirewallRule($Name, $LocalAddress, $RemoteAddress, $InterfaceAlias, $LocalPort, $Protocol) {
    $script:firewallWrites++
    if ($script:failFirewallOnce) {
        $script:failFirewallOnce = $false
        throw 'simulated-sensitive-error-detail'
    }
    $script:firewall = [pscustomobject]@{
        Enabled = 'True'; Direction = 'Inbound'; Action = 'Allow'; Profile = 'Any'
        EdgeTraversalPolicy = 'Block'
        Addresses = [pscustomobject]@{ LocalAddress = "$LocalAddress/32"; RemoteAddress = "$RemoteAddress/32" }
        Ports = [pscustomobject]@{ Protocol = $Protocol; LocalPort = $LocalPort; RemotePort = 'Any' }
        Interfaces = [pscustomobject]@{ InterfaceAlias = $InterfaceAlias }
    }
}
function Assert-True($Condition, $Message) {
    if (-not $Condition) { throw $Message }
}

try {
    $borrowed = '192.0.2.1'
    $gateway = '198.51.100.1'
    $script:proxyEntries[$borrowed] = $target
    Sync-Network $borrowed '192.0.2.2'
    Assert-True (-not (Get-OwnedPortProxy)) 'An existing matching PortProxy was claimed.'

    Sync-Network $gateway '198.51.100.2'
    Assert-True ((Get-OwnedPortProxy) -eq $gateway) 'New PortProxy was not claimed.'
    Assert-True ($script:proxyEntries[$borrowed] -eq $target) 'Existing PortProxy was modified or removed.'
    Sync-Network $gateway '198.51.100.2'
    Assert-True ($script:firewallWrites -eq 2) 'An unchanged firewall rule was rewritten.'
    Assert-True ($script:portWrites -eq 1) 'An unchanged active PortProxy was rewritten.'
    $script:missingListener = $gateway
    Sync-Network $gateway '198.51.100.2'
    Assert-True ($script:portWrites -eq 2) 'An inactive PortProxy was not reapplied.'
    $script:missingListener = $null

    Sync-Network $gateway '198.51.100.3'
    Assert-True ($script:firewall.Addresses.RemoteAddress -eq '198.51.100.3/32') 'Firewall was not scoped to the new guest.'
    $script:firewall = $null
    $script:proxyEntries.Remove($gateway)
    Sync-Network $gateway '198.51.100.3'
    Assert-True ($script:firewall -and $script:proxyEntries[$gateway] -eq $target) 'Missing Windows rules were not repaired.'

    Sync-Network '203.0.113.1' '203.0.113.2'
    Assert-True (-not $script:proxyEntries.ContainsKey($gateway)) 'Previous owned PortProxy was retained.'
    Remove-OwnedPortProxy
    Remove-OwnedPortProxy
    Assert-True ($script:proxyEntries.Count -eq 1 -and $script:proxyEntries[$borrowed] -eq $target) 'Cleanup removed the wrong PortProxy.'

    $script:proxyEntries['0.0.0.0'] = $target
    $before = $script:portWrites
    $blocked = $false
    try { Sync-Network $gateway '198.51.100.2' } catch { $blocked = $_.Exception.Message -like '*wildcard*' }
    Assert-True ($blocked -and $script:portWrites -eq $before) 'Wildcard conflict did not prevent new writes.'
    $script:proxyEntries.Remove('0.0.0.0')
    $script:firewall = $null
    $script:failFirewallOnce = $true
    $heartbeat = "route $gateway 198.51.100.2"
    $before = $script:adapterReads
    $failed = Get-NetworkHeartbeatReply $heartbeat
    Assert-True ($failed.Reply -eq 'blocked' -and $failed.Event -eq 'network-setup-failed-firewall') 'Network failure did not return a safe retry event.'
    for ($i = 0; $i -lt 33; $i++) {
        $recovered = Get-NetworkHeartbeatReply $heartbeat
        Assert-True ($recovered.Reply -eq "ready $gateway 198.51.100.2" -and $recovered.Event -eq 'network-ready') 'An unchanged heartbeat failed to reconcile the configuration.'
    }
    Assert-True ($script:adapterReads -eq ($before + 34)) 'Repeated unchanged heartbeats skipped configuration checks.'
    Assert-True ($script:firewall -and $script:proxyEntries[$gateway] -eq $target) 'The same route did not restore Firewall and PortProxy.'
    Write-Output 'PowerShell network reconciliation tests passed.'
} finally {
    if (Test-Path -LiteralPath $ownedFile) { Remove-Item -LiteralPath $ownedFile }
}
