param(
    [int]$Port = 48240,
    [string]$Output = (Join-Path $PSScriptRoot 'Probe.Server/bin/modules'),
    [switch]$SkipBuild
)
$ErrorActionPreference = 'Stop'
$Output = $ExecutionContext.SessionState.Path.GetUnresolvedProviderPathFromPSPath($Output)
function Get-VariantPath([string]$Side, [string]$Variant) {
    $target = Join-Path $Output "$Variant/$Side"
    $lobby = $Variant -notin @('normal', 'profile')
    if (!$SkipBuild) {
        $project = Join-Path $PSScriptRoot "Probe.$Side/Probe.$Side.csproj"
        $profile = $Variant -eq 'profile'
        $build = Join-Path $Output "artifacts/$Variant"
        dotnet publish $project -c Release "-p:Lobby=$lobby" "-p:ProbeSchema=$Variant" "-p:EmiProfile=$profile" --artifacts-path $build -o $target --disable-build-servers -m:1 | Out-Host
        if ($LASTEXITCODE) { throw "Failed to publish $Side $Variant" }
    }
    $dll = Join-Path $target 'Probe.Lobby.dll'
    if ((Test-Path -LiteralPath $dll) -ne $lobby) { throw "Unexpected module set in $target" }
    $deps = Get-Content -LiteralPath (Join-Path $target "Probe.$Side.deps.json") -Raw
    if (($deps.Contains('Probe.Lobby/')) -ne $lobby) { throw "Unexpected dependency in $target" }
    foreach ($unused in @('EMI.Replication','EMI.Batching','EMI.Steam','EMI.SyncInterface','EMI.DebugServer','EMI.Debugger')) {
        if ($deps.Contains("$unused/")) { throw "Unexpected dependency $unused in $target" }
    }
    return (Resolve-Path -LiteralPath (Join-Path $target "Probe.$Side.exe")).ProviderPath
}

# Invoke-PeerPair prints the client's log first, then the server's READY line and log.
# Check the actual diagnostics with the same offline tool operators use.
function Test-Refusal([string]$Server, [string]$Client, [int]$TestPort, [int]$Methods, [string]$Variant) {
    $lines = @(& $pair $Server $Client $transport $TestPort 0 -Methods $Methods -Mismatch)
    $lines | Write-Output
    $logs = ($lines -join "`n") -split '(?m)(?=^READY [0-9A-F]{64} )'
    if ($logs.Count -ne 2) { throw "Expected two local logs for $Variant" }
    $clientPath = Join-Path $Output "$transport-$Variant-client.log"
    $serverPath = Join-Path $Output "$transport-$Variant-server.log"
    Set-Content -LiteralPath $clientPath -Encoding utf8 -Value $logs[0]
    Set-Content -LiteralPath $serverPath -Encoding utf8 -Value $logs[1]
    $diff = & (Join-Path $PSScriptRoot 'Compare-Contracts.ps1') -Server $serverPath -Client $clientPath
    $actual = ($diff | ForEach-Object { "$($_.Difference) $($_.Contract)" }) -join ', '
    $expected = switch ($Variant) {
        'missing'  { 'ServerOnly Probe.Lobby.ILobby' }
        'extra'    { 'ClientOnly Probe.Lobby.ILobby' }
        'contract' { 'ServerOnly Probe.Lobby.ILobby, ClientOnly Probe.Lobby.Renamed' }
        'roles'    { 'Changed Probe.Contracts.IMovement' }
        default    { 'Changed Probe.Lobby.ILobby' }
    }
    if ($actual -cne $expected) { throw "Unexpected $Variant differences [$actual], expected [$expected]" }
}

$regular = Get-VariantPath Client normal
$normal = Get-VariantPath Server normal
$clientLobby = Get-VariantPath Client lobby
$serverLobby = Get-VariantPath Server lobby
$profile = Get-VariantPath Server profile
$changed = [ordered]@{}
foreach ($variant in @('width', 'rename', 'contract', 'codec', 'adapter', 'body', 'enum', 'roles')) {
    $changed[$variant] = Get-VariantPath Client $variant
}
foreach ($transport in @('tcp','udp')) {
    $pair = Join-Path $PSScriptRoot 'Invoke-PeerPair.ps1'
    & $pair $normal $regular $transport ($Port++) 500
    & $pair $profile $regular $transport ($Port++) 500
    & $pair $serverLobby $clientLobby $transport ($Port++) 500 -Methods 4
    Test-Refusal $serverLobby $regular ($Port++) 4 'missing'
    Test-Refusal $normal $clientLobby ($Port++) 3 'extra'
    foreach ($change in $changed.GetEnumerator()) {
        Write-Host "Checking $transport contract schema $($change.Key)"
        Test-Refusal $serverLobby $change.Value ($Port++) 4 $change.Key
    }
}
