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

$regular = Get-VariantPath Client normal
$normal = Get-VariantPath Server normal
$clientLobby = Get-VariantPath Client lobby
$serverLobby = Get-VariantPath Server lobby
$profile = Get-VariantPath Server profile
$changed = [ordered]@{}
foreach ($variant in @('width', 'rename', 'contract', 'codec')) {
    $changed[$variant] = Get-VariantPath Client $variant
}
foreach ($transport in @('tcp','udp')) {
    $pair = Join-Path $PSScriptRoot 'Invoke-PeerPair.ps1'
    & $pair $normal $regular $transport ($Port++) 500
    & $pair $profile $regular $transport ($Port++) 500
    & $pair $serverLobby $clientLobby $transport ($Port++) 500 -Methods 4
    & $pair $serverLobby $regular $transport ($Port++) 0 -Methods 4 -Mismatch
    & $pair $normal $clientLobby $transport ($Port++) 0 -Mismatch
    foreach ($change in $changed.GetEnumerator()) {
        Write-Host "Checking $transport lobby schema $($change.Key)"
        & $pair $serverLobby $change.Value $transport ($Port++) 0 -Methods 4 -Mismatch
    }
}
