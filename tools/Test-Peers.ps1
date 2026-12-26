param([int]$Port = 48127, [int]$Calls = 1000, [switch]$JitOnly)
$ErrorActionPreference = 'Stop'
function Get-ProbePath([string]$Side, [bool]$Native) {
    $base = Join-Path $PSScriptRoot "Probe.$Side/bin/Release/net10.0"
    if ($Native) { $base = Join-Path $base 'win-x64/publish' }
    return (Resolve-Path -LiteralPath (Join-Path $base "Probe.$Side.exe")).ProviderPath
}
$modes = if ($JitOnly) { @($false) } else { @($false, $true) }
foreach ($transport in @('tcp','udp')) {
    foreach ($serverNative in $modes) {
        foreach ($clientNative in $modes) {
            "serverAot=$serverNative clientAot=$clientNative"
            $server = Get-ProbePath 'Server' $serverNative
            $client = Get-ProbePath 'Client' $clientNative
            & (Join-Path $PSScriptRoot 'Invoke-PeerPair.ps1') $server $client $transport ($Port++) $Calls
        }
    }
}
