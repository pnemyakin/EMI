param(
    [Parameter(Mandatory)][string]$Server,
    [Parameter(Mandatory)][string]$Client,
    [Parameter(Mandatory)][string]$Transport,
    [int]$Port,
    [int]$Calls,
    [int]$Methods = 3,
    [switch]$Mismatch
)
$ErrorActionPreference = 'Stop'
$log = Join-Path ([System.IO.Path]::GetTempPath()) "emi-probe-$PID-$Port.log"
$arguments = @($Transport, $Port)
if ($Mismatch) { $arguments += 'mismatch' }
$process = Start-Process -FilePath $Server -ArgumentList $arguments -WindowStyle Hidden -PassThru -RedirectStandardOutput $log -RedirectStandardError "$log.err"
try {
    $timer = [Diagnostics.Stopwatch]::StartNew()
    while (!(Select-String -Path $log -Quiet -Pattern "^READY [0-9A-F]{64} $Methods$")) {
        if ($process.HasExited -or $timer.Elapsed.TotalSeconds -gt 15) {
            Get-Content $log
            throw "Server failed to start with $Methods methods. $(Get-Content "$log.err" -Raw)"
        }
        Start-Sleep -Milliseconds 25
    }
    $work = if ($Mismatch) { 'mismatch' } else { $Calls }
    & $Client $Transport $Port $work
    if ($LASTEXITCODE -ne 0) { throw "Probe client failed" }
    if (!$process.WaitForExit(10000) -or $process.ExitCode -ne 0) { throw "Probe server failed" }
    Get-Content $log
    $expected = if ($Mismatch) { '^REJECT ContractMismatch$' } else { '^CLOSED Normal$' }
    if (!(Select-String -Path $log -Quiet -Pattern $expected)) { throw "Unexpected server result" }
}
finally {
    if (!$process.HasExited) { $process.Kill(); $process.WaitForExit() }
    Get-Content "$log.err"
    $process.Dispose()
}
