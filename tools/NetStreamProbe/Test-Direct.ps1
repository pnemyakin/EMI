param(
    [string]$Probe = (Join-Path $PSScriptRoot 'bin/Release/net10.0/NetStreamProbe.exe'),
    [int]$Port = 47600,
    [ValidateRange(1,256)][int]$MiB = 64,
    [ValidateRange(1,4096)][int]$ChunkKiB = 1024,
    [ValidateRange(1,4)][int]$Window = 2,
    [int]$Repeats = 1
)
$ErrorActionPreference = 'Stop'
$Probe = (Resolve-Path -LiteralPath $Probe).ProviderPath
for ($index=0; $index -lt $Repeats; ++$index) {
    foreach ($protocol in @('tcp','udp')) {
        $endpoint = "127.0.0.1#$Port"
        $log = Join-Path ([System.IO.Path]::GetTempPath()) "emi-direct-$PID-$Port.log"
        $Port++
        $server = Start-Process -FilePath $Probe -ArgumentList @('host', $protocol, $endpoint, $MiB) -WindowStyle Hidden -PassThru -RedirectStandardOutput $log -RedirectStandardError "$log.err"
        try {
            $timer = [Diagnostics.Stopwatch]::StartNew()
            while (!(Select-String -Path $log -Quiet -Pattern '^READY$')) {
                if ($server.HasExited -or $timer.Elapsed.TotalSeconds -gt 15) {
                    throw "NetStreamProbe host failed to start. $(Get-Content "$log.err" -Raw)"
                }
                Start-Sleep -Milliseconds 25
            }
            & $Probe get $protocol $endpoint $MiB $ChunkKiB $Window
            if ($LASTEXITCODE -ne 0) { throw 'NetStreamProbe get failed' }
            if (!$server.WaitForExit(10000) -or $server.ExitCode -ne 0) { throw 'NetStreamProbe host failed' }
            Get-Content $log | Where-Object { $_ -match '^role=' }
        }
        finally {
            if (!$server.HasExited) { $server.Kill(); $server.WaitForExit() }
            Get-Content "$log.err"
            $server.Dispose()
        }
    }
}
