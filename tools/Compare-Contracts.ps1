# Each UTF-8 file may contain FormatContracts() output or a log with one mismatch.
param(
    [Parameter(Mandatory)][string]$Server,
    [Parameter(Mandatory)][string]$Client
)
$ErrorActionPreference = 'Stop'

function Read-ContractList([string]$Path) {
    $lines = @(Get-Content -LiteralPath $Path -Encoding utf8)
    $start = 0
    $count = $lines.Count
    for ($i = 0; $i -lt $lines.Count; $i++) {
        if ($lines[$i] -cmatch 'stage=handshake code=ContractMismatch localHash=[0-9A-F]{64} contracts=(\d+)$') {
            if ($start) { throw "Multiple mismatches in $Path. Select one block per file." }
            $start = $i + 1
            $count = [int]$Matches[1]
        }
    }
    if ($count -gt $lines.Count - $start) { throw "Truncated contract list in $Path" }

    $table = [Collections.Generic.SortedDictionary[string,string]]::new([StringComparer]::Ordinal)
    for ($i = $start; $i -lt $start + $count; $i++) {
        if ($lines[$i] -cnotmatch '^([^\t]+)\t([0-9A-F]{64})$') {
            throw "Invalid contract row in $Path at line $($i + 1)"
        }
        $table.Add($Matches[1], $Matches[2])
    }
    return ,$table
}

$expected = Read-ContractList $Server
$actual = Read-ContractList $Client
foreach ($entry in $expected.GetEnumerator()) {
    if (!$actual.ContainsKey($entry.Key)) {
        [pscustomobject]@{ Difference = 'ServerOnly'; Contract = $entry.Key }
    } elseif ($entry.Value -cne $actual[$entry.Key]) {
        [pscustomobject]@{ Difference = 'Changed'; Contract = $entry.Key }
    }
}
foreach ($entry in $actual.GetEnumerator()) {
    if (!$expected.ContainsKey($entry.Key)) {
        [pscustomobject]@{ Difference = 'ClientOnly'; Contract = $entry.Key }
    }
}
