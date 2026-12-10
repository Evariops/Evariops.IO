<#
.SYNOPSIS
Runs the test suite on each target framework and fails unless every run accounted for every test.

.DESCRIPTION
vstest prints "Passed!" even when the test host died and took a whole class with it ("Test Run Aborted"). This script
counts the tests first (--list-tests), then requires each run to report that total, no failure and no abort; it exits
with 1 otherwise. With -Filter, the total is not checked (a filtered run reports fewer tests).

.EXAMPLE
tools\test.ps1                                   # net8.0, net10.0 and net11.0 (Windows)
tools\test.ps1 -Frameworks net10.0-windows -Filter "FullyQualifiedName~EdgeTests"
tools\test.ps1 -RuntimeAsync                     # net11.0 compiled with runtime async (bin\rtasync)
#>
param(
    [string[]] $Frameworks = @('net8.0-windows', 'net10.0-windows', 'net11.0-windows'),
    [string] $Filter = '',
    [switch] $NoBuild,
    [switch] $RuntimeAsync
)

$ErrorActionPreference = 'Stop'
$project = Join-Path $PSScriptRoot '..\tests\Evariops.IO.Rings.Tests'
$properties = @()
if ($RuntimeAsync) {
    # The runtime, not the compiler, implements async methods (.NET 11): the tests that need the compiler's boxes skip
    $properties = @('-p:RuntimeAsync=true')
    if (-not $PSBoundParameters.ContainsKey('Frameworks')) { $Frameworks = @('net11.0-windows') }
}
if (-not $NoBuild) {
    dotnet build $project -c Release -nologo -v q @properties | Out-Host
    if ($LASTEXITCODE -ne 0) { throw 'build failed' }
}

$failed = $false
foreach ($framework in $Frameworks) {
    $expected = -1
    if (-not $Filter) {
        $listing = dotnet test $project -c Release --no-build -f $framework --list-tests @properties 2>&1 | ForEach-Object { $_.ToString() }
        $start = [array]::IndexOf(($listing | ForEach-Object { $_.Trim() }), 'The following Tests are available:')
        if ($start -lt 0) { Write-Host "${framework}: no test listing"; $failed = $true; continue }
        $expected = ($listing | Select-Object -Skip ($start + 1) | Where-Object { $_ -match '^\s{4}\S' }).Count
    }

    $arguments = @('test', $project, '-c', 'Release', '--no-build', '-f', $framework) + $properties
    if ($Filter) { $arguments += @('--filter', $Filter) }
    $output = & dotnet @arguments 2>&1 | ForEach-Object { $_.ToString() }
    $summary = $output | Select-String -Pattern '(Passed|Failed)!\s+-\s+Failed:\s+(\d+),\s+Passed:\s+(\d+),\s+Skipped:\s+(\d+),\s+Total:\s+(\d+)' | Select-Object -Last 1
    $aborted = $output | Select-String -Pattern 'Test Run Aborted|The active test run was aborted|Test host process crashed' -SimpleMatch:$false

    $problems = @()
    if (-not $summary) { $problems += 'no summary line' }
    else {
        $m = $summary.Matches[0].Groups
        if ([int]$m[2].Value -ne 0) { $problems += "$($m[2].Value) failed" }
        if ($expected -ge 0 -and [int]$m[5].Value -ne $expected) { $problems += "total $($m[5].Value), expected $expected" }
    }
    if ($aborted) { $problems += 'test run aborted' }

    if ($problems.Count -eq 0) {
        Write-Host "${framework}: OK ($($summary.Line.Trim()))"
    } else {
        $failed = $true
        Write-Host "${framework}: FAILED ($($problems -join ', '))"
        $output | Select-String -Pattern '^\s+Failed |Error Message|Test Run Aborted|crashed' -Context 0, 3 | Select-Object -First 30 | ForEach-Object { Write-Host $_ }
    }
}

if ($failed) { exit 1 }
