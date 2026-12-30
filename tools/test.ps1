<#
.SYNOPSIS
Runs the test suites on Windows, and fails unless every run accounted for every test.

.DESCRIPTION
vstest prints "Passed!" even when the test host died and took a whole class with it ("Test Run Aborted"). This script
counts the tests first (--list-tests), then requires each run to report that total, no failure and no abort; it exits
with 1 otherwise. With -Filter, the total is not checked (a filtered run reports fewer tests).

Rings' suite runs on the I/O ring, and fails on anything else. Kestrel's checks that Kestrel keeps its own sockets here.
One run after the other: tests that need the machine for themselves would share its processors with another suite.

.EXAMPLE
tools\test.ps1                                   # net10.0 and net11.0
tools\test.ps1 -Frameworks net10.0 -Filter "FullyQualifiedName~EdgeTests"
tools\test.ps1 -RuntimeAsync                     # net11.0 compiled with runtime async (bin\rtasync)
#>
param(
    [string[]] $Projects = @('Evariops.IO.Rings.Tests', 'Evariops.IO.Rings.Kestrel.Tests'),
    [string[]] $Frameworks = @('net10.0', 'net11.0'),
    [string] $Filter = '',
    [switch] $NoBuild,
    [switch] $RuntimeAsync
)

$ErrorActionPreference = 'Stop'
$env:EVARIOPS_IO_RINGS_TEST_ENGINE = 'IoRing'
$env:DOTNET_CLI_UI_LANGUAGE = 'en'
$properties = @()
if ($RuntimeAsync) {
    # The runtime, not the compiler, implements async methods (.NET 11): the tests that need the compiler's boxes skip
    $properties = @('-p:RuntimeAsync=true')
    $Frameworks = @('net11.0')
}

# What is wrong with a run, if anything
function Get-Problems([string[]] $output, [int] $expected) {
    $summary = $output | Select-String -Pattern '(Passed|Failed)!\s+-\s+Failed:\s+(\d+),\s+Passed:\s+(\d+),\s+Skipped:\s+(\d+),\s+Total:\s+(\d+)' | Select-Object -Last 1
    if (-not $summary) { 'no summary line' }
    else {
        $counts = $summary.Matches[0].Groups
        if ([int]$counts[2].Value -ne 0) { "$($counts[2].Value) failed" }
        if ($expected -ge 0 -and [int]$counts[5].Value -ne $expected) { "total $($counts[5].Value), expected $expected" }
    }
    if ($output | Select-String -Pattern 'Test Run Aborted|The active test run was aborted|Test host process crashed') { 'test run aborted' }
}

$failed = $false
foreach ($name in $Projects) {
    $project = Join-Path $PSScriptRoot '..' 'tests' $name
    foreach ($target in $Frameworks) {
        $framework = if ($name -eq 'Evariops.IO.Rings.Tests') { "$target-windows" } else { $target }
        $run = "$name $framework"
        $arguments = @($project, '-c', 'Release', '-f', $framework) + $properties
        if (-not $NoBuild) {
            dotnet build @arguments -nologo -v q | Out-Host
            if ($LASTEXITCODE -ne 0) { Write-Host "${run}: FAILED (build)"; $failed = $true; continue }
        }

        $expected = -1
        if (-not $Filter) {
            $listing = @(dotnet test @arguments --no-build --list-tests 2>&1 | ForEach-Object { $_.ToString() })
            $start = [array]::IndexOf(@($listing | ForEach-Object { $_.Trim() }), 'The following Tests are available:')
            if ($start -lt 0) { Write-Host "${run}: FAILED (no test listing)"; $failed = $true; continue }
            $expected = @($listing | Select-Object -Skip ($start + 1) | Where-Object { $_ -match '^\s{4}\S' }).Count
        }

        # No dump of a test host that hangs: it has the variables of the environment in it, and the files of CI are public
        $arguments += @('--no-build', '--blame-hang-timeout', '2m', '--blame-hang-dump-type', 'none')
        if ($Filter) { $arguments += @('--filter', $Filter) }
        $output = @(dotnet test @arguments 2>&1 | ForEach-Object { $_.ToString() })
        $problems = @(Get-Problems $output $expected)
        if ($problems.Count -eq 0) {
            Write-Host "${run}: OK ($(($output | Select-String -Pattern '^Passed!' | Select-Object -Last 1).Line))"
        } else {
            $failed = $true
            Write-Host "${run}: FAILED ($($problems -join ', '))"
            $output | Select-String -Pattern '^\s+Failed |Test Run Aborted|crashed' -Context 0, 25 | Select-Object -First 10 | ForEach-Object { Write-Host $_ }
        }
    }
}

if ($failed) { exit 1 }
