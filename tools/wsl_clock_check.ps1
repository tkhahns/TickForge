# Run on the Windows side. Checks that the WSL guest's clocks tick at the same
# rate as the Windows host's QueryPerformanceCounter.
#
#   powershell -File tools\wsl_clock_check.ps1 [-Seconds 30] [-Distro Ubuntu-24.04]
#
# tools/check_clock.py can tell that something is adjusting the guest's
# disciplined clocks, but only an outside reference can tell whether the raw
# clock that TickForge measures with is itself right. This is that reference.
#
#   monotonic_raw x1.0000   the time base of every TickForge measurement is correct
#   monotonic     x0.9xxx   a time-sync agent is slewing the guest (see check_clock.py)
param([int]$Seconds = 30, [int]$Step = 5, [string]$Distro = "Ubuntu-24.04")
$psi = New-Object System.Diagnostics.ProcessStartInfo
$psi.FileName = "wsl.exe"
$psi.Arguments = "-d $Distro -- python3 -u -c ""import sys,time`nfor line in sys.stdin: print(time.clock_gettime(time.CLOCK_MONOTONIC_RAW), time.clock_gettime(time.CLOCK_MONOTONIC), time.clock_gettime(time.CLOCK_REALTIME), flush=True)"""
$psi.RedirectStandardInput = $true
$psi.RedirectStandardOutput = $true
$psi.UseShellExecute = $false
$p = [System.Diagnostics.Process]::Start($psi)
$sw = [System.Diagnostics.Stopwatch]::StartNew()
function Sample {
    $before = $sw.Elapsed.TotalSeconds
    $p.StandardInput.WriteLine("x")
    $f = $p.StandardOutput.ReadLine().Trim().Split(" ")
    $after = $sw.Elapsed.TotalSeconds
    [pscustomobject]@{ host = ($before + $after) / 2; raw = [double]$f[0]; mono = [double]$f[1]; wall = [double]$f[2] }
}
$null = Sample   # warm the pipe
$a = Sample; $prev = $a
for ($i = 0; $i -lt $Seconds; $i += $Step) {
    Start-Sleep -Seconds $Step
    $s = Sample
    $h = $s.host - $prev.host
    "  {0,5:N1} s   monotonic_raw x{1:N4}   monotonic x{2:N4}   wall x{3:N4}" -f ($s.host - $a.host), (($s.raw - $prev.raw) / $h), (($s.mono - $prev.mono) / $h), (($s.wall - $prev.wall) / $h)
    $prev = $s
}
$h = $prev.host - $a.host
$rawRatio = ($prev.raw - $a.raw) / $h; $monoRatio = ($prev.mono - $a.mono) / $h
"total over {0:N1} host seconds: monotonic_raw x{1:N4}, monotonic x{2:N4}, wall x{3:N4}" -f $h, $rawRatio, $monoRatio, (($prev.wall - $a.wall) / $h)
if ([math]::Abs($rawRatio - 1) -lt 0.0005) { "guest raw clock matches the host: TickForge's time base is correct" } else { "GUEST RAW CLOCK IS OFF BY {0:P2}: rates and costs measured in this guest are wrong by that much" -f ($rawRatio - 1) }
if ([math]::Abs($monoRatio - 1) -ge 0.001) { "guest CLOCK_MONOTONIC is being slewed ({0:P2}): stop one of the time-sync agents in the guest" -f ($monoRatio - 1) }
$p.StandardInput.Close()
$p.WaitForExit(3000) | Out-Null
if (-not $p.HasExited) { $p.Kill() }
