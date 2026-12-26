# 人工诊断：打印速率观测值；不以退出码判定达标，不作为性能或 CI 门禁。
# bench 压测器短跑探测：单进程、1 连接、固定速率、短时长。
# 只验证「目标速率是否发出」，不测 broker 上限，不并发。
#
# 安全护栏：
#   1. 只有一个 broker + 一个 bench 进程；
#   2. 每个 bench 有硬超时（$Duration + 20s），到点强杀，绝不堆积；
#   3. 结束无论成败都 Stop-Process，并核对残留 mqtt.exe 为 0。

param(
    [int]$Port = 18920,
    [int]$Rate = 25000,
    [int]$Duration = 3,
    [int]$Runs = 3,
    [string]$Qos = "0"
)

$ErrorActionPreference = "Continue"
$exe = Join-Path $PSScriptRoot "..\target\release\mqtt.exe"
if (-not (Test-Path $exe)) { throw "missing $exe; run: cargo build --release -p rs-mqtt-cli" }

$uri = "mqtt://127.0.0.1:$Port"
$maxWait = $Duration + 20
$work = Join-Path $env:TEMP ("mqtt-regress-" + $PID)
New-Item -ItemType Directory -Force -Path $work | Out-Null

$broker = Start-Process -FilePath $exe -ArgumentList @("broker", "--listen", $uri, "-q") `
    -PassThru -WindowStyle Hidden `
    -RedirectStandardOutput (Join-Path $work "broker.out") `
    -RedirectStandardError  (Join-Path $work "broker.err")
Start-Sleep -Milliseconds 900

try {
    for ($i = 1; $i -le $Runs; $i++) {
        $out = Join-Path $work "bench-$i.out"
        $err = Join-Path $work "bench-$i.err"
        $p = Start-Process -FilePath $exe -PassThru -WindowStyle Hidden `
            -RedirectStandardOutput $out -RedirectStandardError $err `
            -ArgumentList @(
                "bench", "-u", $uri,
                "--connections", "1",
                "--rate", "$Rate",
                "--duration", "$Duration",
                "--qos", $Qos,
                "--subscribers", "1",
                "--fanout", "1"
            )
        $sw = [Diagnostics.Stopwatch]::StartNew()
        while (-not $p.HasExited -and $sw.Elapsed.TotalSeconds -lt $maxWait) {
            Start-Sleep -Milliseconds 200
            $p.Refresh()
        }
        $timedOut = -not $p.HasExited
        if ($timedOut) { Stop-Process -Id $p.Id -Force -ErrorAction SilentlyContinue }

        $published = "n/a"
        $tput = "n/a"
        if (Test-Path $out) {
            $pl = Get-Content $out | Select-String '^published:'
            if ($pl) { $published = ($pl -replace '\D', '') }
            $tl = Get-Content $out | Select-String '^throughput:'
            if ($tl) { $tput = $tl.ToString().Trim() }
        }
        $expected = $Rate * $Duration
        Write-Output ("run{0}  published={1}  expected~{2}  {3}  timedOut={4}" -f `
            $i, $published, $expected, $tput, $timedOut)
    }
} finally {
    try { Stop-Process -Id $broker.Id -Force -ErrorAction SilentlyContinue } catch { }
    Start-Sleep -Milliseconds 500
    $left = @(Get-Process mqtt -ErrorAction SilentlyContinue).Count
    Write-Output "leftover_mqtt=$left"
    Remove-Item -Recurse -Force $work -ErrorAction SilentlyContinue
}
