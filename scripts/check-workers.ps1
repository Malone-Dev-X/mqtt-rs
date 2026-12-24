# 人工诊断：打印 worker 与线程数观测值；不以退出码判定通过，不作为 CI 门禁。
# 探测 broker --workers N 是否把 tokio runtime 限制在 N 个 worker。
# 做法：起 broker，等它稳定后统计进程线程数，杀掉。
# 线程数 ≈ worker_threads + 其它固定线程（信号、定时器、阻塞池等），
# 因此比较 --workers 2 与 --workers 8 的差值来判断是否生效。

$ErrorActionPreference = "Continue"
$exe = Join-Path $PSScriptRoot "..\target\release\mqtt.exe"
if (-not (Test-Path $exe)) { throw "missing $exe" }

function Measure-Workers([int]$port, [int]$workers) {
    $uri = "mqtt://127.0.0.1:$port"
    $log = Join-Path $env:TEMP "workers-$port.log"
    $p = Start-Process -FilePath $exe -PassThru -WindowStyle Hidden `
        -RedirectStandardOutput (Join-Path $env:TEMP "workers-$port.out") `
        -RedirectStandardError $log `
        -ArgumentList @("broker", "--listen", $uri, "-q", "--workers", "$workers")
    Start-Sleep -Milliseconds 1200
    $threads = 0
    try { $threads = @((Get-Process -Id $p.Id -ErrorAction Stop).Threads).Count } catch { }
    $alive = -not $p.HasExited
    try { Stop-Process -Id $p.Id -Force -ErrorAction SilentlyContinue } catch { }
    Start-Sleep -Milliseconds 300
    return @{ Workers = $workers; Threads = $threads; Alive = $alive }
}

$results = @()
$port = 18930
foreach ($w in 1, 2, 4, 8) {
    $results += Measure-Workers ($port + $w) $w
}
foreach ($r in $results) {
    Write-Output ("workers={0}`tthreads={1}`talive={2}" -f $r.Workers, $r.Threads, $r.Alive)
}

$left = @(Get-Process mqtt -ErrorAction SilentlyContinue).Count
Write-Output "leftover_mqtt=$left"
