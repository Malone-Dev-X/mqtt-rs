# 人工诊断：打印线程数供人工比较；不以退出码判定通过，不作为 CI 门禁。
# 对照：--workers 16 与「不传 --workers」（走 tokio 缺省 min(cpu,16)）。
# 两者线程数应相同，以此确认默认路径没有被 --workers 分支意外改变。

$exe = Join-Path $PSScriptRoot "..\target\release\mqtt.exe"

function Probe([string[]]$arglist, [int]$port) {
    $p = Start-Process -FilePath $exe -PassThru -WindowStyle Hidden `
        -RedirectStandardOutput (Join-Path $env:TEMP "w-$port.out") `
        -RedirectStandardError  (Join-Path $env:TEMP "w-$port.err") `
        -ArgumentList $arglist
    Start-Sleep -Milliseconds 1200
    $threads = 0
    try { $threads = @((Get-Process -Id $p.Id -ErrorAction Stop).Threads).Count } catch { }
    try { Stop-Process -Id $p.Id -Force -ErrorAction SilentlyContinue } catch { }
    Start-Sleep -Milliseconds 300
    return @{ Label = ($arglist -join ' '); Threads = $threads }
}

$default = Probe @("broker", "--listen", "mqtt://127.0.0.1:18950", "-q") 18950
$w16     = Probe @("broker", "--listen", "mqtt://127.0.0.1:18951", "-q", "--workers", "16") 18951
$zero    = Probe @("broker", "--listen", "mqtt://127.0.0.1:18952", "-q", "--workers", "0") 18952

Write-Output ("default        threads={0}" -f $default.Threads)
Write-Output ("--workers 16   threads={0}" -f $w16.Threads)
Write-Output ("--workers 0    threads={0}" -f $zero.Threads)
Write-Output ("leftover=" + @(Get-Process mqtt -ErrorAction SilentlyContinue).Count)
