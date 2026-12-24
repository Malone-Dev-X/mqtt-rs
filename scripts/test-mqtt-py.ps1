# 按 pyo3 混合模式要求跑 mqtt-py lib 测试：
# 解释器目录必须在 PATH 上，PYO3_PYTHON 用绝对路径。
$ErrorActionPreference = "Stop"
$root = Join-Path $PSScriptRoot ".."
$cfg = Get-Content (Join-Path $root ".venv-uv\pyvenv.cfg")
$pyHome = ($cfg | Where-Object { $_ -match '^home' }) -replace '^home\s*=\s*', ''
$pyHome = $pyHome.Trim()
if (-not (Test-Path $pyHome)) { throw "python home not found: $pyHome" }
$env:PYO3_PYTHON = (Resolve-Path (Join-Path $root ".venv-uv\Scripts\python.exe")).Path
$env:PATH = $pyHome + ";" + $env:PATH
Write-Output "PYO3_PYTHON=$env:PYO3_PYTHON"
Write-Output "home=$pyHome"
Push-Location $root
$log = Join-Path $env:TEMP ("mqtt-py-test-{0}.log" -f $PID)
try {
    $ErrorActionPreference = "Continue"
    cargo test -p rs-mqtt-py --lib *> $log
    $code = $LASTEXITCODE
} finally {
    Pop-Location
}
Get-Content $log | Select-String -Pattern "^(test result|error\[|error:|running)" | ForEach-Object { $_.Line }
exit $code
