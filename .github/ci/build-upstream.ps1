param(
    [Parameter(Mandatory)]
    [ValidateSet('chttp', 'turbodb')]
    [string]$Project
)

$ErrorActionPreference = 'Stop'
$PSNativeCommandUseErrorActionPreference = $true
$withVs = Join-Path $PSScriptRoot 'WithVs.cmd'

$env:TURBODB_RE2C_ROOT = $env:TURBORAFT_RE2C_ROOT
if ($Project -eq 'chttp') {
    $cmeta = Get-Content -Raw -LiteralPath "$env:CMETA_ROOT/sdk-restore-receipt.json" | ConvertFrom-Json
    $env:CMETA_REF = $cmeta.source
    $env:CHTTP_SDK_PROFILE = $cmeta.profile
}
$preset = $env:NATIVE_PRESET
if ($env:NATIVE_COMPILER -eq 'msvc') {
    $preset = @{chttp = 'msvc-release'; turbodb = 'release-msvc'}[$Project]
    foreach ($key in 'VCPKG_INSTALLED_DIR','SALTS_BASE_ROOT','CMETA_ROOT','SALTS_UTILS_ROOT','SALTS_CNET_ROOT') {
        [Environment]::SetEnvironmentVariable("TURBODB_MSVC_$key", [Environment]::GetEnvironmentVariable($key))
    }
}

function Install-Upstream([string]$Project, [string]$Preset, [string[]]$TargetArgs) {
    $root = (Resolve-Path -LiteralPath "build/upstream/$Project").Path
    $prefix = (Join-Path $root "out/turboraft-sdk-$env:NATIVE_COMPILER").Replace('\','/')
    $installArgs = @('install', '--root', $root, '--preset', $Preset, '--compiler', $env:NATIVE_COMPILER,
                     '--components', 'runtime,dev', '--prefix', $prefix) + $TargetArgs
    if ($env:NATIVE_COMPILER -eq 'msvc') { & $withVs slate @installArgs }
    else { & slate @installArgs }

    $key = "$($Project.ToUpperInvariant())_ROOT"
    "$key=$prefix" >> $env:GITHUB_ENV
    if ($env:NATIVE_COMPILER -eq 'msvc') { "TURBORAFT_MSVC_$key=$prefix" >> $env:GITHUB_ENV }
}

$targets = @{
    chttp = @('--target', 'chttp_sdk')
    turbodb = @('--target', 'turbo_orm', '--target', 'turbodb_driver_sqlite')
}
Install-Upstream $Project $preset $targets[$Project]
