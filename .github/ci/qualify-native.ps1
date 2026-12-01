param([Parameter(Mandatory)][string]$Preset, [string]$BuildDir = 'build/ci')

$ErrorActionPreference = 'Stop'
$PSNativeCommandUseErrorActionPreference = $true

slate build --preset $Preset --build-dir $BuildDir
slate test --preset $Preset --build-dir $BuildDir 2>&1 | Tee-Object "$BuildDir/tests.log"
slate install --preset $Preset --build-dir $BuildDir --components dev --prefix "$BuildDir/stage"
