<#
.SYNOPSIS
    Fails when LunaLink.nuspec does not declare exactly the runtime package references of LunaLink.csproj.

.DESCRIPTION
    The NuGet package is built from LunaLink.nuspec (so it can ship the obfuscated assembly), which means its
    dependency list is maintained by hand. This check keeps it in sync with the project file: every
    PackageReference that is not marked PrivateAssets="all" must appear in the nuspec with the same version,
    and the nuspec must not declare anything else. It also checks that both files carry the same version.
#>
param(
    [string]$ProjectPath = (Join-Path $PSScriptRoot '..\LunaLink.csproj'),
    [string]$NuspecPath = (Join-Path $PSScriptRoot '..\LunaLink.nuspec')
)

$ErrorActionPreference = 'Stop'

[xml]$project = Get-Content -LiteralPath $ProjectPath -Raw
[xml]$nuspec = Get-Content -LiteralPath $NuspecPath -Raw

function Get-PrivateAssets($reference) {
    if ($reference.PrivateAssets -is [string]) { return $reference.PrivateAssets }
    if ($reference.GetAttribute('PrivateAssets')) { return $reference.GetAttribute('PrivateAssets') }
    return ''
}

$expected = @{}
foreach ($reference in $project.Project.ItemGroup.PackageReference) {
    if (-not $reference) { continue }
    if ((Get-PrivateAssets $reference).Trim() -eq 'all') { continue }   # build-only, e.g. Obfuscar
    $expected[$reference.Include] = $reference.Version
}

$actual = @{}
foreach ($dependency in $nuspec.package.metadata.dependencies.group.dependency) {
    if (-not $dependency) { continue }
    $actual[$dependency.id] = $dependency.version
}

$problems = @()
foreach ($id in $expected.Keys | Sort-Object) {
    if (-not $actual.ContainsKey($id)) {
        $problems += "Missing in nuspec: $id $($expected[$id])"
    } elseif ($actual[$id] -ne $expected[$id]) {
        $problems += "Version mismatch for ${id}: csproj $($expected[$id]), nuspec $($actual[$id])"
    }
}
foreach ($id in $actual.Keys | Sort-Object) {
    if (-not $expected.ContainsKey($id)) {
        $problems += "Declared in nuspec but not referenced by csproj: $id $($actual[$id])"
    }
}

$projectVersion = @($project.Project.PropertyGroup.Version | Where-Object { $_ })[0]
$nuspecVersion = $nuspec.package.metadata.version
if ($projectVersion -ne $nuspecVersion) {
    $problems += "Package version mismatch: csproj $projectVersion, nuspec $nuspecVersion"
}

if ($problems.Count -gt 0) {
    $problems | ForEach-Object { Write-Host "ERROR: $_" }
    throw "LunaLink.nuspec is out of sync with LunaLink.csproj ($($problems.Count) problem(s))."
}

Write-Host "LunaLink.nuspec matches LunaLink.csproj: $($expected.Count) dependencies, version $nuspecVersion."
