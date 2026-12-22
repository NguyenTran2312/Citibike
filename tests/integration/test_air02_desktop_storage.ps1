# Native controls load only the two pure validation functions from the trusted
# producer AST. They never invoke the producer, Docker, settings, or active context.
[CmdletBinding()]
param(
    [Parameter(Mandatory = $true)][string]$OwnedTestRoot,
    [string]$ProducerPath = (Join-Path $PSScriptRoot '../../infra/airflow/tools/air02_desktop_storage.ps1')
)
$ErrorActionPreference = 'Stop'
Set-StrictMode -Version Latest
$tokens = $null
$parseErrors = $null
$sourcePath = [IO.Path]::GetFullPath($ProducerPath)
$ast = [Management.Automation.Language.Parser]::ParseFile($sourcePath, [ref]$tokens, [ref]$parseErrors)
if ($parseErrors.Count -ne 0) { throw 'Desktop storage producer has PowerShell parse errors' }
foreach ($name in @('Assert-Air02LocalDesktopEndpoint', 'Assert-Air02NoReparseAncestors')) {
    $functions = @($ast.FindAll({
        param($node)
        $node -is [Management.Automation.Language.FunctionDefinitionAst]
    }, $true) | Where-Object { $_.Name -ceq $name })
    if ($functions.Count -ne 1) { throw ('Expected exactly one trusted validation function: ' + $name) }
    . ([scriptblock]::Create($functions[0].Extent.Text))
}
function Assert-Blocked {
    param([scriptblock]$Action, [string]$Control)
    $blocked = $false
    try { & $Action } catch { $blocked = $true }
    if (-not $blocked) { throw ('Negative control was accepted: ' + $Control) }
}
Assert-Air02LocalDesktopEndpoint -ContextName 'desktop-linux' -Endpoint 'npipe:////./pipe/dockerDesktopLinuxEngine'
foreach ($bad in @('tcp://remote.example:2376', 'ssh://remote.example',
                   'npipe:////./pipe/docker_engine', 'npipe:////remote/pipe/dockerDesktopLinuxEngine',
                   'unix:///var/run/docker.sock', 'npipe:////./pipe/dockerDesktopLinuxEngine ')) {
    Assert-Blocked { Assert-Air02LocalDesktopEndpoint -ContextName 'desktop-linux' -Endpoint $bad } $bad
}
foreach ($badContext in @('default', 'remote-desktop', 'desktop-windows')) {
    Assert-Blocked { Assert-Air02LocalDesktopEndpoint -ContextName $badContext -Endpoint 'npipe:////./pipe/dockerDesktopLinuxEngine' } $badContext
}
$root = [IO.Path]::GetFullPath($OwnedTestRoot)
if (-not [IO.Path]::IsPathRooted($OwnedTestRoot) -or
    -not (Test-Path -LiteralPath $root -PathType Container)) {
    throw 'OwnedTestRoot must be an existing absolute owned directory'
}
$work = [IO.Path]::GetFullPath((Join-Path $root ('desktop-proof-controls-' + [Guid]::NewGuid().ToString())))
if (-not $work.StartsWith($root.TrimEnd('\') + '\', [StringComparison]::OrdinalIgnoreCase)) {
    throw 'Control directory escaped the explicitly owned test root'
}
[void][IO.Directory]::CreateDirectory($work)
$actual = Join-Path $work 'actual'
$disk = Join-Path $actual 'disk'
[void][IO.Directory]::CreateDirectory($disk)
$leaf = Join-Path $disk 'docker_data.vhdx'
[IO.File]::WriteAllBytes($leaf, [byte[]]@(1))
Assert-Air02NoReparseAncestors -LiteralPath $leaf
$link = Join-Path $work 'ancestor-junction'
[void](New-Item -ItemType Junction -Path $link -Target $actual -ErrorAction Stop)
$redirected = Join-Path $link 'disk\docker_data.vhdx'
$leafItem = Get-Item -LiteralPath $redirected -Force
if (($leafItem.Attributes -band [IO.FileAttributes]::ReparsePoint) -ne 0) {
    throw 'Invalid fixture: the leaf itself must not be a reparse point'
}
Assert-Blocked { Assert-Air02NoReparseAncestors -LiteralPath $redirected } 'ancestor junction with ordinary leaf'
Assert-Blocked { Assert-Air02NoReparseAncestors -LiteralPath $link } 'junction path itself'
Assert-Blocked { Assert-Air02NoReparseAncestors -LiteralPath (Join-Path $work 'missing.vhdx') } 'missing leaf'
# Keep only this tiny owned fixture for audit; never recursively remove a junction.
Write-Output ('PASS: local endpoint and ancestor-junction controls; owned_fixture=' + $work)
