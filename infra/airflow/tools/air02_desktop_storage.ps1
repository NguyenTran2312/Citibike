# Read-only Docker Desktop physical backing observer. Writes only -OutputPath.
[CmdletBinding()]
param([Parameter(Mandatory = $true)][string]$OutputPath)

function Assert-Air02LocalDesktopEndpoint {
    [CmdletBinding()]
    param([Parameter(Mandatory = $true)][string]$ContextName,
          [Parameter(Mandatory = $true)][string]$Endpoint)
    if ($ContextName -cne 'desktop-linux' -or
        $Endpoint -cne 'npipe:////./pipe/dockerDesktopLinuxEngine') {
        throw 'Desktop storage proof requires desktop-linux and the exact local Docker Desktop Linux engine named pipe'
    }
}

function Assert-Air02NoReparseAncestors {
    [CmdletBinding()]
    param([Parameter(Mandatory = $true)][string]$LiteralPath)
    $cursor = [IO.Path]::GetFullPath($LiteralPath)
    $root = [IO.Path]::GetPathRoot($cursor)
    if (-not [IO.Path]::IsPathRooted($LiteralPath) -or $cursor.StartsWith('\\')) {
        throw 'VHDX path must be an absolute local drive path'
    }
    while ($true) {
        $item = Get-Item -LiteralPath $cursor -Force -ErrorAction Stop
        if (($item.Attributes -band [IO.FileAttributes]::ReparsePoint) -ne 0) {
            throw 'VHDX leaf or ancestor redirects through a reparse point'
        }
        if ([string]::Equals($cursor, $root, [StringComparison]::OrdinalIgnoreCase)) { break }
        $parent = [IO.Directory]::GetParent($cursor)
        if ($null -eq $parent) { throw 'Could not verify VHDX ancestors through the drive root' }
        $cursor = $parent.FullName
    }
}

function Invoke-Air02DockerReadOnly {
    [CmdletBinding()]
    param([Parameter(Mandatory = $true)][ValidateSet('endpoint', 'info')][string]$Operation)
    $dockerExe = (Get-Command docker.exe -CommandType Application -ErrorAction Stop).Source
    $start = [Diagnostics.ProcessStartInfo]::new()
    $start.FileName = $dockerExe
    $start.Arguments = if ($Operation -eq 'endpoint') {
        '--context desktop-linux context inspect desktop-linux --format "{{json .Endpoints.docker.Host}}"'
    } else {
        '--context desktop-linux info --format "{{json .}}"'
    }
    $start.UseShellExecute = $false
    $start.CreateNoWindow = $true
    $start.RedirectStandardOutput = $true
    $start.RedirectStandardError = $true
    # Explicit CLI context and a clean connection environment prevent inherited
    # active-context/DOCKER_HOST/TLS overrides from selecting a remote daemon.
    foreach ($key in @('DOCKER_CONTEXT', 'DOCKER_HOST', 'DOCKER_TLS_VERIFY', 'DOCKER_CERT_PATH')) {
        $start.EnvironmentVariables.Remove($key)
    }
    $process = [Diagnostics.Process]::new()
    try {
        $process.StartInfo = $start
        [void]$process.Start()
        $stdoutTask = $process.StandardOutput.ReadToEndAsync()
        $stderrTask = $process.StandardError.ReadToEndAsync()
        if (-not $process.WaitForExit(15000)) {
            $process.Kill()
            throw 'Read-only local Desktop Docker observation timed out'
        }
        if ($process.ExitCode -ne 0) { throw 'Read-only local Desktop Docker observation failed' }
        $dockerText = $stdoutTask.GetAwaiter().GetResult()
        if ($dockerText.Length -gt 1048576) { throw 'Docker observation exceeded bounded output size' }
        return $dockerText
    } finally { $process.Dispose() }
}


$ErrorActionPreference = 'Stop'
Set-StrictMode -Version Latest
$temporaryPath = $null
try {
    $targetPath = [IO.Path]::GetFullPath($OutputPath)
    if (-not [IO.Path]::IsPathRooted($OutputPath) -or
        -not (Test-Path -LiteralPath ([IO.Path]::GetDirectoryName($targetPath)) -PathType Container)) {
        throw 'OutputPath must name a file in an existing owned absolute directory'
    }
    $settingsPath = Join-Path $env:APPDATA 'Docker\settings-store.json'
    $settingsBytes = [IO.File]::ReadAllBytes($settingsPath)
    if ($settingsBytes.Length -gt 1048576) { throw 'Desktop settings exceed bounded read size' }
    $settings = [Text.Encoding]::UTF8.GetString($settingsBytes) | ConvertFrom-Json
    $customPath = $null
    if ($null -ne $settings.PSObject.Properties['CustomWslDistroDir']) {
        $customPath = [string]$settings.CustomWslDistroDir
    }
    $basePath = if ([string]::IsNullOrWhiteSpace($customPath)) {
        Join-Path $env:LOCALAPPDATA 'Docker\wsl'
    } else { $customPath }
    if (-not [IO.Path]::IsPathRooted($basePath) -or $basePath.StartsWith('\\')) {
        throw 'Docker Desktop VHDX must be on an absolute local Windows drive'
    }
    $vhdxPath = [IO.Path]::GetFullPath((Join-Path $basePath 'disk\docker_data.vhdx'))
    Assert-Air02NoReparseAncestors -LiteralPath $vhdxPath
    $vhdx = Get-Item -LiteralPath $vhdxPath -Force
    if ($vhdx.PSIsContainer -or $vhdx.Length -le 0 -or $vhdx.IsReadOnly -or
        ($vhdx.Attributes -band [IO.FileAttributes]::ReparsePoint)) {
        throw 'Current configured Docker data VHDX is absent, empty, read-only, or redirected'
    }
    $driveRoot = [IO.Path]::GetPathRoot($vhdx.FullName)
    $drive = [IO.DriveInfo]::new($driveRoot)
    if (-not $drive.IsReady -or $drive.DriveType -ne [IO.DriveType]::Fixed) {
        throw 'Physical host drive is not a ready fixed local drive'
    }
    $contextName = 'desktop-linux'
    $endpoint = Invoke-Air02DockerReadOnly -Operation endpoint | ConvertFrom-Json
    Assert-Air02LocalDesktopEndpoint -ContextName $contextName -Endpoint $endpoint
    $dockerText = Invoke-Air02DockerReadOnly -Operation info
    $endpointAfter = Invoke-Air02DockerReadOnly -Operation endpoint | ConvertFrom-Json
    Assert-Air02LocalDesktopEndpoint -ContextName $contextName -Endpoint $endpointAfter
    $dockerInfo = $dockerText | ConvertFrom-Json
    if ([string]::IsNullOrWhiteSpace([string]$dockerInfo.ID) -or
        [string]$dockerInfo.OperatingSystem -notmatch '(?i)Docker Desktop') {
        throw 'Observed daemon is not Docker Desktop'
    }
    $sha = [Security.Cryptography.SHA256]::Create()
    try { $settingsSha = ([BitConverter]::ToString($sha.ComputeHash($settingsBytes))).Replace('-', '').ToLowerInvariant() }
    finally { $sha.Dispose() }
    # No settings values other than the storage mapping are included.
    $proof = [ordered]@{
        proof_version = 1
        platform = 'docker-desktop'
        daemon_id = [string]$dockerInfo.ID
        docker_context = $contextName
        docker_endpoint = [string]$endpoint
        path_ancestors_no_reparse = $true
        path_validation_origin = 'VHDX leaf and every ancestor through drive root'
        observed_at = [DateTime]::UtcNow.ToString('o')
        settings_path = [IO.Path]::GetFullPath($settingsPath)
        settings_sha256 = $settingsSha
        custom_wsl_distro_dir = $customPath
        vhdx_path = $vhdx.FullName
        vhdx_length_bytes = [long]$vhdx.Length
        vhdx_readonly = [bool]$vhdx.IsReadOnly
        host_drive_root = $driveRoot
        available_bytes = [long]$drive.AvailableFreeSpace
        capacity_origin = 'System.IO.DriveInfo.AvailableFreeSpace'
        mapping_origin = 'Docker Desktop settings-store.json'
    }
    Assert-Air02NoReparseAncestors -LiteralPath $vhdxPath
    $encoded = [Text.UTF8Encoding]::new($false).GetBytes(($proof | ConvertTo-Json -Depth 5 -Compress))
    if ($encoded.Length -gt 65536) { throw 'Desktop proof exceeded 64 KiB' }
    $temporaryPath = Join-Path ([IO.Path]::GetDirectoryName($targetPath)) ('.air02-desktop-' + [Guid]::NewGuid().ToString() + '.tmp')
    $stream = [IO.FileStream]::new($temporaryPath, [IO.FileMode]::CreateNew, [IO.FileAccess]::Write, [IO.FileShare]::None)
    try { $stream.Write($encoded, 0, $encoded.Length); $stream.Flush($true) }
    finally { $stream.Dispose() }
    if ([IO.File]::Exists($targetPath)) {
        [IO.File]::Replace($temporaryPath, $targetPath, [NullString]::Value)
    } else {
        [IO.File]::Move($temporaryPath, $targetPath)
    }
    $temporaryPath = $null
    Write-Output 'READY: fresh Docker Desktop physical storage proof published'
    exit 0
} catch {
    Write-Error ('NOT_READY: ' + $_.Exception.Message) -ErrorAction Continue
    exit 1
} finally {
    if ($null -ne $temporaryPath -and [IO.File]::Exists($temporaryPath)) {
        [IO.File]::Delete($temporaryPath)
    }
}
