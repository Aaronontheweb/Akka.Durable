# Checks the stored and wire formats of the generated serializers in src/ against their WireContracts files.
# Restore the .NET tools and build in Release first.
# -BaseRevision also compares with the Shipped files of that commit, so a change that edits the code and
# Shipped together, or deletes the files, still fails.
param([string]$BaseRevision)

$ErrorActionPreference = 'Stop'
$PSNativeCommandUseErrorActionPreference = $true
Set-Location (Split-Path $PSScriptRoot -Parent)

$projects = @(Get-ChildItem src -Recurse -Filter *.cs | Where-Object FullName -NotMatch '[\\/](obj|bin)[\\/]' |
    Select-String -Pattern '^\s*\[AkkaSerializer<' -List |
    ForEach-Object { 'src/' + ([IO.Path]::GetRelativePath((Resolve-Path src), $_.Path) -split '[\\/]')[0] })

$released = @()
if ($BaseRevision) {
    $released = @(git ls-tree -r --name-only $BaseRevision -- src |
        Where-Object { $_ -like '*/WireContracts/*.WireFormat.Shipped.txt' } |
        ForEach-Object { $_ -replace '/WireContracts/.*' } | Sort-Object -Unique)
}

$all = @(($projects + $released) | Sort-Object -Unique)
if (!$all.Count) { throw 'No generated serializer found in src/.' }

foreach ($directory in $all) {
    $check = @("$directory/$(Split-Path $directory -Leaf).csproj", '--all')
    if ($directory -notin $released) {
        Write-Host "dotnet akka-wire check $check"
        dotnet akka-wire check @check
        continue
    }

    $scratch = [IO.Directory]::CreateTempSubdirectory('wire-contracts-').FullName
    try {
        git archive --format=zip "--output=$scratch/base.zip" "${BaseRevision}:$directory/WireContracts"
        Expand-Archive "$scratch/base.zip" "$scratch/base"
        # A new serializer has no Shipped rows until its first release.
        if (Select-String -Path "$scratch/base/*.WireFormat.Shipped.txt" -Pattern '^\s*[^#\s]' -Quiet) {
            $check += '--against', "$scratch/base"
        }
        Write-Host "dotnet akka-wire check $check"
        dotnet akka-wire check @check
    } finally {
        Remove-Item $scratch -Recurse -Force
    }
}
