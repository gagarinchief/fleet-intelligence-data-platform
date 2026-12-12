$ErrorActionPreference = 'Stop'
python "$PSScriptRoot/fleet.py" @args
exit $LASTEXITCODE
