# Lance le generateur de transactions (environ 25 par seconde). Ctrl+C pour arreter.
Set-Location (Split-Path -Parent $PSScriptRoot)
& .\.venv\Scripts\python.exe producteur\producteur.py @args
