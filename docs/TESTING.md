# Testing

## Documentation check

From the project root in PowerShell, run

```powershell
Get-Item AGENTS.md, docs/ARCHITECTURE.md, docs/PROGRESS.md, docs/API.md, docs/TESTING.md, docs/DECISIONS.md | Select-Object Name, Length
```

Expect six files with positive lengths. Read AGENTS.md to verify the phase approval rules.

## Application checks

No application or test toolchain exists yet. Record runnable commands and manual scenarios as functionality is introduced.