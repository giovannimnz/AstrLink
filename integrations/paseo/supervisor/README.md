# Pi RPC supervisor for Windows x64

Build the private helper in the staged plugin tree before packaging. In a
PowerShell session at the repository root, run the following commands.

```powershell
$compiler = Join-Path $env:WINDIR "Microsoft.NET\Framework64\v4.0.30319\csc.exe"
$source = "integrations/paseo/supervisor/JobSupervisor.cs"
$output = "integrations/paseo/supervisor/JobSupervisor.exe"
& $compiler /nologo /target:winexe /optimize+ "/out:$output" $source
if ($LASTEXITCODE) { throw "JobSupervisor build failed" }
```

Include the resulting `supervisor/JobSupervisor.exe` beside `server/` in
the server plugin package. Keep the executable out of Git. The Windows runtime
requires this package-relative executable. It fails closed when the helper is
missing. The tests compile a temporary copy and exercise the process tree
without writing into the installed plugin.

Run `bun test ./tests/job-supervisor.test.ts ./tests/pi-composite.test.ts`
from `integrations/paseo` to verify the build and shutdown behavior.
