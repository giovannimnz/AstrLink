# Isolated Paseo protocol and recovery checks

## Test boundary

Use Windows x64, PowerShell, Bun 1.4.5 and the plugin's frozen lockfile.
Use disposable local homes and a private copy of the 0.14.0 desktop release.
Keep the user's installed desktop, existing daemon, real provider accounts and
production gateways outside the test. The manifest's version range does not
make a newer desktop a substitute for the 0.14.0 tracer.

The 0.14.0 executable in this test environment reports file version 0.14.0
and product version 0.14.0.0. The lighter copy keeps the packaged executable,
ASAR and unpacked daemon runner. Its parent has a CommonJS package boundary.
The test copy omits the following 12 directories under
`resources/builtin-plugins` to limit startup overhead.

- `antigravity-provider`, `hoplite-provider`, `muse-provider`
- `claude-usage-source`, `codex-usage-source`, `copilot-usage-source`
- `cursor-usage-source`, `grok-usage-source`, `kimi-usage-source`
- `minimax-usage-source`, `opencode-go-usage-source`, `zai-usage-source`

Record which package was used. A pass in this environment only covers the
isolated configuration. The independent Antigravity test launches the local
ACP CLI twice, with separate roots and no real login.

## Preparation

Stage the frozen Bun dependencies and CLI binaries before running offline.
Pin `@getpaseo/client` and `@getpaseo/plugin` at 0.14.0 and
`@mariozechner/pi-coding-agent` at 0.73.1. The native test resolves Codex
under the user-level Bun installation and Antigravity under
`LOCALAPPDATA/agy/bin`. It sets a new child home, disables Pi's version check
and uses loopback for the synthetic gateway. A proxy setting alone cannot
establish that an arbitrary executable made no network connections.

Use a separate checkout of the Harness fixture. Record the exact revision
and file digest before running. The fixture below was inspected at commit
`1646a9191993641cd0b90974ce85750ec53d32a5` with SHA-256
`67740551989A9EBEF6828704A5A259CE0214820EB975162676CEA105EEEF69AE`.

## Run

Replace the example roots with paths to the disposable artifacts. In
PowerShell, run from the repository root. Leave the optional CLI override
unset to exercise the packaged daemon.

```powershell
$env:ASTRLINK_ISOLATED_PASEO_RESOURCES = 'C:\staging\host014-light\resources'
$env:ASTRLINK_HARNESS_FIXTURE = 'C:\staging\harness\packages\shared-foundation\tests\fixtures\paseo-harness-gateway.ts'
$env:PASEO_HARNESS_FIXTURE = $env:ASTRLINK_HARNESS_FIXTURE
$env:ASTRLINK_ISOLATED_PASEO_CLI = $null
$env:ASTRLINK_NATIVE_TIMINGS = '1'
$env:TEMP = 'C:\staging\paseo-tests'
$env:TMP = $env:TEMP
New-Item -ItemType Directory -Force -Path $env:TEMP | Out-Null
Set-Location integrations/paseo
bun test ./tests
if ($LASTEXITCODE) { throw 'Paseo tests failed' }
bun run typecheck
if ($LASTEXITCODE) { throw 'Paseo typecheck failed' }
```

The two host tests preload the plugin from the checked-out package in a
temporary daemon configuration. They inspect the running plugin before
sending any requests. They do not exercise interactive directory installation.
The direct Harness client and daemon JSONL tests use the same external fixture
through two environment variables.

Run one suite at a time. Cold native starts can take over a minute on a
memory-constrained host. Native RPC tests allow 120 seconds for the first
request and 15 seconds for later requests. They require observed process exit
and stream closure. A timeout is a failure. The Windows Pi supervisor tests
compile a private binary in staging as described in
[the build notes](../supervisor/README.md).

## Expected observations

- The Codex initialization response identifies the disposable home and
  Windows platform. Unknown ACP profiles cause zero launches. Two real ACP
  processes use different directories and return protocol version 1.
- The Pi test uses a local provider fixture, verifies the request metadata,
  and preserves inert history across the two composite turns.
- The isolated daemon presents a single composite provider. The same outer
  agent shows `a: first` and `b: second; history=3`. After restart on the same
  test home, the timeline items agree with the prior entries, the journal
  timestamps agree with replay, the old cursor requests a reset and the
  next turn yields `b: third; history=6`.
- For the JSONL recovery fixture, withholding the first acknowledgement must
  leave one dispatch and one effect. Restart and a repeat of the first
  message ID must preserve those counts. Reconciliation uses GET and the
  event stream. A distinct, explicitly permitted second ID may produce a
  separate second effect. The third successful request must leave three
  dispatches and two effects, with one timeline item per user message ID.
- In the independent direct Harness client checks, verify authorization and
  durable reservation before POST, a scoped GET instead of redispatch after
  a lost acknowledgement, explicit approval for any independent effect after
  uncertainty and a durable receipt before applying a tool result. Verify
  that process exit releases the SQLite write lock and that a legacy lock
  blocks writes until separately reconciled.
- Inspect daemon and gateway shutdown after each run. Keep test homes and
  generated fixture credentials private. Preserve only sanitized exit data,
  timings, version information, hashes, counts and failure descriptions.

The deterministic provider is a test fixture. Separately verify authenticated
providers, account isolation, actual user interface behavior and the complete
deployment environment before claiming those results.
