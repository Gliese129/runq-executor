# runqd

`runqd` is the standalone local execution daemon for runq-lab. It owns one
machine's execution attempts: durable admission, local queueing, GPU allocation,
process supervision, cancellation, freeze/thaw control, and restart recovery.

It deliberately does not contain experiment planning, a dashboard, SDK code,
SSH/HPC routing, scheduler templates, projects, preflight checks, or the
runq-lab CLI. The Go module has no import dependency on `runq` or `runq-lab`.

This is the independent runqd repository. It is not a shared package inside
runq-lab. The repository boundary is the versioned Unix-socket protocol and
the runqd CLI adapter.

## Build and test

Go 1.25 or newer is required.

```sh
GOWORK=off go test ./...
GOWORK=off go vet ./...
GOWORK=off go build ./cmd/runqd
```

The release installer installs only this daemon and does not start or restart
it:

```sh
curl -fsSL https://raw.githubusercontent.com/Gliese129/runqd/main/install.sh | sh
```

Set `RUNQD_INSTALL_DIR` to choose the binary directory and `RUNQD_VERSION` to
pin a release tag without the leading `v`.

## Run

`runqd` with no arguments and `runqd serve` both run the foreground daemon.
That behavior is suitable for systemd, launch supervisors, and containers.

```sh
runqd serve
runqd health
runqd capabilities
runqd submit --attempt-id task-17-a2 --task-id task-17 \
  --task-dir /srv/runqd/tasks/task-17-a2 --gpus 1 \
  /srv/runqd/tasks/task-17-a2/run.sh
runqd list
runqd cancel task-17-a2
runqd gpu --json
runqd version
```

The positional argument to `runqd submit` is a run script path. It is invoked
through `sh` with shell-safe quoting. If `--attempt-id` is omitted, the adapter
uses `RUNQD_ATTEMPT_ID`, then `RUNQ_SUBMIT_HANDLE`, then generates an ID. The
last fallback is convenient for manual use; runq-lab integration should always
supply a stable attempt ID. `--name` and `--project` are accepted only as
compatibility metadata and are not persisted as execution authority.

Paths are owned by runqd:

| Setting | User default | Root default |
|---|---|---|
| Data directory | `~/.local/share/runqd` | `/var/lib/runqd` |
| Database | `<data>/runqd.db` | `<data>/runqd.db` |
| Socket | `<data>/runqd.sock` | `<data>/runqd.sock` |
| PID file | `<data>/runqd.pid` | `<data>/runqd.pid` |

`RUNQD_DATA_DIR` overrides the complete data root. `RUNQD_SOCKET` overrides
only the Unix socket path.

## Protocol v1

Canonical endpoints are:

- `GET /api/v1/health`
- `GET /api/v1/capabilities`
- `POST /api/v1/attempts`
- `GET /api/v1/attempts?active=true`
- `POST /api/v1/attempts/{attempt_id}/cancel`
- `GET /api/v1/resources/gpus`
- `POST /api/v1/thaw`
- `POST /api/v1/internal/freeze-self`

Clients may send `X-Runqd-Protocol: 1`. An unsupported explicit version gets
HTTP 426 and the supported version list. The response header always publishes
the server protocol version. Unversioned `/api/*` routes exist only as
migration shims.

Attempt admission uses an immutable `attempt_id`. A replay with the same
normalized specification returns HTTP 200; a new attempt returns 201; reusing
the ID with a different specification returns 409. The execution job and
attempt rows commit in one SQLite transaction before the dispatcher is woken.

The active state set is `pending`, `starting`, `running`, and `unknown`.
`unknown` is never treated as terminal or cleanable. This repository exposes no
cleanup/delete API; reconciliation must establish a terminal state first.

The abstract state projection and ordered transition effects are documented in
[docs/dfa.md](docs/dfa.md). That model is an audit IR, not a runtime framework
or a bijection with implementation types.

## Process-state guarantees

- User code is held behind a start gate until PID and GPU ownership are durable.
- GPU capacity is released only after terminal state commits. A database error
  retries while retaining capacity.
- Timeout and user cancellation are persisted as different causes.
- Recovery classifies every record and reserves every live GPU lease before
  publishing any monitor or reporting readiness. A conflict rolls back
  provisional reservations and fails startup visibly.
- Persisted cancellation or timeout intent is settled during recovery before
  a `starting` attempt can become dispatchable.
- Freeze/thaw reports success only after the process-group signal succeeds and
  durable state agrees. Failed signals leave the source state intact.

## Publication gates

Before publishing a release:

- define the supported backward-compatibility window once more than protocol
  version 1 has shipped;
- add the chosen license text;
- verify signed/checksummed release artifacts in hosted CI.

## License status

The source repository README states `MIT`, but no tracked `LICENSE` file or
authoritative license text was available to copy during extraction. This module
therefore intentionally does not invent a license file. Add the copyright
holder's chosen license text before publishing a release.
