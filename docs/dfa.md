# runqd DFA audit projection

Status: implemented audit snapshot for the standalone daemon (2026-08-28)

This is an abstract projection used to audit runqd's transition function. It is not an XState-style runtime machine and is not a bijection with Go structs, SQL rows, goroutines, or process states. The implementation remains ordinary Go; the projection exists to expose illegal transitions and effect-order errors.

## Model

```text
t       : Q × Σ → Q
effects : Q × Σ → ordered effects | REJECT(reason)
```

| Symbol | Stored phase | Meaning |
|---|---|---|
| `Ø` | absent | No admitted attempt. |
| `P` | `pending` | Immutable attempt is durable and dispatchable. |
| `S` | `starting` | GPU ownership is durable and a process may exist behind a closed start gate. |
| `R` | `running` | PID/start identity is durable and user code has been released. |
| `U` | `unknown` | A process/effect may exist but its exact outcome is not proven. |
| `T(o, reason)` | `success`, `failed`, `canceled` | Durable terminal outcome and reason. |

Orthogonal registers are:

```text
cancel_requested   ∈ {false, true}
termination_reason ∈ {"", cancel, timeout, infrastructure...}
frozen             ∈ {false, true}
gpu_lease          ∈ {free, held(indices)}
pid_identity       ∈ {absent, durable(pid, start_time)}
```

`unknown` is active. `frozen` is process control, not a task phase. The immutable `attempt_id` identifies an attempt epoch; a business task retry must use a new attempt ID.

## Effect vocabulary

```text
P[x]  commit a durable ledger transition
L+/-  acquire or release GPU ownership
A[x]  process-group effect: spawn, gate release, TERM/KILL, STOP/CONT
M[x]  wake dispatcher or start/stop a monitor
```

## Transition function

| ID | Source × input | Target | Ordered effects |
|---|---|---|---|
| `A1` | `Ø × ADMIT(spec, new_id)` | `P` | Normalize/digest, then one `P[execution_job + attempt]`, then `M[wake]`. |
| `A2` | any `× ADMIT(same_id, same_spec)` | unchanged | Return existing attempt; do not enqueue a duplicate. |
| `A3` | any `× ADMIT(same_id, different_spec)` | unchanged | `REJECT(conflict)`. |
| `D1` | `P × DISPATCH(capacity)` | `S` | `L+ → P[starting + GPU indices]`. |
| `D2` | `S × GATED_SPAWN(pid)` | `R` | `A[spawn closed gate] → P[PID/start identity] → A[open gate] → M[monitor]`. |
| `D3` | `S × PID_PERSIST_ERROR` | `U` then terminal retry | `A[kill gated process] → P[unknown evidence]`; retain lease until terminal persistence succeeds. |
| `D4` | `P × NO_CAPACITY` | `P` | None. |
| `F1` | `R/U × PROCESS_EXIT(result)` | `T(result, reason)` | `P[terminal] → L- → M[wake]`. Retry `P` while retaining the lease. |
| `K1` | `P × USER_CANCEL` | `T(canceled, cancel)` | One `P[canceled + cancel intent]`; no signal needed. |
| `K2` | `S/R/U × USER_CANCEL` | same active phase with intent | `P[cancel intent] → A[TERM]`; signal failure enters `U` and returns error. |
| `K3` | active `× TIMEOUT` | same active phase with timeout intent | `P[timeout intent] → A[TERM]`; timeout cannot overwrite cancel. |
| `K4` | active with intent `× GRACE_EXPIRED` | same active phase | If still alive, `A[KILL]`; failed KILL enters `U`. |
| `V1` | `R/not-frozen × FREEZE` | `R/frozen` | `A[STOP] → P[frozen metadata]`; compensate with CONT or enter `U`. |
| `V2` | `R/frozen × THAW` | `R/not-frozen` | Check disk gate, `A[CONT] → P[clear frozen]`; compensate with STOP or enter `U`. |
| `C1` | durable `R/U` + live PID `× RECOVER` | same phase | Validate identity, `L+[persisted indices] → M[one monitor]`. |
| `C2` | durable `R/U` + dead PID `× RECOVER` | `T` | `P[failed/canceled according to intent]`. |
| `C3` | durable `R` + missing PID `× RECOVER` | `U` | `P[unknown evidence]`. |
| `C4` | `S × RECOVER(no released process)` | `P` or `T` | Settle termination intent; otherwise `P[reset pending + clear lease identity]`. |

Any unlisted state/event pair is rejected without side effects.

## Required invariants

1. Admission inserts one execution-job row and one attempt row in the same transaction.
2. Identical admission replay is idempotent; an ID/spec mismatch is a conflict.
3. User code cannot execute before PID/start identity and GPU indices are durable.
4. `pending`, `starting`, `running`, and `unknown` are active; no cleanup API removes them.
5. Every live `R/U` attempt owns its persisted GPU indices and has exactly one monitor.
6. Terminal persistence is idempotent for identical replay and rejects conflicting rewrite.
7. GPU ownership is released only after terminal persistence succeeds.
8. Cancellation and timeout intent are durable before signalling and distinguishable.
9. Freeze/thaw never reports success when its signal fails; persistence failure is compensated or becomes `unknown`.
10. Recovery completes synchronously before the daemon reports ready.

## Implemented evidence

- `store.Admit` normalizes/digests the immutable specification, then inserts `execution_jobs` and `attempts` in one transaction. `TestAdmissionIsAtomicIdempotentAndConflicting` covers new, replay, and conflict cases.
- `engine.launch` spawns behind a pipe gate, calls `MarkRunning`, rechecks cancellation, and only then opens the gate. `TestCancellationDuringStartingNeverReleasesUserCommand` covers the race.
- `engine.persistTerminal` retries terminal persistence while retaining GPU ownership. `TestTerminalPersistenceIsIdempotentAfterLostResponse` covers safe store replay.
- `unknown` is active; `ListActive` retains it and no cleanup API exists. `TestUnknownIsActiveAndRetained` covers this projection.
- Cancellation and timeout use distinct durable reasons and refuse a late competing cause. Engine tests cover both orderings.
- Freeze/thaw signal failures leave durable state unchanged. `TestFreezeAndThawFailuresDoNotAdvanceDurableState` covers failed STOP/CONT.
- Startup recovery is synchronous, reserves a normal live attempt's GPU, and monitors it to terminal. `TestRecoveryReservesCapacityAndMonitorsLiveAttempt` covers the successful path.
- Recovery classifies all records and reserves every live lease before publishing monitors. `TestRecoveryCapacityConflictRollsBackBeforeStartingMonitors` proves that a conflict fails readiness, rolls back provisional reservations, and starts no monitor.
- Recovery settles cancellation/timeout intent on `starting` records before requeue. `TestRecoveryStartingAttemptsHonorTerminationIntent` covers canceled, timed-out, and intent-free branches.
- The machine environment exports both runqd-native and shared runq task/socket variables. `TestBuildEnvironmentPublishesSharedRunqContract` covers the projection.
- `TestRunqLabAdapterEndToEnd` starts the real Unix-socket daemon and verifies stable admission replay, CLI receipt/status grammar, GPU compatibility JSON, and cancellation through the adapter.

## Follow-up hardening

The audited transition violations above are fixed. Future protocol versions still need:

1. current/previous-version compatibility fixtures once a previous standalone protocol release exists;
2. fault injection for every store commit and process-signal boundary;
3. explicit migration tests for malformed or future-version persisted rows.

These are hardening targets, not hidden violations in the current transition table.
