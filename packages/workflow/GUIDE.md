# Running Effect workflows on Temporal

Use the same workflow definition and handler on both engines when possible.
The [shared contract test](./test/WorkflowEngineContract.test.ts)
runs a client program against each engine. It checks execution IDs, suspension,
deferred completion, duplicate starts, and typed errors through execute and poll.

## Compatibility matrix

| Capability                                                      | Effect `layerMemory`                         | Temporal engine                                                                                   |
| --------------------------------------------------------------- | -------------------------------------------- | ------------------------------------------------------------------------------------------------- |
| Register a handler                                              | Provide `workflow.toLayer(handler)`          | Export `makeWorkflow({ workflow, execute: handler })` under the workflow tag in the worker bundle |
| Start again with the same key                                   | Reuses the execution in that engine instance | Attaches by workflow ID while Temporal retains the execution                                      |
| `execute(payload, { discard: true })`                           | Returns the execution ID                     | Returns the execution ID without waiting for the result                                           |
| `poll(id)`                                                      | Missing or running returns `None`            | Same. Suspended and complete results are available through `Some`                                 |
| Typed success and failure                                       | Effect values and exits                      | Schema round trip. A typed workflow failure closes the run as failed                              |
| Deferreds and durable clocks                                    | Stored in the engine instance                | Signals and timers recorded in workflow history                                                   |
| Activities                                                      | Can close over local values                  | Worker implementations need explicit inputs. Use typed activities for payloads                    |
| Child workflows                                                 | Register child handlers in the layer         | Export child workflows in the bundle. Configure matching ID prefixes                              |
| Interrupt and compensation                                      | Local fiber interruption                     | Cooperative interruption or cancellation requires a worker to run cleanup                         |
| Process restart                                                 | Loses in-memory executions                   | Workers reconstruct runs from retained history                                                    |
| Mailboxes, state cells, durable updates, Nexus, continue-as-new | Require Temporal                             | Use the Temporal-specific modules inside a worker or through their client APIs                    |

For child starts, `{ discard: true }` returns after starting the child and
keeps Temporal's default parent-close policy. To let a new child continue
after its parent closes, use `{ discard: true, detached: true }`. This sets
the parent-close policy to `ABANDON`. Give each logical child a stable key.

The first completion of a durable deferred wins. Later completions of the
same deferred in that run cannot replace its success or failure. Use a
distinct deferred name for each independent decision.

A recording stub tests client calls. Use a real test worker for serialization,
history, cancellation, child lifetimes, and signals. A passing memory test
cannot detect a nondeterministic bundle.

## Replay and durability

**Temporal replay** reconstructs a run after a worker restart or cache eviction.
The bundle runs again and must issue commands compatible with the recorded
history. Keep network calls, filesystem access, and mutable process configuration
in activities. A worker can lose its connection after a payment succeeds but
before reporting completion. Give the payment provider a stable business key
so another activity attempt can safely repeat the request.

**Effect resume** starts another pass through the body in the same run. For
example, awaiting an unresolved durable deferred can suspend the workflow.
Completing it wakes the workflow. Initialize local accumulators inside the body
and expect code before the wait to execute again.

- Mailbox and update cursors restart at the beginning of their per-run logs.
  A mailbox `take` waits on a Temporal condition and can leave `poll(id)`
  returning `None` while the workflow waits for input.
- Ordinary Effect activities reuse completed results by name and attempt.
  Typed activities reuse completed exits by **activity name and call position
  for that name**. The payload is absent from the key.
- Suppose `echo("original")` completes before suspension. A new mailbox
  message changes the computed input to `"changed"` on resume. The first
  `echo("changed")` still returns `"original"`. A second call now schedules
  `echo("changed")`. Keep the order stable and put work for a new message
  in a new call position. See the [runtime tests](./test/TemporalWorkflowRuntime.e2e.test.ts).
- A typed activity rejection travels in a completed activity result. Handle it
  in Effect. A defect can trigger Temporal retries according to the policy.

**Continue-as-new** closes one run and starts another with the same workflow
ID, a new run ID, a fresh history, and the payload you supply. Carry forward
the business key, accumulated state, and any deduplication data you need.
State cells, deferred results, activity caches, and update responses start
fresh. Publish state again in the successor.

A mailbox message accepted by the old run can still be waiting when it
closes. The successor's mailbox starts empty. Coordinate producers before
rollover, drain and carry forward pending work, or use acknowledgements and
a durable producer log to resend unacknowledged items with stable message IDs.
A successful signal alone does not establish that the consumer processed it.

### Recovering a durable update

`TemporalWorkflowInteractions.executeUpdate` uses a signal and a result query.
It is separate from the SDK's native workflow update handles. Choose a stable
`requestId` before sending. Within one run, IDs are shared across channels.
Changing the channel or payload for an accepted ID yields `UpdateConflictError`.

`executeUpdate` selects the current run once at initiation unless you supply
`ExecuteUpdateOptions.runId`. The signal and every query target that run.
The timeout covers run lookup, RPCs, and polling.

1. Treat `UpdateTimeoutError` as an unknown outcome. Timing out does not
   revoke a sent request. Save the error's `requestId` and optional `runId`.
2. When the run ID is known, retry the same channel and payload with
   `{ requestId: error.requestId, runId: error.runId }`. The client queries
   before sending, so a retained, queryable closed run can return its recorded
   answer even after continue-as-new.
3. If lookup timed out before the client learned the run ID, or the old run
   closed without an answer, reconcile against your business records before
   resubmitting. A new call by workflow ID can reach a successor that has
   never seen this request. For cross-run deduplication, persist business
   operation IDs and outcomes outside the run or include them in the handoff.

By default, the engine follows the workflow result across runs. Set
`followRuns: false` to stop at the run boundary, including on fresh starts.
This option governs result waiting. It does not forward pending requests or
extend the lifetime of a run's deduplication log.

## Operations

Record the namespace, task queue, workflow tag, execution ID, Temporal workflow
ID, run ID, and worker build with each incident. The workflow ID is
`<workflowIdPrefix or workflow tag>/<executionId>`. Look up the specific run
when diagnosing a chain.

| Symptom                               | First checks                                                                                                     |
| ------------------------------------- | ---------------------------------------------------------------------------------------------------------------- |
| Start succeeds but nothing runs       | Check worker pollers in the same namespace and queue, bundle exports, and registered activity names              |
| Poll returns `None`                   | Describe the execution to distinguish an unknown ID from a running workflow. Check the prefix and digest version |
| Suspended for too long                | Inspect the expected deferred name and completion signal in history. Resume alone cannot supply a missing value  |
| Query fails after close               | Check retention and whether a worker can replay that bundle and decode the old payload                           |
| Activity keeps retrying               | Inspect the underlying failure, attempt count, timeouts, and external side effects before retrying manually      |
| Workflow tasks repeatedly fail replay | Restore a compatible worker for affected histories and replay them against the proposed fix before rollout       |

Monitor task queue backlog, schedule-to-start latency, workflow task failures,
activity retries, and history growth. Plan continuation before history gets
large. On shutdown, allow the scoped worker to drain. For business cancellation,
request cooperative interruption and check the final status and compensation
records. Forced termination can skip cleanup.

## Migration checklist

1. **Moving from memory.** Keep the workflow tag, schemas, and idempotency
   function stable. Split sandbox-safe definitions and handlers from worker
   I/O, register activities, then provide the Temporal engine on the client.
   Finish existing in-memory work or migrate its business state explicitly.
   Switching layers cannot import live fibers or establish a Temporal history.
2. **Preserve addresses.** Inventory active IDs before changing prefixes or
   Effect versions. For executions started on workflow 0.1.x, use
   `TemporalWorkflowProtocol.legacyExecutionId(workflow, payload)` with the
   original prefix for poll, signals, and interactions. Calling execute with
   the new digest can start duplicate work. For old parent histories, follow
   the [child ID migration instructions](./README.md#authoring-model)
   before enabling `legacyChildExecutionIds`. Separate incompatible cohorts
   when a single worker configuration cannot replay both.
3. **Keep history readable.** Preserve old schema decoders and activity names.
   Append branches to `TemporalVersioning.match` in chronological order with
   stable patch IDs. Supply `legacy` for pre-marker histories. Keep old paths
   while histories still need them. A patch cannot repair incompatible input
   decoding that happens before the branch.
4. **Rehearse the rollout.** Fetch representative histories by run ID and run
   `Worker.runReplayHistory({ workflowsPath }, history)` against the candidate
   bundle. Include suspended runs, old children, and each patch generation.
   The [versioning test](./test/TemporalVersioning.e2e.test.ts)
   checks a compatible upgrade and an incompatible timer removal. Also test
   fresh executions and old payloads. Replay alone cannot verify external effects.
5. **Deploy compatible clients and workers together.** Keep older workers
   available for histories that require them. Check that rollback code can
   replay histories written by the new build before routing work back to it.
   Preserve the reserved `__effect_workflow_*` protocol names.
