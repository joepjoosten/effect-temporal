import type { CancellationScope } from "@temporalio/workflow"
import * as Context from "effect/Context"
import type * as Workflow from "effect/workflow/Workflow"
import type { ScheduleClockSignal, TemporalWorkflowState, UpdateSignal } from "../TemporalWorkflowProtocol.js"

/**
 * @since 1.0.0
 * @category Models
 */
export interface TemporalWorkflowRuntimeState {
  readonly executionId: string
  readonly workflowIdPrefix?: string | undefined
  status: TemporalWorkflowState["status"]
  interrupted: boolean
  resumed: boolean
  result: TemporalWorkflowState["result"]
  readonly deferreds: Map<string, unknown>
  readonly clocks: Map<string, ScheduleClockSignal>
  readonly activityResults: Map<string, Workflow.ResultEncoded<unknown, unknown>>
  readonly inFlight: Set<CancellationScope>
  readonly stateCells: Map<string, unknown>
  /**
   * Append-only log of received mailbox messages per mailbox name; consumed
   * positions are tracked separately in `mailboxCursors` so a resumed pass of
   * the workflow body replays takes deterministically.
   */
  readonly mailboxLogs: Map<string, Array<unknown>>
  readonly mailboxCursors: Map<string, number>
  /**
   * Append-only log of received update requests per update name, consumed
   * through `updateCursors` like mailbox messages; responses are recorded per
   * request id and served by the update-result query.
   */
  readonly updateLogs: Map<string, Array<UpdateSignal>>
  readonly updateCursors: Map<string, number>
  readonly updateRequests: Map<string, UpdateSignal>
  readonly updateResults: Map<string, unknown>
  /**
   * Completed child-workflow results keyed by child execution id, so a
   * resumed pass of the body does not start a duplicate child run.
   */
  readonly childResults: Map<string, Workflow.Result<unknown, unknown>>
  /**
   * The execution id each child was first started under, keyed by its current
   * execution id, so every pass of the body addresses the same child run.
   */
  readonly childExecutionIds: Map<string, string>
  /**
   * Memoized typed-activity exits keyed by activity name and per-pass call
   * sequence; `typedActivitySeq` resets each pass so calls replay in order.
   */
  readonly typedActivityResults: Map<string, unknown>
  readonly typedActivitySeq: Map<string, number>
  readonly outboundCalls: Map<string, Promise<unknown>>
  readonly outboundSeq: Map<string, number>
  runScope?: CancellationScope | undefined
}

/**
 * Service exposing the per-run runtime state to workflow-side primitives
 * (state cells, mailboxes, updates). Provided automatically by
 * `makeWorkflow`; only available inside a Temporal workflow run.
 *
 * @since 1.0.0
 * @category Tags
 */
export const TemporalSandboxRun = Context.Service<
  TemporalSandboxRun,
  TemporalWorkflowRuntimeState
>("@effect-temporal/workflow/TemporalSandboxRun")

/**
 * @since 1.0.0
 * @category Models
 */
export type TemporalSandboxRun = TemporalWorkflowRuntimeState

/**
 * @since 1.0.0
 * @category Constructors
 */
export const makeRuntimeState = (
  executionId: string,
  workflowIdPrefix?: string
): TemporalWorkflowRuntimeState => ({
  executionId,
  workflowIdPrefix,
  status: "running",
  interrupted: false,
  resumed: false,
  result: undefined,
  deferreds: new Map(),
  clocks: new Map(),
  activityResults: new Map(),
  inFlight: new Set(),
  stateCells: new Map(),
  mailboxLogs: new Map(),
  mailboxCursors: new Map(),
  updateLogs: new Map(),
  updateCursors: new Map(),
  updateRequests: new Map(),
  updateResults: new Map(),
  childResults: new Map(),
  childExecutionIds: new Map(),
  typedActivityResults: new Map(),
  typedActivitySeq: new Map(),
  outboundCalls: new Map(),
  outboundSeq: new Map()
})
