/**
 * @since 1.0.0
 */
import { ensureSandboxPolyfills, sandboxScheduler } from "./TemporalSandbox.js"

import { WorkflowExecutionAlreadyStartedError } from "@temporalio/common"
import {
  CancellationScope,
  condition,
  ContinueAsNew,
  defineQuery,
  defineSignal,
  executeChild,
  getExternalWorkflowHandle,
  patched,
  proxyActivities,
  proxyLocalActivities,
  setHandler,
  sleep,
  startChild,
  workflowInfo
} from "@temporalio/workflow"
import * as Cause from "effect/Cause"
import * as Duration from "effect/Duration"
import * as Effect from "effect/Effect"
import * as Exit from "effect/Exit"
import * as Fiber from "effect/Fiber"
import * as Option from "effect/Option"
import * as Schema from "effect/Schema"
import * as Activity from "effect/workflow/Activity"
import * as Workflow from "effect/workflow/Workflow"
import * as WorkflowEngine from "effect/workflow/WorkflowEngine"
import { releaseCancellationScope, trackCancellationScope } from "./internal/outboundCommand.js"
import { makeRuntimeState, TemporalSandboxRun, type TemporalWorkflowRuntimeState } from "./internal/runtimeState.js"
import type {
  CompleteDeferredSignal,
  MailboxSignal,
  ScheduleClockSignal,
  TemporalDeferredResult,
  TemporalStateCellResult,
  TemporalUpdateResult,
  TemporalWorkflowState,
  UpdateSignal
} from "./TemporalWorkflowProtocol.js"
import {
  completeDeferredSignalName,
  deferredResultQueryName,
  interruptSignalName,
  legacyExecutionId,
  mailboxSignalName,
  resumeSignalName,
  scheduleClockSignalName,
  stateCellQueryName,
  updateResultQueryName,
  updateSignalName,
  workflowIdFor,
  workflowStateQueryName
} from "./TemporalWorkflowProtocol.js"
import {
  decodeDeferredExit,
  decodeWorkflowFailure,
  encodeDeferredExit,
  encodeWorkflowFailure,
  wireCodecsFor
} from "./TemporalWorkflowWire.js"

export { memoizeOutboundCommand, releaseCancellationScope } from "./internal/outboundCommand.js"
export { makeRuntimeState, TemporalSandboxRun, type TemporalWorkflowRuntimeState } from "./internal/runtimeState.js"

/**
 * @since 1.0.0
 * @category Protocol
 */
export const workflowStateQuery = defineQuery<TemporalWorkflowState>(workflowStateQueryName)

/**
 * @since 1.0.0
 * @category Protocol
 */
export const deferredResultQuery = defineQuery<TemporalDeferredResult, [name: string]>(deferredResultQueryName)

/**
 * @since 1.0.0
 * @category Protocol
 */
export const interruptSignal = defineSignal(interruptSignalName)

/**
 * @since 1.0.0
 * @category Protocol
 */
export const resumeSignal = defineSignal(resumeSignalName)

/**
 * @since 1.0.0
 * @category Protocol
 */
export const completeDeferredSignal = defineSignal<[CompleteDeferredSignal]>(completeDeferredSignalName)

/**
 * @since 1.0.0
 * @category Protocol
 */
export const scheduleClockSignal = defineSignal<[ScheduleClockSignal]>(scheduleClockSignalName)

/**
 * @since 1.0.0
 * @category Protocol
 */
export const stateCellQuery = defineQuery<TemporalStateCellResult, [name: string]>(stateCellQueryName)

/**
 * @since 1.0.0
 * @category Protocol
 */
export const mailboxSignal = defineSignal<[MailboxSignal]>(mailboxSignalName)

/**
 * @since 1.0.0
 * @category Protocol
 */
export const updateSignal = defineSignal<[UpdateSignal]>(updateSignalName)

/**
 * @since 1.0.0
 * @category Protocol
 */
export const updateResultQuery = defineQuery<TemporalUpdateResult, [requestId: string]>(updateResultQueryName)

const completeDeferred = (state: TemporalWorkflowRuntimeState, name: string, exit: unknown): void => {
  if (state.deferreds.has(name) && patched("effect-temporal/first-deferred-completion-v1")) {
    return
  }
  state.deferreds.set(name, exit)
  if (!state.interrupted) {
    state.resumed = true
    state.status = "running"
  }
}

const scheduleRuntimeClock = (state: TemporalWorkflowRuntimeState, clock: ScheduleClockSignal): void => {
  if (state.clocks.has(clock.name)) {
    return
  }
  state.clocks.set(clock.name, clock)
  void CancellationScope.nonCancellable(() => sleep(clock.durationMs)).then(() => {
    completeDeferred(state, clock.deferredName ?? `DurableClock/${clock.name}`, encodeDeferredExit(Exit.void))
  })
}

/**
 * @since 1.0.0
 * @category Runtime
 */
export const installBaseHandlers = (
  state: TemporalWorkflowRuntimeState
): void => {
  setHandler(workflowStateQuery, () => ({
    executionId: state.executionId,
    status: state.status,
    result: state.result
  }))
  setHandler(deferredResultQuery, (name) => {
    const exit = state.deferreds.get(name)
    return exit === undefined
      ? { found: false }
      : { found: true, exit }
  })
  setHandler(interruptSignal, () => {
    state.interrupted = true
    state.resumed = false
    state.status = "suspended"
  })
  setHandler(resumeSignal, () => {
    state.interrupted = false
    state.resumed = true
    state.status = "running"
  })
  setHandler(completeDeferredSignal, ({ exit, name }) => {
    completeDeferred(state, name, exit)
  })
  setHandler(scheduleClockSignal, (clock) => {
    if (patched("effect-temporal/signal-clock-v1")) {
      scheduleRuntimeClock(state, clock)
    } else {
      state.clocks.set(clock.name, clock)
    }
  })
  setHandler(stateCellQuery, (name) => {
    const value = state.stateCells.get(name)
    return value === undefined
      ? { found: false }
      : { found: true, value }
  })
  setHandler(mailboxSignal, ({ name, payload }) => {
    let log = state.mailboxLogs.get(name)
    if (log === undefined) {
      log = []
      state.mailboxLogs.set(name, log)
    }
    log.push(payload)
  })
  setHandler(updateSignal, (request) => {
    if (state.updateRequests.has(request.requestId)) {
      return
    }
    state.updateRequests.set(request.requestId, request)
    let log = state.updateLogs.get(request.name)
    if (log === undefined) {
      log = []
      state.updateLogs.set(request.name, log)
    }
    log.push(request)
  })
  setHandler(updateResultQuery, (requestId) => {
    const exit = state.updateResults.get(requestId)
    return exit === undefined
      ? { found: false, request: state.updateRequests.get(requestId) }
      : { found: true, exit, request: state.updateRequests.get(requestId) }
  })
}

/**
 * @since 1.0.0
 * @category Runtime
 */
export const waitForResume = async (
  state: TemporalWorkflowRuntimeState
): Promise<void> => {
  await condition(() => state.resumed || state.interrupted)
  if (state.resumed) {
    state.resumed = false
  }
}

/**
 * @since 1.0.0
 * @category Models
 */
export interface TemporalActivityInvocation {
  readonly executionId: string
  readonly attempt: number
}

/**
 * @since 1.0.0
 * @category Models
 */
export type TemporalActivityProxy =
  | {
    readonly local?: false | undefined
    readonly options?: Parameters<typeof proxyActivities>[0] | undefined
  }
  | {
    readonly local: true
    readonly options?: Parameters<typeof proxyLocalActivities>[0] | undefined
  }

/**
 * @since 1.0.0
 * @category Models
 */
export interface TemporalWorkflowRuntimeOptions<
  Payload,
  Success,
  Error,
  R
> {
  readonly workflow: Workflow.Any & {
    readonly payloadSchema: { readonly Type: Payload }
    readonly successSchema: { readonly Type: Success }
    readonly errorSchema: { readonly Type: Error }
  }
  readonly execute: (
    payload: NoInfer<Payload>,
    executionId: string
  ) => Effect.Effect<NoInfer<Success>, NoInfer<Error>, R>
  /** Must match the client engine prefix when starting child workflows. */
  readonly workflowIdPrefix?: string | undefined
  /**
   * Replay child starts recorded before the child execution-id patch marker
   * under the pre-`effect@4.0.0-rc.118` execution id. Enable when upgrading
   * straight from `@effect-temporal/workflow` 0.1.x with parent workflows in
   * flight; leave unset if those histories were recorded on 0.2.0 or later.
   */
  readonly legacyChildExecutionIds?: boolean | undefined
  readonly activityProxy?: TemporalActivityProxy | undefined
  readonly provide?: ((<A, E, R2>(effect: Effect.Effect<A, E, R2>) => Effect.Effect<A, E, never>)) | undefined
}

const defaultActivityOptions = {
  startToCloseTimeout: "10 minutes"
} satisfies Parameters<typeof proxyActivities>[0]

const AnyOrVoid = Schema.Union([Schema.Any, Schema.Void])
const WorkflowResultSchema = Workflow.Result({
  success: AnyOrVoid,
  error: AnyOrVoid
})
const WorkflowResultCodec = Schema.toCodecJson(WorkflowResultSchema)
const encodeWorkflowResult = Schema.encodeUnknownSync(WorkflowResultCodec)
const decodeWorkflowResult = Schema.decodeUnknownSync(WorkflowResultCodec)

const executionIdFromWorkflowId = (
  workflowId: string
): string => {
  const index = workflowId.lastIndexOf("/")
  return index === -1 ? workflowId : workflowId.slice(index + 1)
}

const unsupported = (message: string): Effect.Effect<never, never> => Effect.die(new Error(message))

const isWorkflowExecutionAlreadyStartedError = (u: unknown): u is WorkflowExecutionAlreadyStartedError =>
  u instanceof WorkflowExecutionAlreadyStartedError

const findContinueAsNew = (cause: Cause.Cause<unknown>): ContinueAsNew | undefined => {
  for (const reason of cause.reasons) {
    if (Cause.isDieReason(reason) && reason.defect instanceof ContinueAsNew) {
      return reason.defect
    }
  }
  return undefined
}

const makeActivityCaller = (
  activityProxy: TemporalActivityProxy | undefined
): Record<string, (input: TemporalActivityInvocation) => Promise<Workflow.ResultEncoded<unknown, unknown>>> =>
  activityProxy?.local === true
    ? proxyLocalActivities<
      Record<string, (input: TemporalActivityInvocation) => Promise<Workflow.ResultEncoded<unknown, unknown>>>
    >(
      activityProxy.options ?? defaultActivityOptions
    )
    : proxyActivities<
      Record<string, (input: TemporalActivityInvocation) => Promise<Workflow.ResultEncoded<unknown, unknown>>>
    >(
      activityProxy?.options ?? defaultActivityOptions
    )

const makeRuntimeEngine = (
  state: TemporalWorkflowRuntimeState,
  activityCaller: Record<
    string,
    (input: TemporalActivityInvocation) => Promise<Workflow.ResultEncoded<unknown, unknown>>
  >,
  workflowName: string,
  legacyChildExecutionIds: boolean
): WorkflowEngine.WorkflowEngine["Service"] => {
  // Share the in-flight acknowledgement as well as a completed start. Populate
  // the cache during legacy replay so the first live pass also sees old starts.
  const discardedStarts = new Map<string, Promise<void>>()
  const startDiscarded = (workflow: Workflow.Any, workflowId: string, payload: unknown, detached: boolean) => {
    const current = patched("effect-temporal/discarded-child-start-v1")
    const cached = discardedStarts.get(workflowId)
    if (current && cached !== undefined) return cached
    const started = startChild(workflow._tag, {
      workflowId,
      ...(current && detached ? { parentClosePolicy: "ABANDON" as const } : {}),
      args: [wireCodecsFor(workflow).encodePayload(payload)]
    }).then(() => undefined, (cause) => {
      if (!isWorkflowExecutionAlreadyStartedError(cause)) throw cause
    })
    discardedStarts.set(workflowId, started)
    return started
  }

  // Effect changed the execution-id digest in 4.0.0-rc.118. Runs recorded
  // from here on carry a patch marker; a history without it used either the
  // old digest (0.1.x) or the new one (0.2.0, 0.3.0), which the history alone
  // cannot tell apart, so `legacyChildExecutionIds` picks the old one.
  const childWorkflowId = (workflow: Workflow.Any, options: any): Effect.Effect<string> =>
    Effect.suspend(() => {
      const prefixed = patched("effect-temporal/child-workflow-ids-v1")
      const current = patched("effect-temporal/child-execution-ids-v2")
      const known = state.childExecutionIds.get(options.executionId)
      const executionId = known !== undefined
        ? Effect.succeed(known)
        : current || !legacyChildExecutionIds
        ? Effect.succeed(options.executionId as string)
        : legacyExecutionId(workflow, options.payload)
      return Effect.map(executionId, (executionId) => {
        state.childExecutionIds.set(options.executionId, executionId)
        return prefixed ? workflowIdFor(workflow._tag, executionId, state.workflowIdPrefix) : executionId
      })
    })
  const isLocal = (name: string, executionId: string): boolean =>
    (name === workflowName && executionId === state.executionId)
    || !patched("effect-temporal/target-workflow-routing-v1")
  const signalTarget = (name: string, executionId: string, signal: string, ...args: Array<unknown>) =>
    Effect.promise(() =>
      getExternalWorkflowHandle(
        workflowIdFor(name, executionId, state.workflowIdPrefix)
      ).signal(signal, ...args)
    )
  const control = (signal: string, change: () => void) => (workflow: Workflow.Any, executionId: string) =>
    Effect.suspend(() =>
      isLocal(workflow._tag, executionId)
        ? Effect.sync(change)
        : signalTarget(workflow._tag, executionId, signal)
    )
  return WorkflowEngine.makeUnsafe({
    register: () => unsupported("Workflow registration is not available inside a Temporal workflow runtime"),
    execute: (workflow: Workflow.Any, options: any) =>
      options.discard
        ? childWorkflowId(workflow, options).pipe(
          Effect.flatMap((workflowId) =>
            Effect.promise(() => startDiscarded(workflow, workflowId, options.payload, options.detached === true))
          )
        ) as any
        : Effect.suspend(() => {
          const cached = state.childResults.get(options.executionId)
          if (cached !== undefined) {
            return Effect.succeed(cached)
          }
          return childWorkflowId(workflow, options).pipe(
            Effect.flatMap((workflowId) =>
              Effect.tryPromise(() =>
                executeChild(workflow._tag, {
                  workflowId,
                  args: [wireCodecsFor(workflow).encodePayload(options.payload)]
                })
              )
            ),
            Effect.match({
              onFailure: ({ cause }) =>
                decodeWorkflowFailure(workflow, cause)
                  ?? new Workflow.Complete({ exit: Exit.die(cause) }),
              onSuccess: (value) =>
                new Workflow.Complete({
                  exit: Exit.succeed(wireCodecsFor(workflow).decodeSuccess(value))
                })
            }),
            Effect.tap((result) =>
              Effect.sync(() => {
                state.childResults.set(options.executionId, result)
              })
            )
          )
        }) as any,
    poll: () => unsupported("Workflow polling is not available inside a Temporal workflow runtime"),
    interrupt: control(interruptSignalName, () => {
      state.interrupted = true
      state.resumed = false
      state.status = "suspended"
    }),
    interruptUnsafe: control(interruptSignalName, () => {
      state.interrupted = true
      state.resumed = false
      state.status = "suspended"
    }),
    resume: control(resumeSignalName, () => {
      state.interrupted = false
      state.resumed = true
      state.status = "running"
    }),
    activityExecute: Effect.fnUntraced(function*(activity, attempt) {
      const invoke = activityCaller[activity.name]
      if (invoke === undefined) {
        return yield* unsupported(`Temporal activity "${activity.name}" is not registered on the worker`)
      }
      // Memoize completed results so a resumed run does not re-schedule
      // activities that already finished in an earlier pass of the body.
      const memoKey = `${activity.name}/${attempt}`
      const cached = state.activityResults.get(memoKey)
      if (cached !== undefined) {
        return decodeWorkflowResult(cached) as Workflow.Result<unknown, unknown>
      }
      const instance = yield* WorkflowEngine.WorkflowInstance
      // Each call gets its own cancellation scope so an interrupt or a
      // Temporal cancellation can cancel the scheduled activity itself. The
      // parent is the non-cancellable run scope: compensation activities
      // scheduled after a cancellation must still be able to run.
      const scope = trackCancellationScope(state)
      const encoded = yield* Effect.tryPromise(() =>
        scope.run(() =>
          invoke({
            executionId: instance.executionId,
            attempt
          })
        )
      ).pipe(
        Effect.catch(({ cause }) => Effect.die(new Error(`Temporal activity "${activity.name}" failed`, { cause }))),
        Effect.onExit((exit) => Effect.sync(() => releaseCancellationScope(state, scope, exit)))
      )
      const result = decodeWorkflowResult(encoded) as Workflow.Result<unknown, unknown>
      if (result._tag === "Complete") {
        state.activityResults.set(memoKey, encoded)
      }
      return result
    }),
    deferredResult: (deferred) =>
      Effect.sync(() => {
        const exit = state.deferreds.get(deferred.name)
        return exit === undefined ? Option.none() : Option.some(decodeDeferredExit(exit))
      }),
    deferredDone: ({ deferredName, executionId, exit, workflowName }) =>
      Effect.suspend(() => {
        if (!isLocal(workflowName, executionId)) {
          return signalTarget(
            workflowName,
            executionId,
            completeDeferredSignalName,
            {
              name: deferredName,
              exit: encodeDeferredExit(exit)
            } satisfies CompleteDeferredSignal
          )
        }
        return Effect.sync(() => {
          completeDeferred(state, deferredName, encodeDeferredExit(exit))
        })
      }),
    scheduleClock: (workflow, options) =>
      Effect.suspend(() => {
        const clock = {
          name: options.clock.name,
          durationMs: Duration.toMillis(options.clock.duration),
          deferredName: options.clock.deferred.name
        } satisfies ScheduleClockSignal
        return isLocal(workflow._tag, options.executionId)
          ? Effect.sync(() => scheduleRuntimeClock(state, clock))
          : signalTarget(workflow._tag, options.executionId, scheduleClockSignalName, clock)
      })
  })
}

/**
 * @since 1.0.0
 * @category Constructors
 */
export const makeWorkflow = <Payload, Success, Error, R>(
  options: TemporalWorkflowRuntimeOptions<Payload, Success, Error, R>
): (payload: Payload) => Promise<Success> => {
  const activityCaller = makeActivityCaller(options.activityProxy)

  return async (payload) => {
    ensureSandboxPolyfills()
    const codecs = wireCodecsFor(options.workflow)
    const executionId = executionIdFromWorkflowId(workflowInfo().workflowId)
    const state = makeRuntimeState(executionId, options.workflowIdPrefix)
    installBaseHandlers(state)
    const decodedPayload = codecs.decodePayload(payload) as Payload

    // The run executes inside a non-cancellable scope so a Temporal
    // cancellation is observed by the Effect runtime (finalizers and
    // compensation run) instead of tearing down awaited commands directly.
    return CancellationScope.nonCancellable(async () => {
      state.runScope = CancellationScope.current()
      let cancelledFailure: unknown
      let activeInstance: WorkflowEngine.WorkflowInstance["Service"] | undefined
      let activeFiber: Fiber.Fiber<Workflow.Result<Success, Error>, never> | undefined

      const onInterrupted = (): void => {
        if (activeInstance !== undefined) {
          activeInstance.interrupted = true
          activeInstance.suspended = false
        }
        for (const scope of state.inFlight) {
          scope.cancel()
        }
        activeFiber?.interruptUnsafe()
      }

      void CancellationScope.current().cancelRequested.catch((failure) => {
        cancelledFailure = failure
        state.interrupted = true
        state.resumed = false
        state.status = "suspended"
        onInterrupted()
      })
      void condition(() => state.interrupted).then(onInterrupted)

      const engine = makeRuntimeEngine(
        state,
        activityCaller,
        options.workflow._tag,
        options.legacyChildExecutionIds === true
      )
      while (true) {
        // Each pass of the body replays consumed mailbox messages, update
        // requests, and typed-activity calls from the start of their logs.
        state.mailboxCursors.clear()
        state.updateCursors.clear()
        state.typedActivitySeq.clear()
        state.outboundSeq.clear()
        const instance = WorkflowEngine.WorkflowInstance.initial(options.workflow, executionId)
        instance.interrupted = state.interrupted
        activeInstance = instance
        const base = options.execute(decodedPayload, executionId).pipe(
          Effect.onExit(() => {
            if (!state.interrupted) {
              return Effect.void
            }
            instance.interrupted = true
            instance.suspended = false
            return Effect.withFiber((fiber) => Effect.interruptible(Fiber.interrupt(fiber)))
          }),
          Workflow.intoResult,
          Effect.provideService(WorkflowEngine.WorkflowEngine, engine),
          Effect.provideService(WorkflowEngine.WorkflowInstance, instance),
          Effect.provideService(TemporalSandboxRun, state)
        )
        const program = options.provide === undefined ? base : options.provide(base)
        const fiber = Effect.runFork(
          program as Effect.Effect<Workflow.Result<Success, Error>, never, never>,
          { scheduler: sandboxScheduler }
        )
        activeFiber = fiber
        const exit = await new Promise<Exit.Exit<Workflow.Result<Success, Error>, never>>((resolve) =>
          fiber.addObserver(resolve)
        )
        activeFiber = undefined
        activeInstance = undefined

        const result: Workflow.Result<Success, Error> = Exit.isSuccess(exit)
          ? exit.value
          : new Workflow.Complete({ exit: Exit.failCause(exit.cause) }) as Workflow.Result<Success, Error>

        if (result._tag === "Complete") {
          if (result.exit._tag === "Failure") {
            // A continue-as-new marker is not a completion: let it escape
            // untouched so Temporal continues the run chain.
            const marker = findContinueAsNew(result.exit.cause)
            if (marker !== undefined) {
              throw marker
            }
          }
          state.status = "completed"
          state.result = codecs.encodeResult(result)
          if (cancelledFailure === undefined && result.exit._tag === "Success") {
            return codecs.encodeSuccess(result.exit.value) as Success
          }
          if (cancelledFailure !== undefined) {
            throw cancelledFailure
          }
          throw encodeWorkflowFailure(options.workflow, result, (result.exit as Exit.Failure<Success, Error>).cause)
        }

        state.status = "suspended"
        state.result = codecs.encodeResult(result)
        await waitForResume(state)
        state.result = undefined
        if (!state.interrupted) {
          state.status = "running"
        }
      }
    })
  }
}

/**
 * @since 1.0.0
 * @category Constructors
 */
export const makeActivities = (
  workflow: Workflow.Any,
  activities: ReadonlyArray<Activity.Any>,
  options?: {
    readonly provide?: ((<A, E, R>(effect: Effect.Effect<A, E, R>) => Effect.Effect<A, E, never>)) | undefined
  } | undefined
): Record<string, (input: TemporalActivityInvocation) => Promise<Workflow.ResultEncoded<unknown, unknown>>> =>
  Object.fromEntries(
    activities.map((activity) => [
      activity.name,
      async ({ attempt, executionId }: TemporalActivityInvocation) => {
        const instance = WorkflowEngine.WorkflowInstance.initial(workflow, executionId)
        const base = activity.executeEncoded.pipe(
          Workflow.intoResult,
          Effect.provideService(WorkflowEngine.WorkflowInstance, instance),
          Effect.provideService(Activity.CurrentAttempt, attempt)
        )
        const program = options?.provide === undefined ? base : options.provide(base)
        return encodeWorkflowResult(
          await Effect.runPromise(program as Effect.Effect<Workflow.Result<any, any>, never, never>)
        ) as unknown as Workflow.ResultEncoded<unknown, unknown>
      }
    ])
  )
