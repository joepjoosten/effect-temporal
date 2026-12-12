import { CancellationScope, patched } from "@temporalio/workflow"
import * as Cause from "effect/Cause"
import * as Exit from "effect/Exit"
import type { TemporalWorkflowRuntimeState } from "./runtimeState.js"

export const trackCancellationScope = (state: TemporalWorkflowRuntimeState): CancellationScope => {
  const scope = new CancellationScope(
    state.runScope === undefined ? undefined : { cancellable: true, parent: state.runScope }
  )
  state.inFlight.add(scope)
  return scope
}

/**
 * Reuses an outbound command at the same position across suspended passes.
 * Both successful and failing outcomes are retained: explicit retries advance
 * the sequence and remain new commands. Pending promises are shared too.
 *
 * @since 1.0.0
 * @category Runtime
 */
export const memoizeOutboundCommand = <A>(
  state: TemporalWorkflowRuntimeState,
  key: string,
  run: () => Promise<A>
): Promise<A> => {
  const legacy = !patched("effect-temporal/outbound-command-cache-v1")
  const sequence = state.outboundSeq.get(key) ?? 0
  state.outboundSeq.set(key, sequence + 1)
  const memoKey = JSON.stringify([key, sequence])
  let result = state.outboundCalls.get(memoKey)
  if (legacy || result === undefined) {
    result = run()
    state.outboundCalls.set(memoKey, result)
  }
  return result as Promise<A>
}

/**
 * Propagates Effect fiber interruption to a scheduled Temporal command before
 * removing its scope from root-cancellation tracking.
 *
 * @since 1.0.0
 * @category Runtime
 */
export const releaseCancellationScope = (
  state: TemporalWorkflowRuntimeState,
  scope: CancellationScope,
  exit: Exit.Exit<unknown, unknown>
): void => {
  if (Exit.isFailure(exit) && Cause.hasInterrupts(exit.cause) && patched("effect-temporal/fiber-cancellation-v1")) {
    scope.cancel()
  }
  state.inFlight.delete(scope)
}
