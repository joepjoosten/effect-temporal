import * as Effect from "effect/Effect"
import * as Schema from "effect/Schema"
import * as DurableDeferred from "effect/workflow/DurableDeferred"
import * as Workflow from "effect/workflow/Workflow"
import * as StateCell from "../src/TemporalStateCell.js"
import * as Runtime from "../src/TemporalWorkflowRuntime.js"
import { child, parent } from "./child-addressing-workflows.js"

export const a = DurableDeferred.make("a", { success: Schema.String })
export const b = DurableDeferred.make("b", { success: Schema.String })
export const passes = StateCell.make("passes", { value: Schema.Number })
export const waiter = Workflow.make("DeferredWaiter", {
  payload: { local: Schema.Boolean },
  success: Schema.String,
  idempotencyKey: ({ local }) => String(local)
})

const beginPass = (local: boolean) =>
  Effect.gen(function*() {
    const state = yield* Runtime.TemporalSandboxRun
    const pass = Number(state.stateCells.get(passes.name) ?? 0) + 1
    yield* StateCell.set(passes, pass)
    if (local && pass <= 2) {
      const token = yield* DurableDeferred.token(a)
      yield* DurableDeferred.succeed(a, { token, value: pass === 1 ? "first" : "duplicate" })
    }
    return pass
  })

export const DeferredWaiter = Runtime.makeWorkflow({
  workflow: waiter,
  execute: ({ local }: { local: boolean }) =>
    Effect.gen(function*() {
      const pass = yield* beginPass(local)
      const first = yield* DurableDeferred.await(a)
      const second = yield* DurableDeferred.await(b)
      return `${first}/${second}/${pass}`
    })
})

// On legacy replay only, a second completion triggers a third pass.
export const AddressingParent = Runtime.makeWorkflow({
  workflow: parent,
  execute: ({ id }: { id: string; discard: boolean }) =>
    Effect.gen(function*() {
      yield* child.execute({ id }, { discard: true })
      const pass = yield* beginPass(true)
      if (pass === 3) return yield* DurableDeferred.await(a)
      return yield* DurableDeferred.await(b)
    })
})
