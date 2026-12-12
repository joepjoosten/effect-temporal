import * as Context from "effect/Context"
import * as Effect from "effect/Effect"
import * as Schema from "effect/Schema"
import * as Workflow from "effect/workflow/Workflow"
import { expectTypeOf } from "vitest"
import * as Typed from "../src/TemporalTypedActivity.js"
import { makeWorkflow } from "../src/TemporalWorkflowRuntime.js"

// Compile only. Calling the workflow entry point requires a Temporal isolate.
export const checkRuntimeTypes = () => {
  const workflow = Workflow.make("TypedWorkflow", {
    payload: { id: Schema.String },
    success: Schema.Number,
    error: Schema.Literal("missing"),
    idempotencyKey: ({ id }) => id
  })

  const run = makeWorkflow({ workflow, execute: ({ id }) => Effect.succeed(id.length) })
  const result: Promise<number> = run({ id: "ok" })
  void result
  // @ts-expect-error the workflow entry point requires the declared payload
  run({ id: 123 })
  // @ts-expect-error a handler cannot require a different payload
  makeWorkflow({ workflow, execute: (_: { id: number }) => Effect.succeed(1) })
  // @ts-expect-error the handler must return a number
  makeWorkflow({ workflow, execute: () => Effect.succeed("wrong") })
  const wrongFailure = { workflow, execute: () => Effect.fail("other" as const) }
  type Options = Parameters<typeof makeWorkflow<typeof workflow.payloadSchema.Type, number, "missing", never>>[0]
  expectTypeOf(wrongFailure).not.toExtend<Options>()

  const activity = Typed.make("Lookup", { payload: Schema.String, success: Schema.Number })
  class Lookup extends Context.Service<Lookup, number>()("Lookup") {}
  class Offset extends Context.Service<Offset, number>()("Offset") {}
  const lookup = Typed.handle(activity, () => Effect.service(Lookup))
  const offset = Typed.handle(activity, () => Effect.service(Offset))
  const length = Typed.handle(activity, (id) => Effect.succeed(id.length))
  Typed.implement([length])
  Typed.implement([length, lookup], { provide: (effect) => Effect.provideService(effect, Lookup, 1) })
  // @ts-expect-error Lookup is required even in a mixed collection
  Typed.implement([length, lookup])
  // @ts-expect-error an empty options object does not provide Lookup
  Typed.implement([lookup], {})
  const onlyLookup = {
    provide: <A, E>(effect: Effect.Effect<A, E, Lookup | Offset>) => Effect.provideService(effect, Lookup, 1)
  }
  type BothServices = Parameters<typeof Typed.implement<[Lookup, Offset]>>[1]
  expectTypeOf(onlyLookup).not.toExtend<BothServices>()
  Typed.implement([lookup, offset], {
    provide: (effect) => effect.pipe(Effect.provideService(Lookup, 1), Effect.provideService(Offset, 2))
  })
}
