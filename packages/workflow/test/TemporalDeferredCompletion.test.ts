import { makeWorkflowTestHarness } from "@effect-temporal/testing/TemporalWorkflowHarness"
import { describe, expect, it } from "@effect/vitest"
import { Worker } from "@temporalio/worker"
import * as Effect from "effect/Effect"
import * as Option from "effect/Option"
import * as DurableDeferred from "effect/workflow/DurableDeferred"
import { fileURLToPath } from "node:url"
import * as Interactions from "../src/TemporalWorkflowInteractions.js"
import { workflowIdFor } from "../src/TemporalWorkflowProtocol.js"
import { a, b, passes, waiter } from "./deferred-completion-workflows.js"

const workflowsPath = fileURLToPath(new URL("./deferred-completion-workflows.ts", import.meta.url))

describe("deferred completion", () => {
  it.each([false, true])("ignores duplicate values and wakes (local=%s)", async (local) => {
    const history = await Effect.runPromise(Effect.scoped(Effect.gen(function*() {
      const harness = yield* makeWorkflowTestHarness({ workflowsPath })
      return yield* harness.provide(Effect.gen(function*() {
        const payload = { local }
        const executionId = yield* waiter.execute(payload, { discard: true })
        const target = { workflow: waiter, executionId }
        const read = Interactions.readStateCell(passes, target)
        if (!local) {
          expect(yield* read).toEqual(Option.some(1))
          const token = DurableDeferred.tokenFromExecutionId(a, target)
          yield* DurableDeferred.succeed(a, { token, value: "first" })
          expect(yield* read).toEqual(Option.some(2))
          yield* DurableDeferred.succeed(a, { token, value: "duplicate" })
        }
        expect(yield* read).toEqual(Option.some(2))
        yield* DurableDeferred.succeed(b, { token: DurableDeferred.tokenFromExecutionId(b, target), value: "last" })
        expect(yield* waiter.execute(payload)).toBe("first/last/3")
        return yield* harness.client.getHandle(workflowIdFor(waiter._tag, executionId)).fetchHistory
      }))
    })))
    await expect(Worker.runReplayHistory({ workflowsPath }, history)).resolves.toBeUndefined()
  }, 120_000)
})
