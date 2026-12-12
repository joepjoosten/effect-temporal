import * as TemporalTesting from "@effect-temporal/testing"
import { describe, expect, it } from "@effect/vitest"
import * as Effect from "effect/Effect"
import * as Exit from "effect/Exit"
import * as Layer from "effect/Layer"
import * as Option from "effect/Option"
import * as Schedule from "effect/Schedule"
import * as DurableDeferred from "effect/workflow/DurableDeferred"
import * as WorkflowEngine from "effect/workflow/WorkflowEngine"
import { fileURLToPath } from "node:url"
import {
  approvalHandler,
  approvalWorkflow,
  failingHandler,
  failingWorkflow,
  managerApproval,
  OrderRejected
} from "./TemporalWorkflowRuntime.e2e-workflows.js"

const workflowsPath = fileURLToPath(new URL("./TemporalWorkflowRuntime.e2e-workflows.ts", import.meta.url))

const awaitStatus = (id: string, status: "Suspended" | "Complete") =>
  approvalWorkflow.poll(id).pipe(
    Effect.repeat({
      schedule: Schedule.spaced(50),
      until: (result) => Option.isSome(result) && result.value._tag === status
    }),
    Effect.timeout("15 seconds"),
    Effect.map(Option.getOrThrow)
  )

// Only the provider changes. Both engines run the same definitions, handlers and client program.
const contract = Effect.gen(function*() {
  const payload = { orderId: "contract-order" }
  const id = yield* approvalWorkflow.executionId(payload)
  expect(yield* approvalWorkflow.poll(id)).toEqual(Option.none())
  expect(yield* approvalWorkflow.execute(payload, { discard: true })).toBe(id)
  yield* awaitStatus(id, "Suspended")

  const token = yield* DurableDeferred.tokenFromPayload(managerApproval, { workflow: approvalWorkflow, payload })
  yield* DurableDeferred.succeed(managerApproval, { token, value: { approverId: "alice" } })
  const completed = yield* awaitStatus(id, "Complete")
  const expected = "contract-order:approved-by:alice"
  expect(completed).toMatchObject({ _tag: "Complete", exit: Exit.succeed(expected) })
  // A fresh run would suspend again waiting for an approval.
  expect(yield* approvalWorkflow.execute(payload)).toBe(expected)

  const rejection = { reason: "declined" }
  const error = yield* Effect.flip(failingWorkflow.execute(rejection))
  expect(error).toBeInstanceOf(OrderRejected)
  expect(error).toMatchObject({ reason: "declined", code: 42 })
  const failed = Option.getOrThrow(yield* failingWorkflow.poll(yield* failingWorkflow.executionId(rejection)))
  expect(failed._tag).toBe("Complete")
  if (failed._tag === "Complete") {
    const polled = yield* Effect.flip(failed.exit)
    expect(polled).toBeInstanceOf(OrderRejected)
    expect(polled).toEqual(error)
  }
})

describe("WorkflowEngine contract", () => {
  it("runs on Effect's in-memory engine", () =>
    Effect.runPromise(contract.pipe(
      Effect.provide(
        Layer.mergeAll(approvalWorkflow.toLayer(approvalHandler), failingWorkflow.toLayer(failingHandler)).pipe(
          Layer.provideMerge(WorkflowEngine.layerMemory)
        )
      )
    )), 30_000)

  it("runs on Temporal", () =>
    Effect.runPromise(Effect.scoped(Effect.gen(function*() {
      const harness = yield* TemporalTesting.makeWorkflowTestHarness({ workflowsPath })
      yield* harness.provide(contract)
    }))), 120_000)
})
