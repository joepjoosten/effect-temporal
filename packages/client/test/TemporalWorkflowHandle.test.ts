import { describe, expect, it } from "@effect/vitest"
import type { Workflow, WorkflowHandle, WorkflowUpdateHandle } from "@temporalio/client"
import * as Effect from "effect/Effect"
import * as Schema from "effect/Schema"
import { TemporalClientError, TemporalValidationError } from "../src/TemporalError.js"
import * as TemporalWorkflowHandle from "../src/TemporalWorkflowHandle.js"

const makeUpdateHandle = (): WorkflowUpdateHandle<string> =>
  ({
    updateId: "update-1",
    workflowId: "workflow-1",
    workflowRunId: "run-1",
    result: async () => "updated"
  }) as WorkflowUpdateHandle<string>

const queryFailure = new Error("query failed")

const makeHandle = (): WorkflowHandle<Workflow> =>
  ({
    workflowId: "workflow-1",
    runId: "run-1",
    result: async () => "done",
    describe: async () => ({ workflowId: "workflow-1" }),
    fetchHistory: async () => ({ events: [] }),
    cancel: async () => ({}),
    terminate: async () => ({}),
    query: async (_definition: string) => {
      throw queryFailure
    },
    signal: async () => undefined,
    executeUpdate: async () => "updated",
    startUpdate: async () => makeUpdateHandle(),
    getUpdateHandle: () => makeUpdateHandle()
  }) as unknown as WorkflowHandle<Workflow>

const makeHandleWithResult = (result: unknown): WorkflowHandle<Workflow> =>
  ({
    ...makeHandle(),
    result: async () => result
  }) as unknown as WorkflowHandle<Workflow>

describe("TemporalWorkflowHandle", () => {
  it.effect("wraps successful handle promises", () =>
    Effect.gen(function*() {
      const handle = TemporalWorkflowHandle.fromUnsafe(makeHandle())
      const result = yield* handle.result
      const update = yield* handle.getUpdateHandle<string>("update-1").result

      expect(result).toBe("done")
      expect(update).toBe("updated")
    }))

  it.effect("validates handle results with Schema", () =>
    Effect.gen(function*() {
      const handle = TemporalWorkflowHandle.fromUnsafe(makeHandleWithResult("decoded"))
      const result = yield* handle.resultAs(Schema.String)

      expect(result).toBe("decoded")
    }))

  it.effect("maps invalid handle results into TemporalValidationError", () =>
    Effect.gen(function*() {
      const handle = TemporalWorkflowHandle.fromUnsafe(makeHandleWithResult(123))
      const error = yield* Effect.flip(handle.resultAs(Schema.String))

      expect(error).toBeInstanceOf(TemporalValidationError)
      expect(error.operation).toBe("WorkflowHandle.result")
      expect(error).toMatchObject({ direction: "output" })
      expect(error.cause).toBeInstanceOf(Schema.SchemaError)
    }))

  it.effect("maps rejected handle promises into TemporalClientError", () =>
    Effect.gen(function*() {
      const handle = TemporalWorkflowHandle.fromUnsafe(makeHandle())
      const error = yield* Effect.flip(handle.query("failing-query"))

      expect(error).toBeInstanceOf(TemporalClientError)
      expect(error.operation).toBe("WorkflowHandle.query")
      expect(error.cause).toBe(queryFailure)
    }))
})
