import { WorkflowExecutionAlreadyStartedError } from "@temporalio/common"
import { patched, startChild } from "@temporalio/workflow"
import * as Effect from "effect/Effect"
import { workflowIdFor } from "../src/TemporalWorkflowProtocol.js"
import { child } from "./child-addressing-workflows.js"

// The original start, the first completion wake, then the duplicate wake.
// Each pass issued a start, even if the previous child was still running.
export const AddressingParent = async (payload: { id: string }) => {
  const executionId = await Effect.runPromise(child.executionId(payload))
  for (let pass = 1; pass <= 3; pass++) {
    patched("effect-temporal/child-workflow-ids-v1")
    patched("effect-temporal/child-execution-ids-v2")
    try {
      await startChild(child._tag, {
        workflowId: workflowIdFor(child._tag, executionId),
        args: [{ id: payload.id }]
      })
    } catch (cause) {
      if (!(cause instanceof WorkflowExecutionAlreadyStartedError)) throw cause
    }
  }
  return "duplicate"
}

export const AddressableChild = async (): Promise<string> => "done"
