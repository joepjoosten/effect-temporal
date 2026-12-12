import * as Effect from "effect/Effect"
import * as Option from "effect/Option"
import * as Schema from "effect/Schema"
import * as Activity from "effect/workflow/Activity"
import * as DurableDeferred from "effect/workflow/DurableDeferred"
import * as Workflow from "effect/workflow/Workflow"
import * as TemporalContinueAsNew from "../src/TemporalContinueAsNew.js"
import * as TemporalDurableMailbox from "../src/TemporalDurableMailbox.js"
import * as TemporalDurableUpdate from "../src/TemporalDurableUpdate.js"
import * as TemporalStateCell from "../src/TemporalStateCell.js"
import * as TemporalTypedActivity from "../src/TemporalTypedActivity.js"
import * as TemporalWorkflowRuntime from "../src/TemporalWorkflowRuntime.js"

export class OrderRejected extends Schema.TaggedError<OrderRejected>()("OrderRejected", {
  reason: Schema.String,
  code: Schema.Number
}) {}

export const appendActivity = Activity.make({
  name: "appendActivity",
  success: Schema.String,
  execute: Effect.succeed("activity-result")
})

export const childWorkflow = Workflow.make("RuntimeE2EChildWorkflow", {
  payload: {
    name: Schema.String
  },
  success: Schema.String,
  idempotencyKey: ({ name }) => name
})

export const runtimeWorkflow = Workflow.make("RuntimeE2EWorkflow", {
  payload: {
    message: Schema.String
  },
  success: Schema.String,
  idempotencyKey: ({ message }) => message
})

export const RuntimeE2EChildWorkflow = TemporalWorkflowRuntime.makeWorkflow({
  workflow: childWorkflow,
  execute: (payload: { readonly name: string }) => Effect.succeed(`child-${payload.name}`)
})

export const RuntimeE2EWorkflow = TemporalWorkflowRuntime.makeWorkflow({
  workflow: runtimeWorkflow,
  execute: (payload: { readonly message: string }) =>
    Effect.gen(function*() {
      // Force many fiber scheduler yields; with the sandbox scheduler none of
      // these may create Temporal timers in workflow history.
      for (let i = 0; i < 25; i++) {
        yield* Effect.yieldNow
      }
      const activityResult = yield* appendActivity
      const childResult = yield* childWorkflow.execute({ name: payload.message })
      return `${payload.message}:${activityResult}:${childResult}`
    })
})

export const failingWorkflow = Workflow.make("RuntimeE2EFailingWorkflow", {
  payload: {
    reason: Schema.String
  },
  success: Schema.String,
  error: OrderRejected,
  idempotencyKey: ({ reason }) => reason
})

export const failingHandler = (payload: { readonly reason: string }) =>
  Effect.fail(new OrderRejected({ reason: payload.reason, code: 42 }))

export const RuntimeE2EFailingWorkflow = TemporalWorkflowRuntime.makeWorkflow({
  workflow: failingWorkflow,
  execute: failingHandler
})

export const managerApproval = DurableDeferred.make("manager-approval", {
  success: Schema.Struct({ approverId: Schema.String })
})

export const approvalWorkflow = Workflow.make("RuntimeE2EApprovalWorkflow", {
  payload: {
    orderId: Schema.String
  },
  success: Schema.String,
  idempotencyKey: ({ orderId }) => orderId
})

export const approvalHandler = (payload: { readonly orderId: string }) =>
  Effect.gen(function*() {
    const approval = yield* DurableDeferred.await(managerApproval)
    return `${payload.orderId}:approved-by:${approval.approverId}`
  })

export const RuntimeE2EApprovalWorkflow = TemporalWorkflowRuntime.makeWorkflow({
  workflow: approvalWorkflow,
  execute: approvalHandler
})

// Observed from the test process: reserve/release run as worker-side
// activities in the same Node process as the test.
export const compensationLog: Array<string> = []

export const reserveActivity = Activity.make({
  name: "reserveActivity",
  success: Schema.String,
  execute: Effect.sync(() => {
    compensationLog.push("reserve")
    return "reservation-1"
  })
})

export const releaseActivity = Activity.make({
  name: "releaseActivity",
  execute: Effect.sync(() => {
    compensationLog.push("release")
  })
})

export const neverApproval = DurableDeferred.make("never-approval", {
  success: Schema.String
})

export const compensationWorkflow = Workflow.make("RuntimeE2ECompensationWorkflow", {
  payload: {
    orderId: Schema.String
  },
  success: Schema.String,
  idempotencyKey: ({ orderId }) => orderId
})

export const RuntimeE2ECompensationWorkflow = TemporalWorkflowRuntime.makeWorkflow({
  workflow: compensationWorkflow,
  execute: (payload: { readonly orderId: string }) =>
    Effect.gen(function*() {
      const reservation = yield* compensationWorkflow.withCompensation(
        reserveActivity,
        () => releaseActivity
      )
      const approval = yield* DurableDeferred.await(neverApproval)
      return `${payload.orderId}:${reservation}:${approval}`
    })
})

export const orderStatus = TemporalStateCell.make("order-status", {
  value: Schema.Struct({ phase: Schema.String, step: Schema.Number })
})

export const statusWorkflow = Workflow.make("RuntimeE2EStatusWorkflow", {
  payload: {
    orderId: Schema.String
  },
  success: Schema.String,
  idempotencyKey: ({ orderId }) => orderId
})

export const RuntimeE2EStatusWorkflow = TemporalWorkflowRuntime.makeWorkflow({
  workflow: statusWorkflow,
  execute: (payload: { readonly orderId: string }) =>
    Effect.gen(function*() {
      yield* TemporalStateCell.set(orderStatus, { phase: "reserved", step: 1 })
      const approval = yield* DurableDeferred.await(managerApproval)
      yield* TemporalStateCell.set(orderStatus, { phase: "approved", step: 2 })
      return `${payload.orderId}:${approval.approverId}`
    })
})

export const orderCommands = TemporalDurableMailbox.make("order-commands", {
  payload: Schema.Struct({ command: Schema.String, sequence: Schema.Number })
})

export const batcherWorkflow = Workflow.make("RuntimeE2EBatcherWorkflow", {
  payload: {
    batchId: Schema.String
  },
  success: Schema.String,
  idempotencyKey: ({ batchId }) => batchId
})

export const RuntimeE2EBatcherWorkflow = TemporalWorkflowRuntime.makeWorkflow({
  workflow: batcherWorkflow,
  execute: (payload: { readonly batchId: string }) =>
    Effect.gen(function*() {
      const commands: Array<string> = []
      while (commands.length < 3) {
        const message = yield* TemporalDurableMailbox.take(orderCommands)
        commands.push(`${message.sequence}:${message.command}`)
      }
      return `${payload.batchId}=${commands.join(",")}`
    })
})

export class NegativeAmount extends Schema.TaggedError<NegativeAmount>()("NegativeAmount", {
  amount: Schema.Number
}) {}

export const addToCounter = TemporalDurableUpdate.make("add-to-counter", {
  payload: Schema.Struct({ amount: Schema.Number }),
  success: Schema.Struct({ total: Schema.Number }),
  error: NegativeAmount
})

export const counterWorkflow = Workflow.make("RuntimeE2ECounterWorkflow", {
  payload: {
    counterId: Schema.String
  },
  success: Schema.String,
  idempotencyKey: ({ counterId }) => counterId
})

export const RuntimeE2ECounterWorkflow = TemporalWorkflowRuntime.makeWorkflow({
  workflow: counterWorkflow,
  execute: (payload: { readonly counterId: string }) =>
    Effect.gen(function*() {
      let total = 0
      for (let served = 0; served < 3; served++) {
        const request = yield* TemporalDurableUpdate.take(addToCounter)
        if (request.payload.amount < 0) {
          yield* request.fail(new NegativeAmount({ amount: request.payload.amount }))
        } else {
          total += request.payload.amount
          yield* request.succeed({ total })
        }
      }
      return `${payload.counterId}=${total}`
    })
})

export const countdownWorkflow = Workflow.make("RuntimeE2ECountdownWorkflow", {
  payload: {
    chainId: Schema.String,
    remaining: Schema.Number,
    total: Schema.Number
  },
  success: Schema.String,
  idempotencyKey: ({ chainId }) => chainId
})

export const RuntimeE2ECountdownWorkflow = TemporalWorkflowRuntime.makeWorkflow({
  workflow: countdownWorkflow,
  execute: (payload: { readonly chainId: string; readonly remaining: number; readonly total: number }) =>
    Effect.gen(function*() {
      if (payload.remaining > 0) {
        return yield* TemporalContinueAsNew.continueAsNew(countdownWorkflow, {
          chainId: payload.chainId,
          remaining: payload.remaining - 1,
          total: payload.total + payload.remaining
        })
      }
      return `${payload.chainId}=${payload.total}`
    })
})

export class ChargeDeclined extends Schema.TaggedError<ChargeDeclined>()("ChargeDeclined", {
  code: Schema.Number
}) {}

export const chargeActivity = TemporalTypedActivity.make("chargeCard", {
  payload: Schema.Struct({ orderId: Schema.String, amountCents: Schema.Number }),
  success: Schema.Struct({ receiptId: Schema.String }),
  error: ChargeDeclined,
  options: {
    startToCloseTimeout: "30 seconds",
    retry: { maximumAttempts: 1 }
  }
})

export const chargeLog: Array<string> = []

export const chargeImplementation = TemporalTypedActivity.handle(
  chargeActivity,
  (payload) =>
    Effect.gen(function*() {
      chargeLog.push(`${payload.orderId}:${payload.amountCents}`)
      if (payload.amountCents < 0) {
        return yield* new ChargeDeclined({ code: 51 })
      }
      return { receiptId: `receipt-${payload.orderId}` }
    })
)

export const paymentWorkflow = Workflow.make("RuntimeE2EPaymentWorkflow", {
  payload: {
    orderId: Schema.String
  },
  success: Schema.String,
  error: ChargeDeclined,
  idempotencyKey: ({ orderId }) => orderId
})

export const RuntimeE2EPaymentWorkflow = TemporalWorkflowRuntime.makeWorkflow({
  workflow: paymentWorkflow,
  execute: (payload: { readonly orderId: string }) =>
    Effect.gen(function*() {
      const receipt = yield* TemporalTypedActivity.call(chargeActivity, {
        orderId: payload.orderId,
        amountCents: 500
      })
      const declined = yield* TemporalTypedActivity.call(chargeActivity, {
        orderId: payload.orderId,
        amountCents: -1
      }).pipe(
        Effect.catchTag("ChargeDeclined", (error) => Effect.succeed(`declined-${error.code}`))
      )
      return `${receipt.receiptId}:${declined}`
    })
})

const echo = TemporalTypedActivity.make("echo", { payload: Schema.String, success: Schema.String })
export const echoInputs: Array<string> = []
const echoImplementation = TemporalTypedActivity.handle(echo, (input) =>
  Effect.sync(() => {
    echoInputs.push(input)
    return input
  }))

export const positionalWorkflow = Workflow.make("RuntimeE2EPositionalWorkflow", {
  payload: { orderId: Schema.String },
  success: Schema.String,
  idempotencyKey: ({ orderId }) => orderId
})

export const RuntimeE2EPositionalWorkflow = TemporalWorkflowRuntime.makeWorkflow({
  workflow: positionalWorkflow,
  execute: () =>
    Effect.gen(function*() {
      const message = yield* TemporalDurableMailbox.poll(orderCommands)
      const input = Option.isSome(message) ? message.value.command : "original"
      const first = yield* TemporalTypedActivity.call(echo, input)
      yield* DurableDeferred.await(managerApproval)
      const second = yield* TemporalTypedActivity.call(echo, input)
      return `${first}/${second}`
    })
})

export const rolloverWorkflow = Workflow.make("RuntimeE2ERolloverWorkflow", {
  payload: { orderId: Schema.String, previousCount: Schema.Number },
  success: Schema.String,
  idempotencyKey: ({ orderId }) => orderId
})

export const RuntimeE2ERolloverWorkflow = TemporalWorkflowRuntime.makeWorkflow({
  workflow: rolloverWorkflow,
  execute: (payload: { readonly orderId: string; readonly previousCount: number }) =>
    Effect.gen(function*() {
      if (payload.previousCount < 0) {
        yield* DurableDeferred.await(managerApproval)
        // Observe delivery without consuming the pending command.
        const state = yield* TemporalWorkflowRuntime.TemporalSandboxRun
        return yield* TemporalContinueAsNew.continueAsNew(rolloverWorkflow, {
          orderId: payload.orderId,
          previousCount: state.mailboxLogs.get(orderCommands.name)?.length ?? 0
        })
      }
      const next = yield* TemporalDurableMailbox.poll(orderCommands)
      return `${payload.previousCount}/${Option.isNone(next) ? "empty" : "pending"}`
    })
})

export const activities = {
  ...TemporalTypedActivity.implement([chargeImplementation, echoImplementation]),
  ...TemporalWorkflowRuntime.makeActivities(runtimeWorkflow, [appendActivity]),
  ...TemporalWorkflowRuntime.makeActivities(compensationWorkflow, [reserveActivity, releaseActivity])
}
