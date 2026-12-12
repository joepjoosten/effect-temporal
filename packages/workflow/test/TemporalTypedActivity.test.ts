import { describe, expect, it } from "@effect/vitest"
import * as Context from "effect/Context"
import * as Effect from "effect/Effect"
import * as Exit from "effect/Exit"
import * as Schema from "effect/Schema"
import * as Typed from "../src/TemporalTypedActivity.js"

describe("typed activity services", () => {
  it("provides worker services when handling an encoded payload", async () => {
    class Prefix extends Context.Service<Prefix, string>()("Prefix") {}
    const greet = Typed.make("greet", { payload: Schema.String, success: Schema.String })
    const handler = Typed.handle(greet, (name) => Effect.map(Prefix, (prefix) => prefix + name))
    const activities = Typed.implement([handler], {
      provide: (effect) => Effect.provideService(effect, Prefix, "Hello ")
    })
    const encoded = await activities.greet(greet.payloadCodecs.encode("Jo"))
    expect(greet.exitCodecs.decode(encoded)).toEqual(Exit.succeed("Hello Jo"))
  })
})
