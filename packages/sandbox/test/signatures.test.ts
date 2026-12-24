import { assert, describe, it } from "@effect/vitest";
import * as AgentTool from "@effect-durable-harness/core/AgentTool";
import * as Effect from "effect/Effect";
import * as Schema from "effect/Schema";
import * as ProgramTools from "../src/internal/programTools.ts";
import { signatureOf } from "../src/internal/signatures.ts";

describe("signatures", () => {
  it("writes the arguments, the result and the described fields", () => {
    const tool = AgentTool.make("get_readings", {
      description: "A page of a sensor's readings.",
      parameters: Schema.Struct({
        sensor: Schema.String.annotate({ description: "Its name, e.g. `boiler`." }),
        page: Schema.optional(Schema.Int),
        unit: Schema.Literals(["C", "F"]),
      }),
      structuredOutput: Schema.Struct({
        values: Schema.Array(Schema.Number),
        next: Schema.NullOr(Schema.Int).annotate({ description: "Null after the last." }),
        labels: Schema.Record(Schema.String, Schema.String),
      }),
      execute: () => Effect.die("not run"),
    });
    assert.strictEqual(
      ProgramTools.tools([tool]).signatures["get_readings"],
      `tools.get_readings(sensor: str, page: int | None = None, unit: Literal["C", "F"]) -> {"values": list[float], "next": int | None, "labels": dict[str, str]}
    A page of a sensor's readings.
    sensor: Its name, e.g. \`boiler\`.
    returns.next: Null after the last.`,
    );
  });

  it("writes names Python cannot spell as keys", () => {
    const signature = signatureOf({
      name: "send-mail",
      description: "Sends.",
      args: {
        type: "object",
        properties: { from: { type: "string" }, "reply-to": { type: ["string", "null"] } },
        required: ["from"],
      },
      returns: undefined,
    });
    assert.strictEqual(
      signature,
      `tools["send-mail"]({"from": str, "reply-to"?: str | None}) -> str\n    Sends.`,
    );
  });

  it("follows references, and ends a recursive one", () => {
    const signature = signatureOf({
      name: "tree",
      description: "A tree.",
      args: {},
      returns: {
        $ref: "#/$defs/Node",
        $defs: {
          Node: {
            type: "object",
            properties: {
              name: { type: "string" },
              children: { type: "array", items: { $ref: "#/$defs/Node" } },
            },
            required: ["name", "children"],
          },
        },
      },
    });
    assert.strictEqual(
      signature,
      `tools.tree() -> {"name": str, "children": list[Any]}\n    A tree.`,
    );
  });
});
