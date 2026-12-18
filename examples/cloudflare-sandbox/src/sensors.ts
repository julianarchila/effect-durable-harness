/**
 * The example's scenario: a building's temperature sensors, read a page at a time, and reports filed for the
 * facilities team. The readings are deterministic, so a test knows the answer.
 */
import * as AgentTool from "@effect-durable-harness/core/AgentTool";
import * as Doc from "@effect-durable-harness/core/Doc";
import * as Effect from "effect/Effect";
import * as Schema from "effect/Schema";

export const SENSORS = ["boiler", "attic", "garage", "server-room", "greenhouse"] as const;
export const PAGES = 4;
const PAGE_SIZE = 50;

/** A sensor's reading `index` on `page`, in °C with one decimal. */
export const reading = (sensor: string, page: number, index: number): number => {
  const s = SENSORS.findIndex((name) => name === sensor);
  // The server room runs hot on its third page only: an average over one page would miss it.
  const bias = s === 3 && page === 3 ? 400 : s * 15;
  return (((s * 7919 + page * 104_729 + index * 31) % 300) + 100 + bias) / 10;
};

/** Every reading of `sensor`, page by page. */
export const readings = (sensor: string): Array<number> =>
  Array.from({ length: PAGES }, (_, page) =>
    Array.from({ length: PAGE_SIZE }, (_, index) => reading(sensor, page + 1, index)),
  ).flat();

/** Each sensor's average and maximum over every page, and the hottest by average. */
export const expected = () => {
  const stats = SENSORS.map((sensor) => {
    const values = readings(sensor);
    return {
      sensor,
      avg: values.reduce((a, b) => a + b, 0) / values.length,
      max: Math.max(...values),
    };
  });
  const hottest = stats.reduce((a, b) => (b.avg > a.avg ? b : a));
  return { stats, hottest: hottest.sensor };
};

/** The reports `save_report` filed, one per run of its handler: a second run of one call would show twice. */
export const Reports = Doc.make("example.reports", {
  version: 1,
  scope: "session",
  schema: Schema.Struct({
    reports: Schema.Array(
      Schema.Struct({ id: Schema.String, title: Schema.String, body: Schema.String }),
    ),
  }),
  initial: () => ({ reports: [] }),
  checkpointWhen: () => false,
});

export const ListSensors = AgentTool.make("list_sensors", {
  description: "The names of the building's temperature sensors.",
  parameters: Schema.Struct({}),
  structuredOutput: Schema.Array(Schema.String),
  callers: ["tools"],
  replay: "safe",
  execute: () =>
    Effect.succeed({
      output: [{ type: "text" as const, text: SENSORS.join(", ") }],
      structuredOutput: [...SENSORS],
    }),
});

export const GetSensorReadings = AgentTool.make("get_sensor_readings", {
  description:
    "One page of a sensor's temperature readings in °C. Pages start at 1; `next_page` is the next page, or null after the last.",
  parameters: Schema.Struct({ sensor: Schema.String, page: Schema.Int }),
  structuredOutput: Schema.Struct({
    sensor: Schema.String,
    page: Schema.Int,
    readings: Schema.Array(Schema.Number),
    next_page: Schema.NullOr(Schema.Int),
  }),
  callers: ["tools"],
  replay: "safe",
  execute: ({ sensor, page }) =>
    !SENSORS.some((name) => name === sensor) || page < 1 || page > PAGES
      ? Effect.succeed({
          output: [{ type: "text" as const, text: `No page ${page} of sensor ${sensor}` }],
          isError: true,
        })
      : Effect.succeed({
          output: [{ type: "text" as const, text: `${PAGE_SIZE} readings` }],
          structuredOutput: {
            sensor,
            page,
            readings: Array.from({ length: PAGE_SIZE }, (_, index) => reading(sensor, page, index)),
            next_page: page < PAGES ? page + 1 : null,
          },
        }),
});

export const SaveReport = AgentTool.make("save_report", {
  description:
    "Saves a report for the facilities team. Not idempotent: each call files another report.",
  parameters: Schema.Struct({ title: Schema.String, body: Schema.String }),
  structuredOutput: Schema.Struct({ id: Schema.String }),
  callers: ["tools"],
  execute: ({ title, body }, call) =>
    Effect.gen(function* () {
      const id = call.key("report");
      yield* call.commit(
        Effect.gen(function* () {
          const doc = yield* Reports.get();
          doc.reports.push({ id, title, body });
        }),
      );
      return { output: [{ type: "text" as const, text: "filed" }], structuredOutput: { id } };
    }),
});
