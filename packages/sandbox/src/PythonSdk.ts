/**
 * A typed Python SDK from the tools' JSON Schemas: one keyword-only function per tool, a `TypedDict` per object
 * result, and the same signatures as text for the model. Effect's JSON Schema carries encoding details a reader
 * doesn't need (non-finite numbers as strings, ±2⁵³ bounds, `additionalProperties`); the signatures drop them.
 */
import * as Predicate from "effect/Predicate";
import type * as Schema from "effect/Schema";

/** A tool as the generator reads it. */
export interface SdkTool {
  readonly name: string;
  readonly description: string;
  readonly args: Schema.JsonObject;
  /** Absent: the tool returns its output text. */
  readonly returns: Schema.JsonObject | undefined;
}

export interface PythonSdk {
  /** The signatures and result types, for the model. */
  readonly catalog: string;
  /** Python appended to the transport: the types, the functions and the `tools` namespace. */
  readonly module: string;
}

/** `value` as a JSON object, or none: a schema node or its `properties`. */
const objectOf = (value: Schema.Json | undefined): Schema.JsonObject | undefined => {
  if (!Predicate.isObject(value) || Array.isArray(value)) return undefined;
  // SAFETY: schema nodes come from a JSON Schema document: an object that is not an array is a JSON object.
  return value as Schema.JsonObject;
};

/** `get_sensor_readings` → `GetSensorReadings`: a Python class name. */
const pascal = (name: string) =>
  name
    .split(/[^A-Za-z0-9]+/u)
    .filter((part) => part !== "")
    .map((part) => part[0]!.toUpperCase() + part.slice(1))
    .join("");

export const generate = (tools: ReadonlyArray<SdkTool>): PythonSdk => {
  const classes: Array<string> = [];
  const declared = new Set<string>();

  /** The Python type of `schema`; an object becomes a `TypedDict` named `name`. */
  const typeOf = (schema: Schema.Json | undefined, name: string): string => {
    const node = objectOf(schema);
    if (node === undefined) return "Any";
    const options = node["anyOf"];
    if (Array.isArray(options)) {
      // Effect encodes a number as `number | "Infinity" | "-Infinity" | "NaN"`: a float, for a reader.
      const kept = options.filter(
        (option) =>
          !(
            Array.isArray(objectOf(option)?.["enum"]) &&
            [objectOf(option)?.["enum"]].flat().includes("NaN")
          ),
      );
      const types = [
        ...new Set(
          kept.map((option, index) => typeOf(option, kept.length > 1 ? `${name}${index}` : name)),
        ),
      ];
      return types.join(" | ");
    }
    const enumValues = node["enum"];
    if (Array.isArray(enumValues))
      return `Literal[${enumValues.map((value) => JSON.stringify(value)).join(", ")}]`;
    switch (node["type"]) {
      case "string":
        return "str";
      case "integer":
        return "int";
      case "number":
        return "float";
      case "boolean":
        return "bool";
      case "null":
        return "None";
      case "array":
        return `list[${typeOf(node["items"], `${name}Item`)}]`;
      case "object": {
        const properties = node["properties"];
        if (!Predicate.isObject(properties) || Object.keys(properties).length === 0)
          return "dict[str, Any]";
        if (!declared.has(name)) {
          declared.add(name);
          const required = new Set(Array.isArray(node["required"]) ? node["required"] : []);
          const fields = Object.keys(properties).map((field) => {
            // SAFETY: a property of a JSON Schema document's `properties` is a JSON Schema, JSON.
            const type = typeOf(properties[field] as Schema.Json, `${name}${pascal(field)}`);
            return `    ${field}: ${required.has(field) ? type : `NotRequired[${type}]`}`;
          });
          classes.push(`class ${name}(TypedDict):\n${fields.join("\n")}`);
        }
        return name;
      }
      default:
        return "Any";
    }
  };

  const functions = tools.map((tool) => {
    const base = pascal(tool.name);
    const properties = objectOf(tool.args["properties"]) ?? {};
    const required = new Set(Array.isArray(tool.args["required"]) ? tool.args["required"] : []);
    const params = Object.entries(properties).map(([field, value]) => {
      const type = typeOf(value, `${base}${pascal(field)}`);
      return required.has(field) ? `${field}: ${type}` : `${field}: ${type} | None = None`;
    });
    const returns = tool.returns === undefined ? "str" : typeOf(tool.returns, `${base}Result`);
    const signature = `def ${tool.name}(${params.length > 0 ? `*, ${params.join(", ")}` : ""}) -> ${returns}`;
    const doc = tool.description.replaceAll('"""', "'''");
    const body = `    return call(${JSON.stringify(tool.name)}, _args(${Object.keys(properties)
      .map((field) => `${field}=${field}`)
      .join(", ")}))`;
    return { name: tool.name, signature, doc, code: `${signature}:\n    """${doc}"""\n${body}` };
  });

  const catalog = [
    ...functions.map((fn) => `${fn.signature}\n    """${fn.doc}"""`),
    ...(classes.length > 0 ? ["", ...classes] : []),
  ].join("\n");

  const module = [
    "",
    "# --- Typed tools, generated from the harness's schemas ---",
    "from typing import Any, Literal, NotRequired, TypedDict",
    "",
    "def _args(**values):",
    "    return {name: value for name, value in values.items() if value is not None}",
    "",
    ...classes.map((code) => `${code}\n`),
    ...functions.map((fn) => `${fn.code}\n`),
    "class _TypedTools:",
    ...functions.map((fn) => `    ${fn.name} = staticmethod(${fn.name})`),
    "",
    "    def __getattr__(self, name):",
    `        raise AttributeError(f"No tool {name}; the tools are: ${functions.map((fn) => fn.name).join(", ")}")`,
    "",
    "tools = _TypedTools()",
    "",
  ].join("\n");

  return { catalog, module };
};
