/**
 * A tool's signature for the model: text in Python's notation, never code. The sandbox's client is the same for
 * every agent, so a name or a schema Python cannot spell only changes how the call is written here. Effect's JSON
 * Schema carries encoding details a reader doesn't need (non-finite numbers as strings, ±2⁵³ bounds); they are
 * left out.
 */
import * as Predicate from "effect/Predicate";
import type * as Schema from "effect/Schema";

export interface SignatureTool {
  readonly name: string;
  readonly description: string;
  readonly args: Schema.JsonObject;
  /** Absent: the tool returns its output text. */
  readonly returns: Schema.JsonObject | undefined;
}

/** The call, the tool's description, and one line per described field: `page: …`, `returns.next_page: …`. */
export const signatureOf = (tool: SignatureTool): string => {
  const params = reader(tool.args);
  const fields = params.fields(tool.args);
  const asKeywords = fields.every((field) => isName(field.name));
  const args = asKeywords
    ? fields
        .map((field) => `${field.name}: ${field.type}${field.required ? "" : " = None"}`)
        .join(", ")
    : params.typeOf(tool.args);
  const callee = isName(tool.name) ? `tools.${tool.name}` : `tools[${JSON.stringify(tool.name)}]`;
  const result = tool.returns === undefined ? undefined : reader(tool.returns);
  const notes = [
    ...params.notes(tool.args, ""),
    ...(result === undefined || tool.returns === undefined
      ? []
      : result.notes(tool.returns, "returns")),
  ];
  return [
    `${callee}(${args}) -> ${result === undefined || tool.returns === undefined ? "str" : result.typeOf(tool.returns)}`,
    ...[tool.description, ...notes].flatMap((text) =>
      text.split("\n").map((line) => `    ${line}`.trimEnd()),
    ),
  ].join("\n");
};

interface Field {
  readonly name: string;
  readonly schema: Schema.Json | undefined;
  readonly type: string;
  readonly required: boolean;
}

/** Reads the nodes of one JSON Schema document, whose root resolves its references. */
const reader = (root: Schema.JsonObject) => {
  /** The references being read: a recursive type ends in `Any`. */
  const open = new Set<string>();

  /** Reads `schema` past its reference, or answers `otherwise` for one that is open or missing. */
  const resolved = <A>(
    schema: Schema.Json | undefined,
    otherwise: A,
    read: (node: Schema.JsonObject) => A,
  ): A => {
    const node = objectOf(schema);
    if (node === undefined) return otherwise;
    const ref = node["$ref"];
    if (!Predicate.isString(ref)) return read(node);
    if (open.has(ref)) return otherwise;
    open.add(ref);
    const result = resolved(pointer(root, ref), otherwise, read);
    open.delete(ref);
    return result;
  };

  const typeOf = (schema: Schema.Json | undefined): string => resolved(schema, "Any", nodeType);

  const nodeType = (node: Schema.JsonObject): string => {
    const branches = branchesOf(node);
    if (branches !== undefined) return union(branches.map(typeOf));
    if ("const" in node) return literal([node["const"] ?? null]);
    if (Array.isArray(node["enum"])) return literal(node["enum"]);
    const type = node["type"];
    if (Array.isArray(type)) return union(type.map((one) => nodeType({ ...node, type: one })));
    switch (type) {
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
        return `list[${typeOf(node["items"])}]`;
      case "object": {
        const all = fieldsOf(node);
        if (all.length === 0) return `dict[str, ${typeOf(node["additionalProperties"])}]`;
        return `{${all
          .map(
            (field) => `${JSON.stringify(field.name)}${field.required ? "" : "?"}: ${field.type}`,
          )
          .join(", ")}}`;
      }
      default:
        return "Any";
    }
  };

  const fieldsOf = (node: Schema.JsonObject): ReadonlyArray<Field> => {
    const required = Array.isArray(node["required"]) ? node["required"] : [];
    return Object.entries(objectOf(node["properties"]) ?? {}).map(([name, schema]) => ({
      name,
      schema,
      type: typeOf(schema),
      required: required.includes(name),
    }));
  };

  /** The descriptions of the fields under `schema`, each at its path. */
  const notes = (schema: Schema.Json | undefined, path: string): ReadonlyArray<string> =>
    resolved(schema, [], (node): ReadonlyArray<string> => {
      const own = node["type"] === "array" ? notes(node["items"], `${path}[]`) : [];
      return [
        ...own,
        ...(branchesOf(node) ?? []).flatMap((branch) => notes(branch, path)),
        ...fieldsOf(node).flatMap((field) => {
          const at = path === "" ? field.name : `${path}.${field.name}`;
          const description = objectOf(field.schema)?.["description"];
          const nested = notes(field.schema, at);
          return Predicate.isString(description)
            ? [`${at}: ${description}`].concat(nested)
            : nested;
        }),
      ];
    });

  return {
    typeOf,
    notes,
    fields: (schema: Schema.JsonObject) => resolved(schema, [], fieldsOf),
  };
};

/** The branches of a union, without the strings Effect encodes a non-finite number as. */
const branchesOf = (node: Schema.JsonObject): ReadonlyArray<Schema.Json> | undefined => {
  const branches = node["anyOf"] ?? node["oneOf"];
  if (!Array.isArray(branches)) return undefined;
  return branches.filter((branch) => {
    const values = objectOf(branch)?.["enum"];
    return !(Array.isArray(values) && values.includes("NaN"));
  });
};

const union = (types: ReadonlyArray<string>) => [...new Set(types)].join(" | ");

const literal = (values: ReadonlyArray<Schema.Json>) =>
  `Literal[${values
    .map((value) =>
      value === null
        ? "None"
        : Predicate.isBoolean(value)
          ? value
            ? "True"
            : "False"
          : JSON.stringify(value),
    )
    .join(", ")}]`;

/** The node a local reference (`#/$defs/Name`) names. */
const pointer = (root: Schema.JsonObject, ref: string): Schema.Json | undefined => {
  if (!ref.startsWith("#")) return undefined;
  let node: Schema.Json | undefined = root;
  for (const part of ref.slice(1).split("/").slice(1)) {
    node = objectOf(node)?.[decodeURIComponent(part).replaceAll("~1", "/").replaceAll("~0", "~")];
  }
  return node;
};

/** `value` as a JSON object, or none: a schema node or its `properties`. */
const objectOf = (value: Schema.Json | undefined): Schema.JsonObject | undefined => {
  if (!Predicate.isObject(value) || Array.isArray(value)) return undefined;
  // SAFETY: schema nodes come from a JSON Schema document: an object that is not an array is a JSON object.
  return value as Schema.JsonObject;
};

/** Whether Python takes `name` as an attribute and as a keyword argument. */
const isName = (name: string) => /^[A-Za-z_][A-Za-z0-9_]*$/u.test(name) && !KEYWORDS.has(name);

const KEYWORDS = new Set(
  (
    "False None True and as assert async await break class continue def del elif else except finally for from " +
    "global if import in is lambda nonlocal not or pass raise return try while with yield"
  ).split(" "),
);
