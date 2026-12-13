import {
  parse,
  ParseError,
  type ASTNode,
  type ASTNodeTypeMap,
  type Statement,
} from "@clickhouse/parser";

/** JSON emitted by `quarry introspect --schema`. Types are physical ClickHouse types. */
export interface DiagnosticSchema {
  readonly version: number;
  readonly database: string;
  readonly tables: readonly {
    readonly name: string;
    readonly engine: string;
    readonly sortingKey?: readonly string[];
    readonly columns: readonly { readonly name: string; readonly type: string }[];
  }[];
}

export type Column = Pick<
  ASTNodeTypeMap["ColumnDeclaration"],
  "name" | "data_type" | "null_modifier"
>;
export interface Table {
  engine?: string;
  sortingKey?: readonly string[];
  columns: Map<string, Column>;
}
export type Tables = Map<string, Table>;

export function statements(sql: string, input: string): Statement[] {
  try {
    return parse(sql);
  } catch (error) {
    if (!(error instanceof ParseError)) throw error;
    const { line, column } = error.location.start;
    throw new Error(
      `Could not parse ${input} at ${line}:${column}. Check the syntax or unsupported ClickHouse features.`,
      { cause: error },
    );
  }
}

// Use the same type grammar for DDL and snapshots. Parse once per unique type,
// never interpolate object names or run the synthetic declaration.
function parseType(type: string): ASTNode {
  const prefix = "CREATE TABLE t (x ";
  const parsed = statements(`${prefix}${type})`, "snapshot column type");
  const table = parsed[0];
  const node =
    table?.type === "CreateQuery" ? table.columns_list?.columns[0]?.data_type : undefined;
  if (
    parsed.length !== 1 ||
    !node ||
    node.location.start.offset !== prefix.length ||
    node.location.end.offset !== prefix.length + type.length
  ) {
    throw new Error("Expected a single ClickHouse type in the schema snapshot.");
  }
  return node;
}

function validName(value: unknown): value is string {
  return typeof value === "string" && value.length > 0;
}

function snapshotCatalog(schema: DiagnosticSchema): Tables {
  if (
    schema?.version !== 1 ||
    !validName(schema.database) ||
    !Array.isArray(schema.tables) ||
    !schema.tables.length
  ) {
    throw new Error("Expected a version 1 schema snapshot from quarry introspect --schema.");
  }
  const tables: Tables = new Map();
  const types = new Map<string, ASTNode>();
  for (const entry of schema.tables) {
    if (
      !validName(entry?.name) ||
      !validName(entry.engine) ||
      !Array.isArray(entry.columns) ||
      !entry.columns.length
    ) {
      throw new Error("Invalid table in schema snapshot.");
    }
    const { name, engine, sortingKey } = entry;
    const key = JSON.stringify([schema.database, name]);
    if (tables.has(key)) throw new Error(`Duplicate definition for ${name}.`);
    const columns = new Map<string, Column>();
    for (const column of entry.columns) {
      if (!validName(column?.name) || !validName(column.type) || columns.has(column.name))
        throw new Error(`Invalid or duplicate column in ${name}.`);
      let type = types.get(column.type);
      if (!type) {
        try {
          type = parseType(column.type);
        } catch (cause) {
          throw new Error(
            `Invalid snapshot type for ${name}.${column.name}: ${cause instanceof Error ? cause.message : String(cause)}`,
            { cause },
          );
        }
        types.set(column.type, type);
      }
      columns.set(column.name, { name: column.name, data_type: type });
    }
    if (
      sortingKey !== undefined &&
      (!Array.isArray(sortingKey) || !sortingKey.length || !sortingKey.every((k) => columns.has(k)))
    )
      throw new Error(`Invalid sorting key for ${name}.`);
    const table = { engine, columns, sortingKey };
    tables.set(key, table);
    // The introspected database is the default for unqualified references.
    tables.set(JSON.stringify([null, name]), table);
  }
  return tables;
}

export function catalog(ddl?: string, schema?: DiagnosticSchema): Tables {
  if (schema !== undefined) {
    if (ddl !== undefined) throw new Error("Provide either DDL or a schema snapshot, not both.");
    return snapshotCatalog(schema);
  }
  const tables: Tables = new Map();
  if (ddl === undefined) return tables;
  for (const statement of statements(ddl, "DDL")) {
    if (
      statement.type !== "CreateQuery" ||
      !statement.table ||
      !statement.columns_list?.columns?.length ||
      statement.is_ordinary_view ||
      statement.is_materialized_view ||
      statement.is_dictionary
    ) {
      throw new Error("Provide current CREATE TABLE statements with explicit columns.");
    }
    const name = JSON.stringify([statement.database?.name, statement.table.name]);
    if (tables.has(name)) throw new Error(`Duplicate definition for ${statement.table.name}.`);
    const order = statement.storage?.order_by;
    const keys = order?.type === "Function" && order.name === "tuple" ? order.arguments : [order];
    tables.set(name, {
      engine: statement.storage?.engine?.name,
      sortingKey: keys.every((k) => k?.type === "Identifier") ? keys.map((k) => k.name) : undefined,
      columns: new Map(statement.columns_list.columns.map((column) => [column.name, column])),
    });
  }
  if (!tables.size) throw new Error("No CREATE TABLE statements in DDL.");
  return tables;
}
