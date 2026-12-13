import {
  parse,
  ParseError,
  type ASTNode,
  type ASTNodeTypeMap,
  type Expression,
  type FunctionNode,
  type SelectQueryNode,
  type Statement,
  type TableIdentifierNode,
  type TablesInSelectQueryElementNode,
} from "@clickhouse/parser";
import type { ClickHouseSettings } from "../client";
import { checkConversion, constant } from "./conversions";

type Table = ASTNodeTypeMap["CreateQuery"];
type Column = ASTNodeTypeMap["ColumnDeclaration"];
type Tables = Map<string, Table>;
type Lookup = (source?: TableIdentifierNode) => Table | undefined;
type ResolveColumn = (expr?: Expression) => Column | undefined;
type Setting = (key: string, fallback?: number) => unknown;
export type Params = Readonly<Record<string, unknown>>;
export interface Diagnostic {
  rule: keyof typeof references;
  severity: "warning" | "advice";
  /** One-based location in the SQL (compiled SQL for a builder). */
  line: number;
  column: number;
  message: string;
  docs: string;
}
export type Report = (
  rule: Diagnostic["rule"],
  node: ASTNode,
  message: string,
  severity?: Diagnostic["severity"],
) => void;

function statements(sql: string, input: string): Statement[] {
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

// Keep physical facts optional. Unknown, shadowed or derived sources are not evidence.
export function catalog(ddl?: string): Tables {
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
    tables.set(name, statement);
  }
  if (!tables.size) throw new Error("No CREATE TABLE statements in DDL.");
  return tables;
}

function* nodes(value: unknown, localScopeOnly = false): Generator<ASTNode> {
  if (!value || typeof value !== "object") return;
  if ("type" in value && "location" in value) {
    // Only traverse parser output. Lambda variables can shadow real columns.
    const node = value as ASTNode;
    if (
      localScopeOnly &&
      (node.type === "SelectQuery" || (node.type === "Function" && node.is_lambda_function))
    )
      return;
    yield node;
  }
  for (const [key, child] of Object.entries(value)) {
    if (key !== "location" && key !== "parent") yield* nodes(child, localScopeOnly);
  }
}

function dataType(node?: ASTNode) {
  return node?.type === "DataType" ? node : undefined;
}

function nonNullable(column?: Column) {
  if (!column || column.null_modifier) return false;
  return scalar(column.data_type);
}

function nullable(column?: Column) {
  if (!column) return false;
  const type = dataType(column.data_type);
  return (
    column.null_modifier === true ||
    type?.name === "Nullable" ||
    (type?.name === "LowCardinality" && dataType(type.arguments?.[0])?.name === "Nullable")
  );
}

function scalar(node?: ASTNode) {
  let type = dataType(node);
  if (type?.name === "LowCardinality") type = dataType(type.arguments?.[0]);
  return /^(?:U?Int(?:8|16|32|64|128|256)|Float(?:32|64)|Decimal(?:32|64|128|256)?|Bool|String|UUID|Date|Date32|DateTime(?:64)?)$/.test(
    type?.name ?? "",
  );
}

const predicates = new Set([
  "equals",
  "notEquals",
  "less",
  "greater",
  "lessOrEquals",
  "greaterOrEquals",
  "isNull",
  "isNotNull",
  "in",
  "notIn",
  "like",
  "notLike",
  "and",
  "or",
]);

const off = (value: unknown) => value === "0" || value === 0 || value === false;
const on = (value: unknown) => value === "1" || value === 1 || value === true;

const joinDocs = "sql-reference/statements/select/join#processing-of-empty-or-null-cells";
const arraysDocs = "sql-reference/functions/array-functions";
const conversionDocs = "sql-reference/functions/type-conversion-functions";
const references = {
  "count-predicate": "sql-reference/aggregate-functions/reference/count",
  "literal-null-comparison":
    "sql-reference/functions/conditional-functions#null-values-in-conditionals",
  "null-in-set": "sql-reference/operators/in#null-processing",
  "map-missing-default": "sql-reference/data-types/map",
  "prewhere-before-final": "sql-reference/statements/select/prewhere",
  "unordered-limit-by": "sql-reference/statements/select/limit-by",
  "nullable-extremum-value": "sql-reference/aggregate-functions/reference/argmax",
  "default-filled-left-join": joinDocs as string,
  "nullable-join-payload": joinDocs as string,
  "count-default-join": joinDocs as string,
  "outer-join-collection": joinDocs as string,
  "array-missing-default": `${arraysDocs}#arrayelement`,
  "array-search-default": `${arraysDocs}#arrayfirst`,
  "array-index-miss": `${arraysDocs}#indexof`,
  "repeated-array-join": `${arraysDocs}#arrayjoin`,
  "json-missing-default": "sql-reference/functions/json-functions#jsonextractstring",
  "ignored-null-extreme": "sql-reference/functions/conditional-functions#greatest",
  "unaligned-group-arrays": "sql-reference/aggregate-functions/reference/grouparray",
  "unmerged-replacing-count": "engines/table-engines/mergetree-family/replacingmergetree",
  "integer-conversion-overflow": `${conversionDocs}#touint8`,
  "decimal-float-truncation": `${conversionDocs}#todecimal64`,
  "datetime64-epoch-unit": `${conversionDocs}#todatetime64`,
};

export function inspect(
  sql: string,
  tables: Tables,
  request: ClickHouseSettings = {},
  params: Params = {},
): Diagnostic[] {
  const session: Record<string, unknown> = { ...request };
  const findings: Diagnostic[] = [];
  const report: Report = (rule, node, message, severity = "warning") => {
    const { line, column } = node.location.start;
    const docs = `https://clickhouse.com/docs/${references[rule]}`;
    findings.push({ rule, severity, line, column, message, docs });
  };
  let hasSelect = false;
  for (const statement of statements(sql, "SQL")) {
    if (statement.type === "Settings") {
      for (const key of statement.default_settings ?? []) delete session[key];
      Object.assign(session, statement.changes);
      continue;
    }
    if (
      statement.type !== "SelectWithUnionQuery" &&
      statement.type !== "SelectIntersectExceptQuery"
    ) {
      throw new Error(
        `Only SELECT and SET statements are supported (line ${statement.location.start.line}).`,
      );
    }
    hasSelect = true;
    // Conservative across nested scopes: skip a name if any CTE shadows it.
    const shadowed = new Set<string>();
    // Trailing SETTINGS may be attached to the SELECT or to its FORMAT wrapper.
    // Only propagate settings that belong unambiguously to the whole statement.
    const root = statement.selects.length === 1 ? statement.selects[0] : undefined;
    const globalSettings = statement.settings ?? root?.settings;
    const nestedSettings = new Set<string>();
    const selects: SelectQueryNode[] = [];
    for (const node of nodes(statement)) {
      if (node.type === "SelectQuery") selects.push(node);
      if (node.type === "WithElement") shadowed.add(node.name);
      if (node.type === "Settings" && node !== globalSettings) {
        for (const name of Object.keys(node.changes ?? {})) nestedSettings.add(name);
        for (const name of node.default_settings ?? []) nestedSettings.add(name);
      }
      if (node.type === "Function" && node.name.startsWith("to") && node.arguments)
        checkConversion(node, params, report);
      if (
        node.type === "Function" &&
        node.name.toLowerCase() === "count" &&
        node.arguments?.length === 1 &&
        node.arguments[0].type === "Function" &&
        predicates.has(node.arguments[0].name)
      ) {
        report(
          "count-predicate",
          node,
          "count(predicate) counts false as well as true. Use countIf(predicate) to count matches.",
        );
      }
      if (
        node.type === "Function" &&
        ["equals", "notEquals"].includes(node.name) &&
        node.arguments?.some((arg) => constant(arg, params)?.value === null)
      ) {
        report(
          "literal-null-comparison",
          node,
          `Comparing with NULL yields NULL. Use IS ${node.name === "equals" ? "" : "NOT "}NULL to test for nulls.`,
        );
      }
    }
    function lookup(source?: TableIdentifierNode) {
      if (
        !source ||
        typeof source.name !== "string" ||
        (!source.database && shadowed.has(source.name))
      )
        return;
      return tables.get(JSON.stringify([source.database, source.name]));
    }
    for (const query of selects) {
      if (query.limit_by && !query.order_by?.length) {
        report(
          "unordered-limit-by",
          query.limit_by.length,
          "LIMIT BY keeps the first rows it encounters. Add ORDER BY with a tie-breaker if the choice matters.",
          "advice",
        );
      }
      const sources = query.from?.children ?? [];
      const main = sources[0]?.table_expression;
      const source = main?.database_and_table_name;
      const table = lookup(source);
      const setting: Setting = (key, fallback) => {
        if (query.settings?.default_settings?.includes(key)) return;
        const local = query.settings?.changes?.[key];
        if (local !== undefined) return local;
        if (nestedSettings.has(key) || globalSettings?.default_settings?.includes(key)) return;
        return globalSettings?.changes?.[key] ?? session[key] ?? fallback;
      };
      const column: ResolveColumn = (ref) => {
        if (sources.length !== 1 || !source || !table || ref?.type !== "Identifier") return;
        const parts = ref.name_parts ?? [ref.name];
        if (parts.length > 1 && (parts.length !== 2 || parts[0] !== (source.alias ?? source.name)))
          return;
        if (
          parts.length === 1 &&
          [...(query.with ?? []), ...query.select].some((x) => "alias" in x && x.alias === ref.name)
        )
          return;
        return table.columns_list?.columns?.find((c) => c.name === parts.at(-1));
      };
      // Subtotals can turn a non-nullable grouping key into NULL in SELECT/HAVING.
      const subtotals =
        query.group_by_with_rollup || query.group_by_with_cube || query.group_by_with_grouping_sets;
      if (!subtotals) checkArrayProjections(query, column, report);
      const projections = subtotals
        ? []
        : [query.select, query.having, query.qualify, query.order_by];
      checkExpressions(
        [query.where, query.prewhere, ...projections],
        column,
        setting,
        params,
        report,
      );
      if (
        sources.length === 1 &&
        table &&
        /^(Replicated)?ReplacingMergeTree$/.test(table.storage?.engine?.name ?? "")
      ) {
        checkReplacing(query, table, !!main?.final, column, setting, report);
      }
      if (sources.length === 2)
        checkLeftJoin(query, projections, sources[1], lookup, setting("join_use_nulls"), report);
    }
  }
  if (!hasSelect) throw new Error("No SELECT statement to check.");
  return findings.sort((a, b) => a.line - b.line || a.column - b.column);
}

function checkArrayProjections(query: SelectQueryNode, column: ResolveColumn, report: Report) {
  const expanded = new Set<string>();
  const arrays: { expr: FunctionNode; column: Column }[] = [];
  for (const expr of query.select) {
    if (expr.type !== "Function" || expr.is_window_function || expr.parameters) continue;
    const arg = expr.arguments?.[0];
    if (expr.name === "arrayJoin" && arg?.type === "Identifier") {
      if (expanded.has(arg.name)) {
        report(
          "repeated-array-join",
          expr,
          "Identical arrayJoin calls can share a single expansion. For independent combinations use arrayJoin(arrayConcat(arr, [])) for the second call.",
          "advice",
        );
      }
      expanded.add(arg.name);
    }
    if (expr.name === "groupArray") {
      const field = column(arg);
      if (field) arrays.push({ expr, column: field });
    }
  }
  const skipped = arrays.find((a) => nullable(a.column));
  if (skipped && arrays.some((a) => nonNullable(a.column))) {
    report(
      "unaligned-group-arrays",
      skipped.expr,
      `groupArray skips NULLs in ${skipped.column.name}. Separate arrays can lose row alignment. To retain pairs use groupArray(tuple(key, value)).`,
      "advice",
    );
  }
}

function checkExpressions(
  expressions: unknown[],
  column: ResolveColumn,
  setting: Setting,
  params: Params,
  report: Report,
) {
  for (const node of nodes(expressions, true)) {
    if (node.type !== "Function") continue;
    const [first, second] = node.arguments ?? [];
    if (
      ["in", "notIn"].includes(node.name) &&
      off(setting("transform_null_in")) &&
      containsNull(second, params)
    ) {
      report(
        "null-in-set",
        node,
        "With transform_null_in=0, NULL in a set does not match NULL. Handle the null case explicitly.",
      );
    }
    if (["isNull", "isNotNull"].includes(node.name) && first?.type === "Function") {
      checkNullTest(node, first, column, setting, params, report);
    }
    if (["argMax", "argMin"].includes(node.name) && nullable(column(first))) {
      report(
        "nullable-extremum-value",
        node,
        `${node.name} skips NULL values. If NULL can be the winning value, wrap the argument in tuple(...) and extract .1.`,
        "advice",
      );
    }
  }
}

function containsNull(set: Expression | undefined, params: Params) {
  const input = constant(set, params);
  if (input?.value === null) return true;
  if (set?.type === "QueryParameter" && input) {
    if (Array.isArray(input.value)) return input.value.includes(null);
    // Exact integer arrays may arrive as a single ClickHouse text binding.
    // Never interpret quoted "NULL" in a String array as a missing value.
    return (
      typeof input.value === "string" &&
      /^Array\(Nullable\(U?Int\d+\)\)$/.test(input.type) &&
      /(?:\[|,)\s*NULL\s*(?:,|\])/.test(input.value)
    );
  }
  if (set?.type === "Literal" && (set.value_type === "Tuple" || set.value_type === "Array"))
    return Array.isArray(set.value) && set.value.some((v) => v.value_type === "Null");
  return (
    set?.type === "Function" &&
    (set.name === "tuple" || set.name === "array") &&
    set.arguments.some((v) => constant(v, params)?.value === null)
  );
}

function checkNullTest(
  node: FunctionNode,
  first: FunctionNode,
  column: ResolveColumn,
  setting: Setting,
  params: Params,
  report: Report,
) {
  const [container, key] = first.arguments ?? [];
  if (
    ["least", "greatest"].includes(first.name) &&
    off(setting("least_greatest_legacy_null_behavior")) &&
    first.arguments.some((arg) => nullable(column(arg))) &&
    first.arguments.some((arg) => constant(arg, params)?.value != null || nonNullable(column(arg)))
  ) {
    report(
      "ignored-null-extreme",
      node,
      `${first.name} ignores NULLs with least_greatest_legacy_null_behavior=0. A non-NULL argument prevents a NULL result. Test the nullable input directly.`,
    );
  }
  const input = column(container);
  const type = dataType(input?.data_type);
  const index = constant(key, params);
  if (
    first.name === "arrayElement" &&
    type?.name === "Map" &&
    scalar(type.arguments?.[1]) &&
    index &&
    index.value != null &&
    !index.type.startsWith("Nullable")
  ) {
    report(
      "map-missing-default",
      node,
      "A missing Map key returns the value type's default, not NULL. Test presence with mapContains.",
    );
  }
  if (
    first.name === "arrayElement" &&
    type?.name === "Array" &&
    scalar(type.arguments?.[0]) &&
    index &&
    /^U?Int\d+$/.test(index.type) &&
    Number(index.value) !== 0
  ) {
    report(
      "array-missing-default",
      node,
      "An out-of-bounds array index returns the element default, not NULL. Check the index against length(arr); negative indexes count from the end.",
    );
  }
  if (["arrayFirst", "arrayLast"].includes(first.name)) {
    const array = dataType(column(key)?.data_type);
    if (array?.name !== "Array" || !scalar(array.arguments?.[0])) return;
    report(
      "array-search-default",
      node,
      `${first.name} returns the element default on a miss. Use ${first.name}OrNull if no match should produce NULL.`,
    );
  }
  if (first.name === "indexOf" && type?.name === "Array" && index?.value != null) {
    report(
      "array-index-miss",
      node,
      "indexOf returns 0 when the element is absent. Test for 0 or use has(arr, value).",
    );
  }
  if (
    /^JSONExtract(String|Int|UInt|Float|Bool|Raw)$/.test(first.name) &&
    type?.name === "String" &&
    nonNullable(input) &&
    first.arguments.length > 1 &&
    first.arguments
      .slice(1)
      .every((arg) => /^(String|U?Int\d+)$/.test(constant(arg, params)?.type ?? ""))
  ) {
    report(
      "json-missing-default",
      node,
      `${first.name} returns a default on a missing path, not NULL. Use JSONHas for presence or JSONExtract with a Nullable result type.`,
    );
  }
}

function checkReplacing(
  query: SelectQueryNode,
  table: Table,
  explicitFinal: boolean,
  column: ResolveColumn,
  setting: Setting,
  report: Report,
) {
  const finalSetting = setting("final");
  if (!explicitFinal && off(finalSetting) && !query.group_by) {
    const count = query.select.find(
      (expr) =>
        expr.type === "Function" &&
        expr.name.toLowerCase() === "count" &&
        !expr.is_window_function &&
        (!expr.arguments?.length || expr.arguments[0].type === "Asterisk"),
    );
    if (count)
      report(
        "unmerged-replacing-count",
        count,
        "ReplacingMergeTree can retain several versions until parts merge. If counting current rows, use FINAL or explicitly deduplicate by sorting key.",
        "advice",
      );
  }
  if (
    query.prewhere &&
    (explicitFinal || on(finalSetting)) &&
    off(setting("apply_prewhere_after_final", 0))
  ) {
    const order = table.storage?.order_by;
    const keys = order?.type === "Function" && order.name === "tuple" ? order.arguments : [order];
    if (keys.every((k) => k?.type === "Identifier")) {
      for (const ref of nodes(query.prewhere, true)) {
        if (ref.type !== "Identifier") continue;
        const name = column(ref)?.name;
        if (!name || keys.some((k) => k.name === name)) continue;
        report(
          "prewhere-before-final",
          ref,
          `By default PREWHERE on ${name} runs before FINAL and may hide a newer version. Move the non-key predicate to WHERE.`,
        );
        break;
      }
    }
  }
}

function checkLeftJoin(
  query: SelectQueryNode,
  projections: unknown[],
  source: TablesInSelectQueryElementNode,
  lookup: Lookup,
  nullMode: unknown,
  report: Report,
) {
  const join = source.table_join;
  if (
    join?.kind !== "LEFT" ||
    !join.on ||
    (join.strictness && !["ANY", "ALL"].includes(join.strictness))
  )
    return;
  const right = source.table_expression?.database_and_table_name;
  const columns = lookup(right)?.columns_list?.columns;
  if (!right || !columns) return;
  for (const predicate of nodes([query.where, ...projections], true)) {
    if (predicate.type !== "Function") continue;
    const ref = predicate.arguments?.[0];
    if (ref?.type !== "Identifier" || ref.name_parts?.length !== 2) continue;
    const [alias, name] = ref.name_parts;
    if (alias !== (right.alias ?? right.name)) continue;
    const field = columns.find((c) => c.name === name);
    const type = dataType(field?.data_type);
    if (!field || !type) continue;
    if (
      ["Array", "Map"].includes(type.name) &&
      !field.null_modifier &&
      ["isNull", "isNotNull"].includes(predicate.name)
    ) {
      report(
        "outer-join-collection",
        predicate,
        `${ref.name} has type ${type.name}. Unmatched rows get an empty collection even with join_use_nulls=1. Use LEFT ANTI JOIN for missing matches or test a non-nullable scalar key with join_use_nulls=1.`,
      );
    }
    if (
      nullable(field) &&
      predicate === query.where &&
      predicate.name === "isNull" &&
      join.on.type === "Function" &&
      join.on.name === "equals" &&
      join.on.arguments.every(
        (key) => key.type === "Identifier" && key.name_parts?.length === 2 && key.name !== ref.name,
      )
    ) {
      report(
        "nullable-join-payload",
        predicate,
        `${ref.name} may be NULL on a matched row. To find unmatched rows use LEFT ANTI JOIN rather than testing a nullable payload.`,
        "advice",
      );
    }
    if (!off(nullMode) || !nonNullable(field)) continue;
    if (["isNull", "isNotNull", "coalesce", "ifNull"].includes(predicate.name)) {
      const fix =
        predicate.name === "isNull"
          ? "IS NULL is always false. Use LEFT ANTI JOIN for missing matches"
          : predicate.name === "isNotNull"
            ? "IS NOT NULL is always true. Use INNER JOIN for matches"
            : "The NULL fallback cannot run. Use a nullable projection";
      report(
        "default-filled-left-join",
        predicate,
        `${ref.name} is non-nullable. Unmatched rows get a default with join_use_nulls=0. ${fix}, or request nullable results.`,
      );
    }
    if (predicate.name.toLowerCase() === "count" && !query.where && !query.prewhere) {
      report(
        "count-default-join",
        predicate,
        `count(${ref.name}) includes unmatched rows because join_use_nulls=0 supplies a non-NULL default. Use join_use_nulls=1 to count only matching rows.`,
        "advice",
      );
    }
  }
}
