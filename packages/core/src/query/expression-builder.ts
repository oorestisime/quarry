import type { ExprNode, WindowNode } from "../ast/query";
import type { QueryColumnMap } from "../column-metadata";
import type { ClickHouseParam } from "../param";
import type {
  DatabaseSchema,
  DictionaryAttributeName,
  DictionaryAttributeType,
  ScopeMap,
  SourceName,
  ValidDictionaryName,
} from "../type-utils";
import { escapeSingleQuotedString } from "../utils/string";
import { createValueNode, isQueryLike, toSubqueryExpr } from "./helpers";
import type {
  ArrayColumnRef,
  ColumnRef,
  EmptyableColumnRef,
  ExpressionPredicateValue,
  ParamLike,
  PredicateOperator,
  PredicateValue,
  QualifiedOnly,
  QueryLike,
  RefPredicateOperator,
  ResolveArrayElementType,
  ResolveColumnType,
  ResolvePredicateColumnType,
  StringColumnRef,
} from "./types";

type ScopeColumnMap = Record<string, QueryColumnMap>;

type NonEmpty<T> = readonly [T, ...T[]];

// UInt8 conditions and arbitrary numeric values both select as `number`.
// Keep the distinction on the expression so it never leaks into result rows.
declare const condition: unique symbol;
type Condition<T = number> = Expression<T> & { readonly [condition]: true };
export type PredicateExpression = Condition<number | null> | Expression<boolean | null, unknown>;
type ConditionInput<Scope> = Scope extends QualifiedOnly
  ? PredicateExpression
  : Expression<unknown>;

type LogicalResult<Scope> = Scope extends QualifiedOnly
  ? Condition<number | null>
  : Expression<unknown>;

export interface WindowOptions {
  partitionBy?: readonly Expression<unknown>[];
  orderBy?: readonly { by: Expression<unknown>; direction?: "asc" | "desc" }[];
  rows?: {
    start: number | "unbounded preceding" | "current row";
    end: number | "unbounded following" | "current row";
  };
}

export class Expression<T, Where = T> {
  declare readonly __valueType: T;
  declare readonly __whereType: Where;

  constructor(
    readonly node: ExprNode,
    readonly clickhouseType?: string,
  ) {}

  as<Alias extends string>(alias: Alias): AliasedExpression<T, Alias, Where> {
    return new AliasedExpression(this.node, alias, this.clickhouseType);
  }

  over(options: WindowOptions = {}): Expression<T, Where> {
    if (options.rows) {
      const { start, end } = options.rows;

      for (const bound of [start, end]) {
        if (typeof bound === "number" && !Number.isSafeInteger(bound))
          throw new Error("Window row offsets must be safe integers.");
      }

      if (typeof start !== "number" && start !== "unbounded preceding" && start !== "current row")
        throw new Error("Invalid window frame start.");

      if (typeof end !== "number" && end !== "unbounded following" && end !== "current row")
        throw new Error("Invalid window frame end.");

      const first =
        start === "unbounded preceding" ? -Infinity : start === "current row" ? 0 : start;

      const last = end === "unbounded following" ? Infinity : end === "current row" ? 0 : end;

      if (first > last) throw new Error("Window frame start must not follow its end.");
    }

    const node: WindowNode = {
      kind: "window",
      expression: this.node,
      partitionBy: (options.partitionBy ?? []).map((expr) => expr.node),
      orderBy: (options.orderBy ?? []).map((order) => ({
        expr: order.by.node,
        direction: order.direction === "desc" ? "DESC" : "ASC",
      })),
    };

    if (options.rows) {
      node.rows = { ...options.rows };
    }

    return new Expression(node, this.clickhouseType);
  }
}

export class AliasedExpression<Value, Alias extends string, Where = Value> {
  declare readonly __valueType: Value;
  declare readonly __whereType: Where;

  constructor(
    readonly node: ExprNode,
    readonly alias: Alias,
    readonly clickhouseType?: string,
  ) {}
}

type ArrayInput<Scope extends ScopeMap> =
  | ArrayColumnRef<Scope>
  | Expression<readonly unknown[], unknown>;

type ArrayItem<Scope extends ScopeMap, Input extends ArrayInput<Scope>> =
  ResolveValueInput<Scope, Input> extends readonly (infer Item)[] ? Item : never;

type EmptyableInput<Scope extends ScopeMap> =
  | EmptyableColumnRef<Scope>
  | Expression<string, unknown>
  | Expression<string | null, unknown>
  | Expression<readonly unknown[], unknown>
  | Expression<readonly unknown[] | null, unknown>;

type StringInput<Scope extends ScopeMap> =
  | StringColumnRef<Scope>
  | Expression<string, unknown>
  | Expression<string | null, unknown>;

type StringValueInput =
  | ParamLike<string>
  | ClickHouseParam<string | null>
  | Expression<string, unknown>
  | Expression<string | null, unknown>;

type NumericValueInput = ParamLike<number> | Expression<number, unknown>;

type WideIntegerInput = string | number | bigint;

type ExpressionInput<Scope extends ScopeMap> = ColumnRef<Scope> | Expression<unknown>;

const DATE_TIME_UNITS = {
  NANOSECOND: {
    literal: "nanosecond",
    add: "addNanoseconds",
    subtract: "subtractNanoseconds",
  },
  MICROSECOND: {
    literal: "microsecond",
    add: "addMicroseconds",
    subtract: "subtractMicroseconds",
  },
  MILLISECOND: {
    literal: "millisecond",
    add: "addMilliseconds",
    subtract: "subtractMilliseconds",
  },
  SECOND: {
    literal: "second",
    add: "addSeconds",
    subtract: "subtractSeconds",
  },
  MINUTE: {
    literal: "minute",
    add: "addMinutes",
    subtract: "subtractMinutes",
  },
  HOUR: {
    literal: "hour",
    add: "addHours",
    subtract: "subtractHours",
  },
  DAY: {
    literal: "day",
    add: "addDays",
    subtract: "subtractDays",
  },
  WEEK: {
    literal: "week",
    add: "addWeeks",
    subtract: "subtractWeeks",
  },
  MONTH: {
    literal: "month",
    add: "addMonths",
    subtract: "subtractMonths",
  },
  QUARTER: {
    literal: "quarter",
    add: "addQuarters",
    subtract: "subtractQuarters",
  },
  YEAR: {
    literal: "year",
    add: "addYears",
    subtract: "subtractYears",
  },
} as const;

type DateTimeUnit = keyof typeof DATE_TIME_UNITS;

type DateTimeUnitInput = DateTimeUnit | Lowercase<DateTimeUnit>;

type ValueInput<Scope extends ScopeMap, Value = unknown> =
  | ColumnRef<Scope>
  | Expression<Value, unknown>;

type ResolveValueInput<Scope extends ScopeMap, Value extends ValueInput<Scope>> =
  Value extends ColumnRef<Scope>
    ? ResolveColumnType<Scope, Value>
    : Value extends Expression<infer Result, unknown>
      ? Result
      : never;

type ResolveRefOrExpressionInput<Scope extends ScopeMap, Value> =
  Value extends ColumnRef<Scope>
    ? ResolveColumnType<Scope, Value>
    : Value extends Expression<infer Result, unknown>
      ? Result
      : never;

type ResolveStringValueInput<Value> =
  Value extends ClickHouseParam<infer Result>
    ? Result
    : Value extends Expression<infer Result, unknown>
      ? Result
      : Value extends string
        ? string
        : never;

type MaybeNullable<Result, Output> = null extends Result ? Output | null : Output;

type SumResult<Scope extends ScopeMap, Value extends ValueInput<Scope>> = MaybeNullable<
  ResolveValueInput<Scope, Value>,
  number | string
>;

type ExtremumResult<
  Scope extends ScopeMap,
  Value extends ValueInput<Scope>,
  By extends ValueInput<Scope>,
> = MaybeNullable<ResolveValueInput<Scope, By>, ResolveValueInput<Scope, Value>>;

type CastExpression<Scope extends ScopeMap, Value, Output, Where = Output> = Expression<
  MaybeNullable<ResolveRefOrExpressionInput<Scope, Value>, Output>,
  MaybeNullable<ResolveRefOrExpressionInput<Scope, Value>, Where>
>;

type MaybeNullableFromStringValues<Values extends readonly unknown[], Output> = MaybeNullable<
  { [Index in keyof Values]: ResolveStringValueInput<Values[Index]> }[number],
  Output
>;

type NonNullValue<T> = Exclude<T, null>;

type ComparableValueInput<Value> =
  | NonNullValue<Value>
  | ClickHouseParam<Value>
  | Expression<Value, unknown>;

type FallbackValueInput<Value> =
  | ParamLike<NonNullValue<Value>>
  | Expression<NonNullValue<Value>, unknown>;

type ResolveValueInputs<Scope extends ScopeMap, Values extends readonly ValueInput<Scope>[]> = {
  [Index in keyof Values]: ResolveValueInput<Scope, Values[Index]>;
};

type ConditionalBranches<Scope extends ScopeMap> = NonEmpty<
  readonly [ConditionInput<Scope>, ValueInput<Scope>]
>;

type AllNullable<Types extends readonly unknown[]> = Types extends readonly [
  infer Head,
  ...infer Tail,
]
  ? null extends Head
    ? AllNullable<Tail>
    : false
  : true;

type CoalesceResult<Types extends readonly unknown[]> =
  | Exclude<Types[number], null>
  | (AllNullable<Types> extends true ? null : never);

interface ExpressionBuilderFunctions<Scope extends ScopeMap, Sources extends DatabaseSchema> {
  rowNumber(): Expression<string>;
  rank(): Expression<string>;
  denseRank(): Expression<string>;
  count(value?: ValueInput<Scope>): Expression<string, WideIntegerInput>;
  countIf(condition: ConditionInput<Scope>): Expression<string, WideIntegerInput>;
  now(): Expression<string, string | Date>;
  today(): Expression<string, string | Date>;
  jsonExtractString(
    column: ColumnRef<Scope> | Expression<unknown>,
    key: string,
  ): Expression<string>;
  sum<Value extends ValueInput<Scope>>(value: Value): Expression<SumResult<Scope, Value>>;
  sumIf<Value extends ValueInput<Scope>>(
    value: Value,
    condition: ConditionInput<Scope>,
  ): Expression<SumResult<Scope, Value>>;
  avg(value: ValueInput<Scope>): Expression<number | null>;
  avgIf(value: ValueInput<Scope>, condition: ConditionInput<Scope>): Expression<number | null>;
  min<Value extends ValueInput<Scope>>(value: Value): Expression<ResolveValueInput<Scope, Value>>;
  max<Value extends ValueInput<Scope>>(value: Value): Expression<ResolveValueInput<Scope, Value>>;
  uniq(value: ValueInput<Scope>): Expression<string, WideIntegerInput>;
  uniqExact(value: ValueInput<Scope>): Expression<string, WideIntegerInput>;
  uniqIf(
    value: ValueInput<Scope>,
    condition: ConditionInput<Scope>,
  ): Expression<string, WideIntegerInput>;
  groupArray<Value extends ValueInput<Scope>>(
    value: Value,
  ): Expression<NonNullValue<ResolveValueInput<Scope, Value>>[]>;
  any<Value extends ValueInput<Scope>>(value: Value): Expression<ResolveValueInput<Scope, Value>>;
  anyLast<Value extends ValueInput<Scope>>(
    value: Value,
  ): Expression<ResolveValueInput<Scope, Value>>;
  argMin<Value extends ValueInput<Scope>, By extends ValueInput<Scope> = ValueInput<Scope>>(
    value: Value,
    by: By,
  ): Expression<ExtremumResult<Scope, Value, By>>;
  argMax<Value extends ValueInput<Scope>, By extends ValueInput<Scope> = ValueInput<Scope>>(
    value: Value,
    by: By,
  ): Expression<ExtremumResult<Scope, Value, By>>;
  quantile(level: number, value: ValueInput<Scope>): Expression<number | null>;
  quantileExactOrNull<Value extends ValueInput<Scope>>(
    level: number,
    value: Value,
  ): Expression<ResolveValueInput<Scope, Value> | null>;
  toInt32<Value extends ExpressionInput<Scope>>(value: Value): CastExpression<Scope, Value, number>;
  toInt64<Value extends ExpressionInput<Scope>>(
    value: Value,
  ): CastExpression<Scope, Value, string, WideIntegerInput>;
  toUInt32<Value extends ExpressionInput<Scope>>(
    value: Value,
  ): CastExpression<Scope, Value, number>;
  toUInt64<Value extends ExpressionInput<Scope>>(
    value: Value,
  ): CastExpression<Scope, Value, string, WideIntegerInput>;
  toFloat32<Value extends ExpressionInput<Scope>>(
    value: Value,
  ): CastExpression<Scope, Value, number>;
  toFloat64<Value extends ExpressionInput<Scope>>(
    value: Value,
  ): CastExpression<Scope, Value, number>;
  toDate<Value extends ExpressionInput<Scope>>(
    value: Value,
  ): CastExpression<Scope, Value, string, string | Date>;
  toDateTime<Value extends ExpressionInput<Scope>>(
    value: Value,
  ): CastExpression<Scope, Value, string, string | Date>;
  toDateTime64<Value extends ExpressionInput<Scope>>(
    value: Value,
    precision: number,
  ): CastExpression<Scope, Value, string, string | Date>;
  /** Requires DateTime64. For DateTime or text, use toDateTime64(value, 3) first. */
  toUnixTimestamp64Milli<Value extends StringInput<Scope>>(
    value: Value,
  ): CastExpression<Scope, Value, string, WideIntegerInput>;
  toStartOfMonth(value: ExpressionInput<Scope>): Expression<string>;
  toStartOfWeek(value: ExpressionInput<Scope>): Expression<string>;
  toStartOfDay(value: ExpressionInput<Scope>): Expression<string>;
  toStartOfYear(value: ExpressionInput<Scope>): Expression<string>;
  formatDateTime(value: ExpressionInput<Scope>, format: string): Expression<string>;
  age<Start extends StringInput<Scope>, End extends StringInput<Scope>>(
    unit: DateTimeUnitInput,
    start: Start,
    end: End,
  ): CastExpression<Scope, Start | End, string, WideIntegerInput>;
  dateDiff(
    unit: DateTimeUnitInput,
    start: ExpressionInput<Scope>,
    end: ExpressionInput<Scope>,
  ): Expression<string>;
  dateAdd(
    unit: DateTimeUnitInput,
    amount: NumericValueInput,
    value: ExpressionInput<Scope>,
  ): Expression<string>;
  dateSub(
    unit: DateTimeUnitInput,
    amount: NumericValueInput,
    value: ExpressionInput<Scope>,
  ): Expression<string>;
  toYYYYMM(value: ExpressionInput<Scope>): Expression<number>;
  toYYYYMMDD(value: ExpressionInput<Scope>): Expression<number>;
  toString<Value extends ExpressionInput<Scope>>(
    value: Value,
  ): CastExpression<Scope, Value, string>;
  toDecimal64<Value extends ExpressionInput<Scope>>(
    value: Value,
    scale: number,
  ): CastExpression<Scope, Value, number>;
  toDecimal128<Value extends ExpressionInput<Scope>>(
    value: Value,
    scale: number,
  ): CastExpression<Scope, Value, number>;
  tuple<Values extends NonEmpty<ValueInput<Scope>>>(
    ...values: Values
  ): Expression<ResolveValueInputs<Scope, Values>>;
  splitByChar<Value extends StringInput<Scope>>(
    separator: string,
    value: Value & (null extends ResolveValueInput<Scope, Value> ? never : unknown),
  ): Expression<string[]>;
  arrayElement<Input extends ArrayInput<Scope>>(
    array: Input,
    index: number,
  ): Expression<ArrayItem<Scope, Input>>;
  has<Ref extends ArrayColumnRef<Scope>>(
    array: Ref,
    element:
      | ParamLike<ResolveArrayElementType<Scope, Ref>>
      | Expression<ResolveArrayElementType<Scope, Ref>, unknown>,
  ): Condition;
  has<Element>(
    array: Expression<readonly Element[], unknown>,
    element: ParamLike<Element> | Expression<Element, unknown>,
  ): Condition;
  hasAny<Ref extends ArrayColumnRef<Scope>>(
    array: Ref,
    elements:
      | ParamLike<readonly ResolveArrayElementType<Scope, Ref>[]>
      | Expression<readonly ResolveArrayElementType<Scope, Ref>[], unknown>,
  ): Condition;
  hasAny<Element>(
    array: Expression<readonly Element[], unknown>,
    elements: ParamLike<readonly Element[]> | Expression<readonly Element[], unknown>,
  ): Condition;
  hasAll<Ref extends ArrayColumnRef<Scope>>(
    array: Ref,
    elements:
      | ParamLike<readonly ResolveArrayElementType<Scope, Ref>[]>
      | Expression<readonly ResolveArrayElementType<Scope, Ref>[], unknown>,
  ): Condition;
  hasAll<Element>(
    array: Expression<readonly Element[], unknown>,
    elements: ParamLike<readonly Element[]> | Expression<readonly Element[], unknown>,
  ): Condition;
  length<Ref extends ArrayColumnRef<Scope>>(array: Ref): Expression<string>;
  length<Element>(array: Expression<readonly Element[], unknown>): Expression<string>;
  isNull<Value extends ValueInput<Scope>>(value: Value): Condition;
  isNotNull<Value extends ValueInput<Scope>>(value: Value): Condition;
  nullIf<Value extends ValueInput<Scope>>(
    value: Value,
    nullValue: ComparableValueInput<ResolveValueInput<Scope, Value>>,
  ): Expression<ResolveValueInput<Scope, Value> | null>;
  coalesce<Values extends readonly [ValueInput<Scope>, ValueInput<Scope>, ...ValueInput<Scope>[]]>(
    ...values: Values
  ): Expression<CoalesceResult<ResolveValueInputs<Scope, Values>>>;
  ifNull<Value extends ValueInput<Scope>>(
    value: Value,
    defaultValue: FallbackValueInput<ResolveValueInput<Scope, Value>>,
  ): Expression<NonNullValue<ResolveValueInput<Scope, Value>>>;
  empty<Value extends EmptyableInput<Scope>>(
    value: Value,
  ): Condition<MaybeNullable<ResolveRefOrExpressionInput<Scope, Value>, number>>;
  notEmpty<Value extends EmptyableInput<Scope>>(
    value: Value,
  ): Condition<MaybeNullable<ResolveRefOrExpressionInput<Scope, Value>, number>>;
  position<Value extends StringInput<Scope>, Needle extends StringValueInput>(
    value: Value,
    needle: Needle,
  ): Expression<
    MaybeNullable<ResolveValueInput<Scope, Value> | ResolveStringValueInput<Needle>, string>
  >;
  like<Value extends StringInput<Scope>, Pattern extends StringValueInput>(
    value: Value,
    pattern: Pattern,
  ): Condition<
    MaybeNullable<
      ResolveRefOrExpressionInput<Scope, Value> | ResolveStringValueInput<Pattern>,
      number
    >
  >;
  ilike<Value extends StringInput<Scope>, Pattern extends StringValueInput>(
    value: Value,
    pattern: Pattern,
  ): Condition<
    MaybeNullable<
      ResolveRefOrExpressionInput<Scope, Value> | ResolveStringValueInput<Pattern>,
      number
    >
  >;
  concat<Parts extends readonly [StringValueInput, StringValueInput, ...StringValueInput[]]>(
    ...parts: Parts
  ): Expression<MaybeNullableFromStringValues<Parts, string>>;
  lower<Value extends StringInput<Scope>>(
    value: Value,
  ): Expression<MaybeNullable<ResolveRefOrExpressionInput<Scope, Value>, string>>;
  upper<Value extends StringInput<Scope>>(
    value: Value,
  ): Expression<MaybeNullable<ResolveRefOrExpressionInput<Scope, Value>, string>>;
  substring<Value extends StringInput<Scope>>(
    value: Value,
    offset: NumericValueInput,
    length: NumericValueInput,
  ): Expression<MaybeNullable<ResolveRefOrExpressionInput<Scope, Value>, string>>;
  trimBoth<Value extends StringInput<Scope>>(
    value: Value,
  ): Expression<MaybeNullable<ResolveRefOrExpressionInput<Scope, Value>, string>>;
  trimLeft<Value extends StringInput<Scope>>(
    value: Value,
  ): Expression<MaybeNullable<ResolveRefOrExpressionInput<Scope, Value>, string>>;
  trimRight<Value extends StringInput<Scope>>(
    value: Value,
  ): Expression<MaybeNullable<ResolveRefOrExpressionInput<Scope, Value>, string>>;
  if<Then extends ValueInput<Scope>, Else extends ValueInput<Scope>>(
    condition: ConditionInput<Scope>,
    then: Then,
    elseValue: Else,
  ): Expression<ResolveValueInput<Scope, Then> | ResolveValueInput<Scope, Else>>;
  multiIf<const Branches extends ConditionalBranches<Scope>, Else extends ValueInput<Scope>>(
    branches: Branches,
    fallback: Else,
  ): Expression<ResolveValueInput<Scope, Branches[number][1] | Else>>;
  least<Values extends readonly [ValueInput<Scope>, ...ValueInput<Scope>[]]>(
    ...values: Values
  ): Expression<ResolveValueInputs<Scope, Values>[number]>;
  greatest<Values extends readonly [ValueInput<Scope>, ...ValueInput<Scope>[]]>(
    ...values: Values
  ): Expression<ResolveValueInputs<Scope, Values>[number]>;
  ceil<Value extends ValueInput<Scope>>(value: Value): Expression<ResolveValueInput<Scope, Value>>;
  floor<Value extends ValueInput<Scope>>(value: Value): Expression<ResolveValueInput<Scope, Value>>;
  countDistinct(value: ValueInput<Scope>): Expression<string>;
  now64(precision: number): Expression<string, string | Date>;
  toUInt8<Value extends ExpressionInput<Scope>>(
    value: Value,
  ): Condition<MaybeNullable<ResolveRefOrExpressionInput<Scope, Value>, number>>;
  toYear(value: ExpressionInput<Scope>): Expression<number>;
  toMonth(value: ExpressionInput<Scope>): Expression<number>;
  dictGet<Dict extends SourceName<Sources>, Attr extends DictionaryAttributeName<Sources, Dict>>(
    dictName: Dict & ValidDictionaryName<Sources, Dict>,
    attrName: Attr,
    key: ExpressionInput<Scope> | readonly ExpressionInput<Scope>[],
    rangeDate?: ExpressionInput<Scope>,
  ): Expression<DictionaryAttributeType<Sources, Dict, Attr>>;
  dictGetOrDefault<
    Dict extends SourceName<Sources>,
    Attr extends DictionaryAttributeName<Sources, Dict>,
  >(
    dictName: Dict & ValidDictionaryName<Sources, Dict>,
    attrName: Attr,
    key: ExpressionInput<Scope> | readonly ExpressionInput<Scope>[],
    defaultValue:
      | ParamLike<DictionaryAttributeType<Sources, Dict, Attr>>
      | Expression<DictionaryAttributeType<Sources, Dict, Attr>, unknown>,
    rangeDate?: ExpressionInput<Scope>,
  ): Expression<DictionaryAttributeType<Sources, Dict, Attr>>;
  dictHas<Dict extends SourceName<Sources>>(
    dictName: Dict & ValidDictionaryName<Sources, Dict>,
    key: ExpressionInput<Scope> | readonly ExpressionInput<Scope>[],
    rangeDate?: ExpressionInput<Scope>,
  ): Condition;
}

type ComparisonValue<Scope, Value, Op extends PredicateOperator> = Scope extends QualifiedOnly
  ?
      | PredicateValue<Value, Op>
      | Expression<Op extends "in" | "not in" ? readonly Value[] : Value | null, unknown>
  : ExpressionPredicateValue<Value, Op> | Expression<Value>;

type Compatible<Left, Right> = unknown extends Right
  ? never
  : NonNullValue<Right> extends NonNullValue<Left>
    ? unknown
    : NonNullValue<Left> extends NonNullValue<Right>
      ? unknown
      : never;

type ComparableRef<
  Scope extends ScopeMap,
  Left extends ColumnRef<Scope>,
  Right extends ColumnRef<Scope>,
> = Scope extends QualifiedOnly
  ? Compatible<ResolvePredicateColumnType<Scope, Left>, ResolveColumnType<Scope, Right>>
  : Right;

export class ExpressionBuilder<Scope extends ScopeMap, Sources extends DatabaseSchema = {}> {
  /** A consuming query may add sources, but must include the predicate's row. */
  declare readonly __scope: Scope;

  constructor(private readonly scopeColumns?: ScopeColumnMap | undefined) {}

  ref<Ref extends ColumnRef<Scope>>(
    ref: Ref,
  ): Expression<ResolveColumnType<Scope, Ref>, ResolvePredicateColumnType<Scope, Ref>> {
    return new Expression({ kind: "ref", name: ref }, this.resolveClickHouseType(ref));
  }

  val(value: ClickHouseParam<number> & { readonly clickhouseType: "UInt8" }): Condition;
  val<T>(value: ParamLike<T>): Expression<T>;
  val<T>(value: ParamLike<T>): Expression<T> {
    const node = createValueNode(value);

    return new Expression(node, node.clickhouseType);
  }

  raw<T = unknown>(sql: string): Expression<T> {
    return new Expression({ kind: "raw", sql });
  }

  cmp<Ref extends ColumnRef<Scope>, Right>(
    left: Ref,
    operator: RefPredicateOperator,
    right: Expression<Right, unknown> &
      (Scope extends QualifiedOnly
        ? Compatible<ResolvePredicateColumnType<Scope, Ref>, Right>
        : never),
  ): Condition;
  cmp<Ref extends ColumnRef<Scope>, Operator extends PredicateOperator>(
    left: Ref,
    operator: Operator,
    right: ComparisonValue<Scope, ResolvePredicateColumnType<Scope, Ref>, Operator> | QueryLike,
  ): Condition;
  cmp<Value, Operator extends PredicateOperator>(
    left: Expression<Value>,
    operator: Operator,
    right: ComparisonValue<Scope, Value, Operator> | QueryLike,
  ): Condition;
  cmp(
    left: ColumnRef<Scope> | Expression<unknown>,
    operator: PredicateOperator,
    right: unknown,
  ): Expression<number> {
    return new Expression({
      kind: "binary",
      left: this.toExpr(left),
      op: operator.toUpperCase(),
      right: this.toPredicateRightExpr(right),
    });
  }

  readonly fn: ExpressionBuilderFunctions<Scope, Sources> = {
    rowNumber: () => this.callFunction<string>("row_number", [], "UInt64"),
    rank: () => this.callFunction<string>("rank", [], "UInt64"),
    denseRank: () => this.callFunction<string>("dense_rank", [], "UInt64"),
    count: (value?: ValueInput<Scope>) =>
      this.callFunction<string, WideIntegerInput>(
        "count",
        value === undefined ? [] : [this.toExpr(value)],
        "UInt64",
      ),
    countIf: (condition: Expression<unknown>) =>
      this.callFunction<string, string | number | bigint>("countIf", [condition.node], "UInt64"),
    now: () => this.callFunction<string, string | Date>("now", [], "DateTime"),
    today: () => this.callFunction<string, string | Date>("today", [], "Date"),
    jsonExtractString: (column: ColumnRef<Scope> | Expression<unknown>, key: string) =>
      this.callFunction<string>(
        "JSONExtractString",
        [this.toExpr(column), this.toStringLiteral(key)],
        "String",
      ),
    sum: <Value extends ValueInput<Scope>>(value: Value) =>
      this.callFunction<SumResult<Scope, Value>>("sum", [this.toExpr(value)]),
    sumIf: <Value extends ValueInput<Scope>>(value: Value, condition: Expression<unknown>) =>
      this.callFunction<SumResult<Scope, Value>>("sumIf", [this.toExpr(value), condition.node]),
    avg: (value: ValueInput<Scope>) =>
      this.callFunction<number | null>("avg", [this.toExpr(value)], "Float64"),
    avgIf: (value: ValueInput<Scope>, condition: Expression<unknown>) =>
      this.callFunction<number | null>("avgIf", [this.toExpr(value), condition.node], "Float64"),
    min: <Value extends ValueInput<Scope>>(value: Value) =>
      this.callFunction<ResolveValueInput<Scope, Value>, ResolveValueInput<Scope, Value>>(
        "min",
        [this.toExpr(value)],
        this.resolveValueClickHouseType(value),
      ),
    max: <Value extends ValueInput<Scope>>(value: Value) =>
      this.callFunction<ResolveValueInput<Scope, Value>, ResolveValueInput<Scope, Value>>(
        "max",
        [this.toExpr(value)],
        this.resolveValueClickHouseType(value),
      ),
    uniq: (value: ValueInput<Scope>) =>
      this.callFunction<string, string | number | bigint>("uniq", [this.toExpr(value)], "UInt64"),
    uniqExact: (value: ValueInput<Scope>) =>
      this.callFunction<string, string | number | bigint>(
        "uniqExact",
        [this.toExpr(value)],
        "UInt64",
      ),
    uniqIf: (value: ValueInput<Scope>, condition: Expression<unknown>) =>
      this.callFunction<string, string | number | bigint>(
        "uniqIf",
        [this.toExpr(value), condition.node],
        "UInt64",
      ),
    groupArray: <Value extends ValueInput<Scope>>(value: Value) =>
      this.callFunction<NonNullValue<ResolveValueInput<Scope, Value>>[]>(
        "groupArray",
        [this.toExpr(value)],
        this.resolveArrayClickHouseType(value),
      ),
    any: <Value extends ValueInput<Scope>>(value: Value) =>
      this.callFunction<ResolveValueInput<Scope, Value>, ResolveValueInput<Scope, Value>>(
        "any",
        [this.toExpr(value)],
        this.resolveValueClickHouseType(value),
      ),
    anyLast: <Value extends ValueInput<Scope>>(value: Value) =>
      this.callFunction<ResolveValueInput<Scope, Value>, ResolveValueInput<Scope, Value>>(
        "anyLast",
        [this.toExpr(value)],
        this.resolveValueClickHouseType(value),
      ),
    argMin: <Value extends ValueInput<Scope>, By extends ValueInput<Scope>>(value: Value, by: By) =>
      this.callFunction<ExtremumResult<Scope, Value, By>>(
        "argMin",
        [this.toExpr(value), this.toExpr(by)],
        this.resolveExtremumType(value, by),
      ),
    argMax: <Value extends ValueInput<Scope>, By extends ValueInput<Scope>>(value: Value, by: By) =>
      this.callFunction<ExtremumResult<Scope, Value, By>>(
        "argMax",
        [this.toExpr(value), this.toExpr(by)],
        this.resolveExtremumType(value, by),
      ),
    quantile: (level: number, value: ValueInput<Scope>) =>
      this.callParametricFunction<number | null>(
        "quantile",
        [this.quantileLevel(level)],
        [this.toExpr(value)],
        "Float64",
      ),
    quantileExactOrNull: <Value extends ValueInput<Scope>>(level: number, value: Value) =>
      this.callParametricFunction<ResolveValueInput<Scope, Value> | null>(
        "quantileExactOrNull",
        [this.quantileLevel(level)],
        [this.toExpr(value)],
      ),
    toInt32: <Value extends ExpressionInput<Scope>>(value: Value) =>
      this.callCastFunction<number, Value>("toInt32", value, "Int32"),
    toInt64: <Value extends ExpressionInput<Scope>>(value: Value) =>
      this.callCastFunction<string, Value, WideIntegerInput>("toInt64", value, "Int64"),
    toUInt32: <Value extends ExpressionInput<Scope>>(value: Value) =>
      this.callCastFunction<number, Value>("toUInt32", value, "UInt32"),
    toUInt64: <Value extends ExpressionInput<Scope>>(value: Value) =>
      this.callCastFunction<string, Value, WideIntegerInput>("toUInt64", value, "UInt64"),
    toFloat32: <Value extends ExpressionInput<Scope>>(value: Value) =>
      this.callCastFunction<number, Value>("toFloat32", value, "Float32"),
    toFloat64: <Value extends ExpressionInput<Scope>>(value: Value) =>
      this.callCastFunction<number, Value>("toFloat64", value, "Float64"),
    toDate: <Value extends ExpressionInput<Scope>>(value: Value) =>
      this.callCastFunction<string, Value, string | Date>("toDate", value, "Date"),
    toDateTime: <Value extends ExpressionInput<Scope>>(value: Value) =>
      this.callCastFunction<string, Value, string | Date>("toDateTime", value, "DateTime"),
    toDateTime64: <Value extends ExpressionInput<Scope>>(value: Value, precision: number) =>
      this.callCastFunction<string, Value, string | Date>(
        "toDateTime64",
        value,
        `DateTime64(${precision})`,
        [this.toIntegerLiteral(precision, "DateTime64 precision", 9)],
      ),
    toUnixTimestamp64Milli: <Value extends StringInput<Scope>>(value: Value) => {
      const type = this.resolveExpressionClickHouseType(value);
      if (type && !/^(?:LowCardinality\()?(?:Nullable\()?DateTime64(?:\(|\)|$)/.test(type)) {
        throw new TypeError(
          "toUnixTimestamp64Milli requires DateTime64. Use toDateTime64(value, 3) first.",
        );
      }
      return this.callCastFunction<string, Value, WideIntegerInput>(
        "toUnixTimestamp64Milli",
        value,
        "Int64",
      );
    },
    toStartOfMonth: (value: ExpressionInput<Scope>) =>
      this.callFunction<string>("toStartOfMonth", [this.toExpr(value)]),
    toStartOfWeek: (value: ExpressionInput<Scope>) =>
      this.callFunction<string>("toStartOfWeek", [this.toExpr(value)]),
    toStartOfDay: (value: ExpressionInput<Scope>) =>
      this.callFunction<string>("toStartOfDay", [this.toExpr(value)]),
    toStartOfYear: (value: ExpressionInput<Scope>) =>
      this.callFunction<string>("toStartOfYear", [this.toExpr(value)]),
    formatDateTime: (value: ExpressionInput<Scope>, format: string) =>
      this.callFunction<string>(
        "formatDateTime",
        [this.toExpr(value), this.toStringLiteral(format)],
        "String",
      ),
    age: <Start extends StringInput<Scope>, End extends StringInput<Scope>>(
      unit: DateTimeUnitInput,
      start: Start,
      end: End,
    ) => {
      const nullable = [start, end].some((value) =>
        this.resolveExpressionClickHouseType(value)?.includes("Nullable("),
      );
      return this.callFunction<
        MaybeNullable<ResolveRefOrExpressionInput<Scope, Start | End>, string>,
        MaybeNullable<ResolveRefOrExpressionInput<Scope, Start | End>, WideIntegerInput>
      >(
        "age",
        [this.toDateTimeUnitLiteral(unit), this.toExpr(start), this.toExpr(end)],
        nullable ? "Nullable(Int64)" : "Int64",
      );
    },
    dateDiff: (
      unit: DateTimeUnitInput,
      start: ExpressionInput<Scope>,
      end: ExpressionInput<Scope>,
    ) =>
      this.callFunction<string>(
        "dateDiff",
        [this.toDateTimeUnitLiteral(unit), this.toExpr(start), this.toExpr(end)],
        "Int64",
      ),
    dateAdd: (unit: DateTimeUnitInput, amount: NumericValueInput, value: ExpressionInput<Scope>) =>
      this.callFunction<string>(
        this.toDateTimeUnit(unit).add,
        [this.toExpr(value), this.toValueExpr(amount)],
        this.resolveExpressionClickHouseType(value),
      ),
    dateSub: (unit: DateTimeUnitInput, amount: NumericValueInput, value: ExpressionInput<Scope>) =>
      this.callFunction<string>(
        this.toDateTimeUnit(unit).subtract,
        [this.toExpr(value), this.toValueExpr(amount)],
        this.resolveExpressionClickHouseType(value),
      ),
    toYYYYMM: (value: ExpressionInput<Scope>) =>
      this.callFunction<number>("toYYYYMM", [this.toExpr(value)], "UInt32"),
    toYYYYMMDD: (value: ExpressionInput<Scope>) =>
      this.callFunction<number>("toYYYYMMDD", [this.toExpr(value)], "UInt32"),
    toString: <Value extends ExpressionInput<Scope>>(value: Value) =>
      this.callCastFunction<string, Value>("toString", value, "String"),
    toDecimal64: <Value extends ExpressionInput<Scope>>(value: Value, scale: number) =>
      this.callCastFunction<number, Value>("toDecimal64", value, `Decimal64(${scale})`, [
        this.toIntegerLiteral(scale, "Decimal64 scale", 18),
      ]),
    toDecimal128: <Value extends ExpressionInput<Scope>>(value: Value, scale: number) =>
      this.callCastFunction<number, Value>("toDecimal128", value, `Decimal128(${scale})`, [
        this.toIntegerLiteral(scale, "Decimal128 scale", 38),
      ]),
    tuple: <Values extends NonEmpty<ValueInput<Scope>>>(...values: Values) => {
      if (!values.length) throw new Error("tuple requires at least one value.");
      return this.callFunction<ResolveValueInputs<Scope, Values>>(
        "tuple",
        values.map((value) => this.toExpr(value)),
      );
    },
    splitByChar: (separator: string, value: StringInput<Scope>) => {
      if (separator.length !== 1 || separator.charCodeAt(0) > 127)
        throw new Error("splitByChar requires a single-byte separator.");
      return this.callFunction<string[]>(
        "splitByChar",
        [createValueNode(separator), this.toExpr(value)],
        "Array(String)",
      );
    },
    arrayElement: <Input extends ArrayInput<Scope>>(array: Input, index: number) => {
      if (!Number.isSafeInteger(index) || index === 0)
        throw new Error("Array indices must be nonzero safe integers.");
      return this.callFunction<ArrayItem<Scope, Input>>("arrayElement", [
        this.toExpr(array),
        createValueNode(index),
      ]);
    },
    has: (array: ArrayInput<Scope>, element: ParamLike<unknown> | Expression<unknown>) =>
      this.callCondition("has", [this.toExpr(array), this.toValueExpr(element)]),
    hasAny: (
      array: ArrayInput<Scope>,
      elements: ParamLike<readonly unknown[]> | Expression<readonly unknown[], unknown>,
    ) => this.callCondition("hasAny", [this.toExpr(array), this.toValueExpr(elements)]),
    hasAll: (
      array: ArrayInput<Scope>,
      elements: ParamLike<readonly unknown[]> | Expression<readonly unknown[], unknown>,
    ) => this.callCondition("hasAll", [this.toExpr(array), this.toValueExpr(elements)]),
    length: (array: ArrayInput<Scope>) =>
      this.callFunction<string>("length", [this.toExpr(array)], "UInt64"),
    isNull: <Value extends ValueInput<Scope>>(value: Value) =>
      this.callCondition("isNull", [this.toExpr(value)]),
    isNotNull: <Value extends ValueInput<Scope>>(value: Value) =>
      this.callCondition("isNotNull", [this.toExpr(value)]),
    nullIf: <Value extends ValueInput<Scope>>(
      value: Value,
      nullValue: ComparableValueInput<ResolveValueInput<Scope, Value>>,
    ) =>
      this.callFunction<ResolveValueInput<Scope, Value> | null>(
        "nullIf",
        [this.toExpr(value), this.toValueExpr(nullValue)],
        this.resolveNullableClickHouseType(value),
      ),
    coalesce: <
      Values extends readonly [ValueInput<Scope>, ValueInput<Scope>, ...ValueInput<Scope>[]],
    >(
      ...values: Values
    ) =>
      this.callFunction<CoalesceResult<ResolveValueInputs<Scope, Values>>>(
        "coalesce",
        values.map((value) => this.toExpr(value)),
      ),
    ifNull: <Value extends ValueInput<Scope>>(
      value: Value,
      defaultValue: FallbackValueInput<ResolveValueInput<Scope, Value>>,
    ) =>
      this.callFunction<NonNullValue<ResolveValueInput<Scope, Value>>>("ifNull", [
        this.toExpr(value),
        this.toValueExpr(defaultValue),
      ]),
    empty: <Value extends EmptyableInput<Scope>>(value: Value) =>
      this.callCondition<MaybeNullable<ResolveRefOrExpressionInput<Scope, Value>, number>>(
        "empty",
        [this.toExpr(value)],
        this.resolveMaybeNullableUInt8Type(value),
      ),
    notEmpty: <Value extends EmptyableInput<Scope>>(value: Value) =>
      this.callCondition<MaybeNullable<ResolveRefOrExpressionInput<Scope, Value>, number>>(
        "notEmpty",
        [this.toExpr(value)],
        this.resolveMaybeNullableUInt8Type(value),
      ),
    position: <Value extends StringInput<Scope>, Needle extends StringValueInput>(
      value: Value,
      needle: Needle,
    ) =>
      this.callFunction<
        MaybeNullable<ResolveValueInput<Scope, Value> | ResolveStringValueInput<Needle>, string>
      >("position", [this.toExpr(value), this.toValueExpr(needle)]),
    like: <Value extends StringInput<Scope>, Pattern extends StringValueInput>(
      value: Value,
      pattern: Pattern,
    ) =>
      this.callCondition<
        MaybeNullable<
          ResolveRefOrExpressionInput<Scope, Value> | ResolveStringValueInput<Pattern>,
          number
        >
      >(
        "like",
        [this.toExpr(value), this.toValueExpr(pattern)],
        this.resolveMaybeNullableUInt8Type(value),
      ),
    ilike: <Value extends StringInput<Scope>, Pattern extends StringValueInput>(
      value: Value,
      pattern: Pattern,
    ) =>
      this.callCondition<
        MaybeNullable<
          ResolveRefOrExpressionInput<Scope, Value> | ResolveStringValueInput<Pattern>,
          number
        >
      >(
        "ilike",
        [this.toExpr(value), this.toValueExpr(pattern)],
        this.resolveMaybeNullableUInt8Type(value),
      ),
    concat: <Parts extends readonly [StringValueInput, StringValueInput, ...StringValueInput[]]>(
      ...parts: Parts
    ) =>
      this.callFunction<MaybeNullableFromStringValues<Parts, string>>(
        "concat",
        parts.map((part) => this.toValueExpr(part)),
        "String",
      ),
    lower: <Value extends StringInput<Scope>>(value: Value) =>
      this.callFunction<MaybeNullable<ResolveRefOrExpressionInput<Scope, Value>, string>>(
        "lower",
        [this.toExpr(value)],
        this.resolveMaybeNullableStringType(value),
      ),
    upper: <Value extends StringInput<Scope>>(value: Value) =>
      this.callFunction<MaybeNullable<ResolveRefOrExpressionInput<Scope, Value>, string>>(
        "upper",
        [this.toExpr(value)],
        this.resolveMaybeNullableStringType(value),
      ),
    substring: <Value extends StringInput<Scope>>(
      value: Value,
      offset: NumericValueInput,
      length: NumericValueInput,
    ) =>
      this.callFunction<MaybeNullable<ResolveRefOrExpressionInput<Scope, Value>, string>>(
        "substring",
        [this.toExpr(value), this.toValueExpr(offset), this.toValueExpr(length)],
        this.resolveMaybeNullableStringType(value),
      ),
    trimBoth: <Value extends StringInput<Scope>>(value: Value) =>
      this.callFunction<MaybeNullable<ResolveRefOrExpressionInput<Scope, Value>, string>>(
        "trimBoth",
        [this.toExpr(value)],
        this.resolveMaybeNullableStringType(value),
      ),
    trimLeft: <Value extends StringInput<Scope>>(value: Value) =>
      this.callFunction<MaybeNullable<ResolveRefOrExpressionInput<Scope, Value>, string>>(
        "trimLeft",
        [this.toExpr(value)],
        this.resolveMaybeNullableStringType(value),
      ),
    trimRight: <Value extends StringInput<Scope>>(value: Value) =>
      this.callFunction<MaybeNullable<ResolveRefOrExpressionInput<Scope, Value>, string>>(
        "trimRight",
        [this.toExpr(value)],
        this.resolveMaybeNullableStringType(value),
      ),
    if: <Then extends ValueInput<Scope>, Else extends ValueInput<Scope>>(
      condition: Expression<unknown>,
      then: Then,
      elseValue: Else,
    ) =>
      this.callFunction<ResolveValueInput<Scope, Then> | ResolveValueInput<Scope, Else>>("if", [
        condition.node,
        this.toExpr(then),
        this.toExpr(elseValue),
      ]),
    multiIf: <const Branches extends ConditionalBranches<Scope>, Else extends ValueInput<Scope>>(
      branches: Branches,
      fallback: Else,
    ) => {
      if (!branches.length) throw new Error("multiIf requires at least one branch.");
      const args = branches.flatMap(([condition, value]) => [condition.node, this.toExpr(value)]);
      args.push(this.toExpr(fallback));
      return this.callFunction<ResolveValueInput<Scope, Branches[number][1] | Else>>(
        "multiIf",
        args,
      );
    },
    least: <Values extends readonly [ValueInput<Scope>, ...ValueInput<Scope>[]]>(
      ...values: Values
    ) =>
      this.callFunction<ResolveValueInputs<Scope, Values>[number]>(
        "least",
        values.map((value) => this.toExpr(value)),
      ),
    greatest: <Values extends readonly [ValueInput<Scope>, ...ValueInput<Scope>[]]>(
      ...values: Values
    ) =>
      this.callFunction<ResolveValueInputs<Scope, Values>[number]>(
        "greatest",
        values.map((value) => this.toExpr(value)),
      ),
    ceil: <Value extends ValueInput<Scope>>(value: Value) =>
      this.callFunction<ResolveValueInput<Scope, Value>>(
        "ceil",
        [this.toExpr(value)],
        this.resolveValueClickHouseType(value),
      ),
    floor: <Value extends ValueInput<Scope>>(value: Value) =>
      this.callFunction<ResolveValueInput<Scope, Value>>(
        "floor",
        [this.toExpr(value)],
        this.resolveValueClickHouseType(value),
      ),
    countDistinct: (value: ValueInput<Scope>) =>
      this.callFunction<string, never>("countDistinct", [this.toExpr(value)], "UInt64"),
    now64: (precision: number) =>
      this.callFunction<string, string | Date>(
        "now64",
        [this.toIntegerLiteral(precision, "now64 precision", 9)],
        `DateTime64(${precision})`,
      ),
    toUInt8: <Value extends ExpressionInput<Scope>>(value: Value) =>
      this.callCastFunction<number, Value>("toUInt8", value, "UInt8") as Condition<
        MaybeNullable<ResolveRefOrExpressionInput<Scope, Value>, number>
      >,
    toYear: (value: ExpressionInput<Scope>) =>
      this.callFunction<number>("toYear", [this.toExpr(value)], "UInt16"),
    toMonth: (value: ExpressionInput<Scope>) =>
      this.callFunction<number>("toMonth", [this.toExpr(value)], "UInt8"),
    dictGet: <
      Dict extends SourceName<Sources>,
      Attr extends DictionaryAttributeName<Sources, Dict>,
    >(
      dictName: Dict & ValidDictionaryName<Sources, Dict>,
      attrName: Attr,
      key: ExpressionInput<Scope> | readonly ExpressionInput<Scope>[],
      rangeDate?: ExpressionInput<Scope>,
    ) => {
      const args: ExprNode[] = [
        this.toStringLiteral(dictName),
        this.toStringLiteral(attrName),
        this.toDictionaryKeyExpr(key),
      ];

      if (rangeDate !== undefined) {
        args.push(this.toExpr(rangeDate));
      }

      return this.callFunction<DictionaryAttributeType<Sources, Dict, Attr>>("dictGet", args);
    },
    dictGetOrDefault: <
      Dict extends SourceName<Sources>,
      Attr extends DictionaryAttributeName<Sources, Dict>,
    >(
      dictName: Dict & ValidDictionaryName<Sources, Dict>,
      attrName: Attr,
      key: ExpressionInput<Scope> | readonly ExpressionInput<Scope>[],
      defaultValue:
        | ParamLike<DictionaryAttributeType<Sources, Dict, Attr>>
        | Expression<DictionaryAttributeType<Sources, Dict, Attr>, unknown>,
      rangeDate?: ExpressionInput<Scope>,
    ) => {
      const args: ExprNode[] = [
        this.toStringLiteral(dictName),
        this.toStringLiteral(attrName),
        this.toDictionaryKeyExpr(key),
      ];

      if (rangeDate !== undefined) {
        args.push(this.toExpr(rangeDate));
      }

      args.push(this.toValueExpr(defaultValue));

      return this.callFunction<DictionaryAttributeType<Sources, Dict, Attr>>(
        "dictGetOrDefault",
        args,
      );
    },
    dictHas: <Dict extends SourceName<Sources>>(
      dictName: Dict & ValidDictionaryName<Sources, Dict>,
      key: ExpressionInput<Scope> | readonly ExpressionInput<Scope>[],
      rangeDate?: ExpressionInput<Scope>,
    ) => {
      const args: ExprNode[] = [this.toStringLiteral(dictName), this.toDictionaryKeyExpr(key)];

      if (rangeDate !== undefined) {
        args.push(this.toExpr(rangeDate));
      }

      return this.callCondition("dictHas", args);
    },
  };

  cmpRef<Left extends ColumnRef<Scope>, Right extends ColumnRef<Scope>>(
    left: Left,
    operator: RefPredicateOperator,
    right: Right & ComparableRef<Scope, Left, Right>,
  ): LogicalResult<Scope> {
    return new Expression({
      kind: "binary",
      left: { kind: "ref", name: left },
      op: operator,
      right: { kind: "ref", name: right },
    }) as LogicalResult<Scope>;
  }

  and(expressions: NonEmpty<ConditionInput<Scope>>): LogicalResult<Scope> {
    if (expressions.length === 0) {
      throw new Error("AND requires at least one condition.");
    }

    return new Expression({
      kind: "logical",
      op: "AND",
      conditions: expressions.map((expression) => expression.node),
    }) as LogicalResult<Scope>;
  }

  or(expressions: NonEmpty<ConditionInput<Scope>>): LogicalResult<Scope> {
    if (expressions.length === 0) {
      throw new Error("OR requires at least one condition.");
    }

    return new Expression({
      kind: "logical",
      op: "OR",
      conditions: expressions.map((expression) => expression.node),
    }) as LogicalResult<Scope>;
  }

  private callCondition<T = number>(
    name: string,
    args: readonly ExprNode[],
    clickhouseType = "UInt8",
  ): Condition<T> {
    return this.callFunction<T>(name, args, clickhouseType) as Condition<T>;
  }

  private callCastFunction<Output, Value extends ExpressionInput<Scope>, Where = Output>(
    name: string,
    value: Value,
    clickhouseType: string,
    parameters: readonly ExprNode[] = [],
  ): CastExpression<Scope, Value, Output, Where> {
    const inputType = this.resolveExpressionClickHouseType(value);

    const nullable =
      inputType?.startsWith("Nullable(") || inputType?.startsWith("LowCardinality(Nullable(");

    return this.callFunction<
      MaybeNullable<ResolveRefOrExpressionInput<Scope, Value>, Output>,
      MaybeNullable<ResolveRefOrExpressionInput<Scope, Value>, Where>
    >(
      name,
      [this.toExpr(value), ...parameters],
      nullable ? `Nullable(${clickhouseType})` : clickhouseType,
    );
  }

  private callFunction<T, Where = T>(
    name: string,
    args: readonly ExprNode[] = [],
    clickhouseType?: string,
  ): Expression<T, Where> {
    return new Expression({ kind: "function", name, args: [...args] }, clickhouseType);
  }

  private callParametricFunction<T, Where = T>(
    name: string,
    parameters: readonly ExprNode[],
    args: readonly ExprNode[],
    clickhouseType?: string,
  ): Expression<T, Where> {
    return new Expression(
      { kind: "function", name, parameters: [...parameters], args: [...args] },
      clickhouseType,
    );
  }

  private quantileLevel(level: number): ExprNode {
    if (!Number.isFinite(level) || level < 0 || level > 1) {
      throw new Error("quantile level must be a finite number between 0 and 1.");
    }
    return { kind: "raw", sql: String(level) };
  }

  private toIntegerLiteral(value: number, name: string, max: number): ExprNode {
    if (!Number.isSafeInteger(value) || value < 0 || value > max) {
      throw new Error(`${name} must be an integer between 0 and ${max}`);
    }

    return {
      kind: "raw",
      sql: String(value),
    };
  }

  private toStringLiteral(value: string): ExprNode {
    return {
      kind: "raw",
      sql: `'${escapeSingleQuotedString(value)}'`,
    };
  }

  private toDateTimeUnit(unit: DateTimeUnitInput): (typeof DATE_TIME_UNITS)[DateTimeUnit] {
    // SAFETY: DateTimeUnitInput contains only DATE_TIME_UNITS keys and their lowercase forms.
    const normalizedUnit = unit.toUpperCase() as DateTimeUnit;
    const resolvedUnit = DATE_TIME_UNITS[normalizedUnit];

    if (!resolvedUnit) {
      throw new Error(`Unsupported date/time unit: ${unit}`);
    }

    return resolvedUnit;
  }

  private toDateTimeUnitLiteral(unit: DateTimeUnitInput): ExprNode {
    return this.toStringLiteral(this.toDateTimeUnit(unit).literal);
  }

  private toDictionaryKeyExpr(
    key: ExpressionInput<Scope> | readonly ExpressionInput<Scope>[],
  ): ExprNode {
    // SAFETY: Array.isArray handles the array branch but does not exclude readonly arrays from the other branch's type.
    return Array.isArray(key)
      ? { kind: "function", name: "tuple", args: key.map((item) => this.toExpr(item)) }
      : this.toExpr(key as ExpressionInput<Scope>);
  }

  private toExpr(value: ExpressionInput<Scope>): ExprNode {
    if (value instanceof Expression) {
      return value.node;
    }

    return {
      kind: "ref",
      name: value,
    };
  }

  private toValueExpr<T>(value: ParamLike<T> | Expression<T, unknown>): ExprNode {
    if (value instanceof Expression) {
      return value.node;
    }

    return createValueNode(value);
  }

  private toPredicateRightExpr(value: unknown): ExprNode {
    if (isQueryLike(value)) {
      return toSubqueryExpr(value);
    }

    return this.toValueExpr(value);
  }

  private resolveClickHouseType(ref: ColumnRef<Scope>): string | undefined {
    if (!this.scopeColumns) {
      return undefined;
    }

    if (ref.includes(".")) {
      const [alias, column] = ref.split(".");

      return alias && column ? this.scopeColumns[alias]?.[column]?.clickhouseType : undefined;
    }

    const aliases = Object.keys(this.scopeColumns);

    if (aliases.length !== 1) {
      return undefined;
    }

    return this.scopeColumns[aliases[0]]?.[ref]?.clickhouseType;
  }

  private resolveValueClickHouseType(value: ValueInput<Scope>): string | undefined {
    if (value instanceof Expression) {
      return value.clickhouseType;
    }

    return this.resolveClickHouseType(value);
  }

  private resolveExpressionClickHouseType(value: ExpressionInput<Scope>): string | undefined {
    if (value instanceof Expression) {
      return value.clickhouseType;
    }

    return this.resolveClickHouseType(value);
  }

  private resolveArrayClickHouseType(value: ValueInput<Scope>): string | undefined {
    const innerType = this.resolveValueClickHouseType(value);

    return innerType ? `Array(${innerType})` : undefined;
  }

  private resolveExtremumType(value: ValueInput<Scope>, by: ValueInput<Scope>) {
    const type = this.resolveValueClickHouseType(value);
    if (
      !type ||
      !/^(?:LowCardinality\()?Nullable\(/.test(this.resolveValueClickHouseType(by) ?? "")
    )
      return type;
    // ClickHouse cannot wrap collections in Nullable.
    if (/^(Array|Tuple|Map|LowCardinality)\(/.test(type)) return undefined;
    return this.resolveNullableClickHouseType(value);
  }

  private resolveNullableClickHouseType(value: ValueInput<Scope>): string | undefined {
    const clickhouseType = this.resolveValueClickHouseType(value);

    if (!clickhouseType) {
      return undefined;
    }

    return clickhouseType.startsWith("Nullable(") ? clickhouseType : `Nullable(${clickhouseType})`;
  }

  private resolveMaybeNullableStringType(value: ExpressionInput<Scope>): string {
    const clickhouseType = this.resolveExpressionClickHouseType(value);

    return clickhouseType?.startsWith("Nullable(") ? "Nullable(String)" : "String";
  }

  private resolveMaybeNullableUInt8Type(value: ExpressionInput<Scope>): string {
    const clickhouseType = this.resolveExpressionClickHouseType(value);

    return clickhouseType?.startsWith("Nullable(") ? "Nullable(UInt8)" : "UInt8";
  }
}
