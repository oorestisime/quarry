import { readFileSync } from "node:fs";
import { dirname, resolve } from "node:path";
import { fileURLToPath } from "node:url";
import { describe, expect, expectTypeOf, it } from "vitest";
import { createClickHouseDB, type InferResult } from "../src";
import {
  advancedAggregateFunctionsCase,
  aggregateFunctionsCase,
  arrayJoinCase,
  arrayFunctionsCase,
  chainedExpressionWhereCase,
  cteJoinCase,
  cteLeftJoinBaseTableCase,
  dateTimeFunctionsCase,
  dictGetCase,
  dictGetOrDefaultCase,
  dictHasCase,
  type eventClassificationCase,
  finalPrewhereSettingsCase,
  groupByAggregateCase,
  groupByHavingCase,
  havingSubqueryCase,
  heavyHitterFunctionsCase,
  inSubqueryCase,
  innerJoinCase,
  joinFinalTableSourceCase,
  joinSubqueryAliasCase,
  joinSubquerySettingsCase,
  jsonExtractCase,
  leftArrayJoinCase,
  limitByCase,
  type literalPositionCase,
  multiConditionJoinCase,
  multipleArrayJoinsCase,
  multipleCtesCase,
  type nullableMeasuresCase,
  type nullableTimeCase,
  nullFunctionsCase,
  productionCases,
  selectAllCase,
  selectAllForAliasCase,
  setQueryCaseDb,
  simpleSelectCase,
  type SpikeDB,
  stringFunctionsCase,
  type tupleCursorCase,
  typeCastFunctionsCase,
  whereRefCase,
  type wideIntegerLookupCase,
  withTotalsCase,
} from "./cases";

// A valid fixture row alone won't catch a result widening to unknown or an extra union member.
expectTypeOf<InferResult<ReturnType<typeof tupleCursorCase.build>>>().toEqualTypeOf<{
  identity: [number, string | null];
}>();
expectTypeOf<InferResult<ReturnType<typeof eventClassificationCase.build>>>().toEqualTypeOf<{
  day: string;
  segment: string;
}>();
expectTypeOf<InferResult<ReturnType<typeof nullableTimeCase.build>>>().toEqualTypeOf<{
  years: string | null;
  epoch_ms: string | null;
}>();
expectTypeOf<InferResult<ReturnType<typeof literalPositionCase.build>>>().toEqualTypeOf<{
  id: number;
  offset_bytes: string;
}>();
expectTypeOf<InferResult<ReturnType<typeof nullableMeasuresCase.build>>>().toEqualTypeOf<{
  id: number;
  samples: string;
  p95: number | null;
  total: number | string | null;
  positive: number | string | null;
  first: string | null;
  last: string | null;
}>();
expectTypeOf<InferResult<ReturnType<typeof wideIntegerLookupCase.build>>>().toEqualTypeOf<{
  big_user_id: string;
}>();

const currentDir = dirname(fileURLToPath(import.meta.url));

const queriesDir = resolve(currentDir, "../queries");

const plainDb = createClickHouseDB<SpikeDB>();

const cases = [
  simpleSelectCase,
  finalPrewhereSettingsCase,
  selectAllCase,
  innerJoinCase,
  joinSubqueryAliasCase,
  joinFinalTableSourceCase,
  whereRefCase,
  groupByAggregateCase,
  groupByHavingCase,
  joinSubquerySettingsCase,
  inSubqueryCase,
  multiConditionJoinCase,
  havingSubqueryCase,
  cteJoinCase,
  cteLeftJoinBaseTableCase,
  multipleCtesCase,
  selectAllForAliasCase,
  jsonExtractCase,
  typeCastFunctionsCase,
  arrayFunctionsCase,
  stringFunctionsCase,
  aggregateFunctionsCase,
  nullFunctionsCase,
  dateTimeFunctionsCase,
  chainedExpressionWhereCase,
  heavyHitterFunctionsCase,
  dictGetCase,
  dictGetOrDefaultCase,
  dictHasCase,
  arrayJoinCase,
  leftArrayJoinCase,
  limitByCase,
  withTotalsCase,
  advancedAggregateFunctionsCase,
  multipleArrayJoinsCase,
  ...productionCases,
];

function normalizeSql(sql: string): string {
  return sql.replace(/\(\s+/g, "(").replace(/\s+\)/g, ")").replace(/\s+/g, " ").trim();
}

function runCorpus(label: string, db: typeof plainDb): void {
  describe(label, () => {
    for (const queryCase of cases) {
      it(queryCase.name, () => {
        setQueryCaseDb(db);

        const expectedSql = readFileSync(resolve(queriesDir, queryCase.file), "utf8");
        const compiled = queryCase.build().toSQL();

        expect(normalizeSql(compiled.query)).toBe(normalizeSql(expectedSql));
        expect(compiled.params).toEqual(queryCase.expectedParams);
      });
    }
  });
}

describe("query corpus spike", () => {
  runCorpus("plain mode", plainDb);
});
