import { describe, expect, it, vi } from "vitest";
import { createClickHouseDB, param, ExpressionBuilder, Expression } from "../src";
import type { TypedDictionary } from "../src";

interface QueryBuilderTestDB {
  event_logs: {
    user_id: number;
    event_type: string;
  };
  user_session_events: {
    user_id: number;
    activity_key_id: number;
    data: string | null;
  };
  typed_samples: {
    id: number;
    label: string;
    nickname: string | null;
    status: "pending" | "active" | "archived";
    tags: string[];
    scores: number[];
    amount: number;
    created_at: string;
  };
  partner_rates: TypedDictionary<{
    rate_cents: number;
    currency: string;
  }>;
}

const db = createClickHouseDB<QueryBuilderTestDB>();

describe("query builder validation", () => {
  it("rejects invalid limit values", () => {
    expect(() => db.selectFrom("event_logs").selectAll().limit(-1)).toThrow(
      "LIMIT must be a non-negative integer.",
    );
    expect(() => db.selectFrom("event_logs").selectAll().limit(Number.NaN)).toThrow(
      "LIMIT must be a non-negative integer.",
    );
    expect(() => db.selectFrom("event_logs").selectAll().limit(3.7)).toThrow(
      "LIMIT must be a non-negative integer.",
    );
  });

  it("rejects invalid offset values", () => {
    expect(() => db.selectFrom("event_logs").selectAll().offset(-1)).toThrow(
      "OFFSET must be a non-negative integer.",
    );
    expect(() => db.selectFrom("event_logs").selectAll().offset(Number.NaN)).toThrow(
      "OFFSET must be a non-negative integer.",
    );
    expect(() => db.selectFrom("event_logs").selectAll().offset(3.7)).toThrow(
      "OFFSET must be a non-negative integer.",
    );
  });

  it("compiles LIMIT BY with columns, expressions, and an optional offset", () => {
    const query = db
      .selectFrom("event_logs as e")
      .select("e.user_id", "e.event_type")
      .orderBy("e.user_id", "asc")
      .limitBy({ limit: 2, offset: 1 }, "e.event_type", (eb) => eb.ref("e.user_id"))
      .limit(10)
      .toSQL();

    expect(query.query).toBe(
      "SELECT e.user_id, e.event_type FROM event_logs AS e ORDER BY e.user_id ASC LIMIT 1, 2 BY e.event_type, e.user_id LIMIT 10",
    );
    expect(query.params).toEqual({});
  });

  it("validates LIMIT BY inputs", () => {
    expect(() => db.selectFrom("event_logs").selectAll().limitBy(-1, "event_type")).toThrow(
      "LIMIT BY must be a non-negative integer.",
    );
    expect(() =>
      db.selectFrom("event_logs").selectAll().limitBy({ limit: 1, offset: -1 }, "event_type"),
    ).toThrow("LIMIT BY OFFSET must be a non-negative integer.");
    expect(() => db.selectFrom("event_logs").selectAll().limitBy(1)).toThrow(
      "LIMIT BY requires at least one expression.",
    );
  });

  it("compiles GROUP BY WITH TOTALS and requires GROUP BY", () => {
    const query = db
      .selectFrom("event_logs as e")
      .selectExpr((eb) => ["e.event_type", eb.fn.count().as("event_count")])
      .groupBy("e.event_type")
      .withTotals()
      .toSQL();

    expect(query.query).toBe(
      "SELECT e.event_type, count() AS event_count FROM event_logs AS e GROUP BY e.event_type WITH TOTALS",
    );
    expect(() => db.selectFrom("event_logs").selectAll().withTotals().toSQL()).toThrow(
      "WITH TOTALS requires a GROUP BY clause.",
    );
  });

  it("executes WITH TOTALS through the JSON document format", async () => {
    const json = vi.fn().mockResolvedValue({
      data: [{ event_type: "signup", event_count: "2" }],
      totals: { event_type: "", event_count: "4" },
    });

    const queryClient = {
      query: vi.fn().mockResolvedValue({ json }),
    };

    const dbWithClient = createClickHouseDB<QueryBuilderTestDB>({ client: queryClient });

    const query = dbWithClient
      .selectFrom("event_logs as e")
      .selectExpr((eb) => ["e.event_type", eb.fn.count().as("event_count")])
      .groupBy("e.event_type")
      .withTotals();

    await expect(query.executeWithTotals()).resolves.toEqual({
      rows: [{ event_type: "signup", event_count: "2" }],
      totals: { event_type: "", event_count: "4" },
    });
    expect(queryClient.query).toHaveBeenCalledWith({
      clickhouse_settings: {
        output_format_json_quote_64bit_integers: 1,
        output_format_json_quote_64bit_floats: 0,
        output_format_json_quote_decimals: 0,
        output_format_json_quote_denormals: 0,
        output_format_json_named_tuples_as_objects: 1,
        join_use_nulls: 0,
      },
      query:
        "SELECT e.event_type, count() AS event_count FROM event_logs AS e GROUP BY e.event_type WITH TOTALS",
      query_params: {},
      format: "JSON",
    });
    await expect(query.execute()).rejects.toThrow(
      "Use executeWithTotals() to read a query configured with WITH TOTALS.",
    );
  });

  it("forwards execution options and retries WITH TOTALS queries", async () => {
    const json = vi.fn().mockResolvedValue({
      data: [{ event_type: "signup", event_count: "2" }],
      totals: { event_type: "", event_count: "2" },
    });

    const queryClient = {
      query: vi.fn().mockRejectedValueOnce(new Error("socket hang up")).mockResolvedValue({ json }),
    };

    const dbWithRetries = createClickHouseDB<QueryBuilderTestDB>({
      client: queryClient,
      retries: { attempts: 2, delayMs: 0 },
    });

    const result = await dbWithRetries
      .selectFrom("event_logs as e")
      .selectExpr((eb) => ["e.event_type", eb.fn.count().as("event_count")])
      .groupBy("e.event_type")
      .withTotals()
      .executeWithTotals({
        queryId: "totals-query-id",
        clickhouse_settings: { max_threads: 1 },
      });

    expect(result.totals).toEqual({ event_type: "", event_count: "2" });
    expect(queryClient.query).toHaveBeenCalledTimes(2);
    expect(queryClient.query).toHaveBeenNthCalledWith(2, {
      query:
        "SELECT e.event_type, count() AS event_count FROM event_logs AS e GROUP BY e.event_type WITH TOTALS",
      query_params: {},
      format: "JSON",
      query_id: "totals-query-id",
      clickhouse_settings: {
        output_format_json_quote_64bit_integers: 1,
        output_format_json_quote_64bit_floats: 0,
        output_format_json_quote_decimals: 0,
        output_format_json_quote_denormals: 0,
        output_format_json_named_tuples_as_objects: 1,
        join_use_nulls: 0,
        max_threads: 1,
      },
    });
  });

  it("requires withTotals() before executeWithTotals()", async () => {
    const queryClient = { query: vi.fn() };
    const dbWithClient = createClickHouseDB<QueryBuilderTestDB>({ client: queryClient });

    await expect(
      dbWithClient.selectFrom("event_logs").selectAll().executeWithTotals(),
    ).rejects.toThrow("executeWithTotals() requires withTotals() on the query.");
    expect(queryClient.query).not.toHaveBeenCalled();
  });

  it("reports a missing ClickHouse totals object", async () => {
    const queryClient = {
      query: vi.fn().mockResolvedValue({ json: vi.fn().mockResolvedValue({ data: [] }) }),
    };

    const dbWithClient = createClickHouseDB<QueryBuilderTestDB>({ client: queryClient });

    const query = dbWithClient
      .selectFrom("event_logs as e")
      .selectExpr((eb) => ["e.event_type", eb.fn.count().as("event_count")])
      .groupBy("e.event_type")
      .withTotals();

    await expect(query.executeWithTotals()).rejects.toThrow(
      "ClickHouse did not return a totals row.",
    );
  });

  it("rejects streaming WITH TOTALS queries", async () => {
    const queryClient = { query: vi.fn() };
    const dbWithClient = createClickHouseDB<QueryBuilderTestDB>({ client: queryClient });

    const query = dbWithClient
      .selectFrom("event_logs as e")
      .selectExpr((eb) => ["e.event_type", eb.fn.count().as("event_count")])
      .groupBy("e.event_type")
      .withTotals();

    await expect(async () => {
      for await (const _row of query.stream()) {
        // Consume the iterator so setup errors surface.
      }
    }).rejects.toThrow("Streaming WITH TOTALS queries is not supported; use executeWithTotals().");
    expect(queryClient.query).not.toHaveBeenCalled();
  });

  it("compiles ARRAY JOIN and LEFT ARRAY JOIN", () => {
    const arrayQuery = db
      .selectFrom("typed_samples as t")
      .arrayJoin("t.tags")
      .select("t.id", "t.tags")
      .toSQL();

    const leftArrayQuery = db
      .selectFrom("typed_samples as t")
      .leftArrayJoin("t.tags")
      .select("t.id", "t.tags")
      .toSQL();

    const unqualifiedArrayQuery = db
      .selectFrom("typed_samples")
      .arrayJoin("tags")
      .select("id", "tags")
      .toSQL();

    expect(arrayQuery.query).toBe(
      "SELECT t.id, t.tags AS tags FROM typed_samples AS t ARRAY JOIN t.tags",
    );
    expect(leftArrayQuery.query).toBe(
      "SELECT t.id, t.tags AS tags FROM typed_samples AS t LEFT ARRAY JOIN t.tags",
    );
    expect(unqualifiedArrayQuery.query).toBe(
      "SELECT id, tags AS tags FROM typed_samples ARRAY JOIN tags",
    );
  });

  it("compiles multiple ARRAY JOIN clauses", () => {
    const query = db
      .selectFrom("typed_samples as t")
      .arrayJoin("t.tags")
      .arrayJoin("t.scores")
      .select("t.id", "t.tags", "t.scores")
      .toSQL();

    expect(query.query).toBe(
      "SELECT t.id, t.tags AS tags, t.scores AS scores FROM typed_samples AS t ARRAY JOIN t.tags ARRAY JOIN t.scores",
    );
  });

  it("requires ARRAY JOIN before selecting columns", () => {
    expect(() =>
      (
        db.selectFrom("typed_samples as t").select("t.id") as never as {
          arrayJoin(column: string): unknown;
        }
      ).arrayJoin("t.tags"),
    ).toThrow("ARRAY JOIN must be added before selecting columns.");
  });

  it("compiles argMin, argMax, and quantile aggregates", () => {
    const query = db
      .selectFrom("typed_samples as t")
      .selectExpr((eb) => [
        eb.fn.argMin("t.label", "t.created_at").as("first_label"),
        eb.fn.argMax("t.label", "t.created_at").as("last_label"),
        eb.fn.quantile(0.95, "t.amount").as("amount_p95"),
      ])
      .toSQL();

    expect(query.query).toBe(
      "SELECT argMin(t.label, t.created_at) AS first_label, argMax(t.label, t.created_at) AS last_label, quantile(0.95)(t.amount) AS amount_p95 FROM typed_samples AS t",
    );
  });

  it("accepts quantile boundary levels", () => {
    const query = db
      .selectFrom("typed_samples as t")
      .selectExpr((eb) => [
        eb.fn.quantile(0, "t.amount").as("amount_min"),
        eb.fn.quantile(1, "t.amount").as("amount_max"),
      ])
      .toSQL();

    expect(query.query).toBe(
      "SELECT quantile(0)(t.amount) AS amount_min, quantile(1)(t.amount) AS amount_max FROM typed_samples AS t",
    );
  });

  it("rejects invalid quantile levels", () => {
    for (const level of [
      -0.1,
      1.1,
      Number.NaN,
      Number.POSITIVE_INFINITY,
      Number.NEGATIVE_INFINITY,
    ]) {
      expect(() =>
        db
          .selectFrom("typed_samples as t")
          .selectExpr((eb) => [eb.fn.quantile(level, "t.amount").as("bad_quantile")]),
      ).toThrow("quantile level must be a finite number between 0 and 1.");
      expect(() =>
        db
          .selectFrom("typed_samples")
          .selectExpr((eb) => [eb.fn.quantileExactOrNull(level, "amount").as("bad_p95")]),
      ).toThrow("quantile level must be a finite number between 0 and 1.");
    }
  });

  it("gives a clearer final error for non-table sources", () => {
    const subquery = db.selectFrom("event_logs").selectAll().as("logs");

    expect(() => db.selectFrom(subquery).final()).toThrow(
      "FINAL can only be applied to table sources.",
    );
  });

  it("compiles whereNull and whereNotNull predicates", () => {
    const whereNullQuery = db.selectFrom("typed_samples").selectAll().whereNull("nickname").toSQL();

    const whereNotNullQuery = db
      .selectFrom("typed_samples")
      .selectAll()
      .whereNotNull("nickname")
      .toSQL();

    expect(whereNullQuery.query).toBe("SELECT * FROM typed_samples WHERE nickname IS NULL");
    expect(whereNullQuery.params).toEqual({});
    expect(whereNotNullQuery.query).toBe("SELECT * FROM typed_samples WHERE nickname IS NOT NULL");
    expect(whereNotNullQuery.params).toEqual({});
  });

  it("compiles unary where and prewhere expression predicates", () => {
    const query = db
      .selectFrom("typed_samples")
      .selectExpr((eb) => ["tags", eb.fn.length("tags").as("tag_count")])
      .prewhere((eb) => eb.fn.has("tags", "vip"))
      .where((eb) => eb.fn.notEmpty("tags"))
      .toSQL();

    expect(query.query).toBe(
      "SELECT tags, length(tags) AS tag_count FROM typed_samples PREWHERE has(tags, {p0:String}) WHERE notEmpty(tags)",
    );
    expect(query.params).toEqual({ p0: "vip" });
  });

  it("compiles chained prewhere predicates with a separate where clause", () => {
    const query = db
      .selectFrom("user_session_events")
      .select("data")
      .prewhere("user_id", "=", param(42, "Int64"))
      .prewhere("activity_key_id", "=", param(7, "UInt8"))
      .whereNotNull("data")
      .where("data", "!=", "")
      .groupBy("data")
      .toSQL();

    expect(query.query).toBe(
      "SELECT data FROM user_session_events PREWHERE user_id = {p0:Int64} AND activity_key_id = {p1:UInt8} WHERE data IS NOT NULL AND data != {p2:String} GROUP BY data",
    );
    expect(query.params).toEqual({
      p0: 42,
      p1: 7,
      p2: "",
    });
  });

  it("compiles distinct selections", () => {
    const query = db
      .selectFrom("event_logs as e")
      .distinct()
      .select("e.event_type")
      .orderBy("e.event_type", "asc")
      .toSQL();

    expect(query.query).toBe(
      "SELECT DISTINCT e.event_type FROM event_logs AS e ORDER BY e.event_type ASC",
    );
    expect(query.params).toEqual({});
  });

  it("compiles distinct on selections", () => {
    const query = db
      .selectFrom("event_logs as e")
      .distinctOn("e.user_id")
      .select("e.user_id", "e.event_type")
      .orderBy("e.user_id", "asc")
      .orderBy("e.event_type", "asc")
      .toSQL();

    expect(query.query).toBe(
      "SELECT DISTINCT ON (e.user_id) e.user_id, e.event_type FROM event_logs AS e ORDER BY e.user_id ASC, e.event_type ASC",
    );
    expect(query.params).toEqual({});
  });

  it("rejects distinctOn without expressions", () => {
    expect(() => db.selectFrom("event_logs as e").distinctOn()).toThrow(
      "DISTINCT ON requires at least one expression.",
    );
  });

  it("compiles OR groups and preserves grouping across chained where calls", () => {
    const query = db
      .selectFrom("typed_samples as t")
      .select("t.label")
      .where((eb) => eb.or([eb.fn.has("t.tags", "trial"), eb.cmp("t.nickname", "=", "bee")]))
      .where((eb) => eb.fn.notEmpty("t.label"))
      .toSQL();

    expect(query.query).toBe(
      "SELECT t.label FROM typed_samples AS t WHERE (has(t.tags, {p0:String}) OR t.nickname = {p1:String}) AND notEmpty(t.label)",
    );
    expect(query.params).toEqual({ p0: "trial", p1: "bee" });
  });

  it("compiles string function expressions", () => {
    const query = db
      .selectFrom("typed_samples as t")
      .selectExpr((eb) => [
        "t.label",
        eb.fn.like("t.label", "%ph%").as("has_ph"),
        eb.fn.concat(eb.ref("t.label"), "-", "suffix").as("label_key"),
        eb.fn.substring("t.label", 2, 3).as("label_slice"),
        eb.fn.trimBoth(eb.fn.concat("  ", eb.ref("t.label"), "  ")).as("label_trimmed"),
      ])
      .where((eb) => eb.fn.notEmpty("t.label"))
      .toSQL();

    expect(query.query).toBe(
      "SELECT t.label, like(t.label, {p0:String}) AS has_ph, concat(t.label, {p1:String}, {p2:String}) AS label_key, substring(t.label, {p3:Int64}, {p4:Int64}) AS label_slice, trimBoth(concat({p5:String}, t.label, {p6:String})) AS label_trimmed FROM typed_samples AS t WHERE notEmpty(t.label)",
    );
    expect(query.params).toEqual({
      p0: "%ph%",
      p1: "-",
      p2: "suffix",
      p3: 2,
      p4: 3,
      p5: "  ",
      p6: "  ",
    });
  });

  it("compiles heavy-hitter function expressions", () => {
    const query = db
      .selectFrom("typed_samples as t")
      .selectExpr((eb) => [
        "t.id",
        eb.fn
          .if(eb.cmp("t.status", "=", "active"), eb.ref("t.label"), eb.val("inactive"))
          .as("status_label"),
        eb.fn.least(eb.ref("t.id"), eb.val(param(10, "UInt32"))).as("least_val"),
        eb.fn.greatest(eb.ref("t.id"), eb.val(param(10, "UInt32"))).as("greatest_val"),
        eb.fn.ceil("t.amount").as("ceil_amount"),
        eb.fn.floor("t.amount").as("floor_amount"),
        eb.fn.toUInt8("t.id").as("id_u8"),
        eb.fn.toYear("t.created_at").as("created_year"),
        eb.fn.toMonth("t.created_at").as("created_month"),
      ])
      .where((eb) => eb.fn.toUInt8("t.id"), ">", 0)
      .toSQL();

    expect(query.query).toBe(
      "SELECT t.id, if(t.status = {p0:String}, t.label, {p1:String}) AS status_label, least(t.id, {p2:UInt32}) AS least_val, greatest(t.id, {p3:UInt32}) AS greatest_val, ceil(t.amount) AS ceil_amount, floor(t.amount) AS floor_amount, toUInt8(t.id) AS id_u8, toYear(t.created_at) AS created_year, toMonth(t.created_at) AS created_month FROM typed_samples AS t WHERE toUInt8(t.id) > {p4:Int64}",
    );
    expect(query.params).toEqual({
      p0: "active",
      p1: "inactive",
      p2: 10,
      p3: 10,
      p4: 0,
    });
  });

  it("compiles least and greatest with single argument", () => {
    const query = db
      .selectFrom("typed_samples as t")
      .selectExpr((eb) => [
        eb.fn.least("t.id").as("single_least"),
        eb.fn.greatest("t.id").as("single_greatest"),
      ])
      .toSQL();

    expect(query.query).toBe(
      "SELECT least(t.id) AS single_least, greatest(t.id) AS single_greatest FROM typed_samples AS t",
    );
    expect(query.params).toEqual({});
  });

  it("compiles countDistinct aggregate", () => {
    const query = db
      .selectFrom("typed_samples as t")
      .selectExpr((eb) => [eb.fn.countDistinct("t.label").as("distinct_labels")])
      .toSQL();

    expect(query.query).toBe(
      "SELECT count(DISTINCT t.label) AS distinct_labels FROM typed_samples AS t",
    );
    expect(query.params).toEqual({});
  });

  it("compiles now64 with precision", () => {
    const query = db
      .selectFrom("typed_samples as t")
      .selectExpr((eb) => [eb.fn.now64(3).as("current_time_precise")])
      .toSQL();

    expect(query.query).toBe("SELECT now64(3) AS current_time_precise FROM typed_samples AS t");
    expect(query.params).toEqual({});
  });

  it("rejects invalid JavaScript calls even without TypeScript checking the arguments", () => {
    const { fn } = new ExpressionBuilder<{ t: QueryBuilderTestDB["typed_samples"] }>();
    // @ts-expect-error a tuple cannot be empty
    expect(() => fn.tuple()).toThrow(/at least one value/);
    // @ts-expect-error multiIf needs a condition in addition to the fallback
    expect(() => fn.multiIf([], "label")).toThrow(/at least one branch/);
    // @ts-expect-error unknown units must not become SQL literals
    expect(() => fn.age("fortnight", "created_at", fn.now())).toThrow(
      /Unsupported date\/time unit/,
    );
    expect(() => fn.toDateTime64("created_at", 10)).toThrow(/precision/);
  });

  it("rejects invalid array positions and multi-byte separators before execution", () => {
    for (const index of [0, 0.1, Infinity]) {
      expect(() =>
        db
          .selectFrom("typed_samples")
          .selectExpr((eb) => [eb.fn.arrayElement("tags", index).as("tag")]),
      ).toThrow(/nonzero safe integers/);
    }
    for (const separator of ["", "::", "é"]) {
      expect(() =>
        db
          .selectFrom("typed_samples")
          .selectExpr((eb) => [eb.fn.splitByChar(separator, "label").as("parts")]),
      ).toThrow(/single-byte/);
    }
  });

  it("compiles date/time function expressions", () => {
    const query = db
      .selectFrom("typed_samples as t")
      .selectExpr((eb) => [
        "t.label",
        eb.fn.now().as("current_time"),
        eb.fn.today().as("current_date"),
        eb.fn.toStartOfMonth("t.created_at").as("month_start"),
        eb.fn.toStartOfWeek("t.created_at").as("week_start"),
        eb.fn.toStartOfDay("t.created_at").as("day_start"),
        eb.fn.toStartOfYear("t.created_at").as("year_start"),
        eb.fn.formatDateTime("t.created_at", "%Y-%m-%d").as("created_date_text"),
        eb.fn
          .dateDiff("day", eb.fn.toDate("t.created_at"), eb.val(param("2025-01-03", "Date")))
          .as("days_until_cutoff"),
        eb.fn.dateAdd("day", 5, "t.created_at").as("plus_five_days"),
        eb.fn.dateSub("hour", 2, "t.created_at").as("minus_two_hours"),
        eb.fn.toYYYYMM("t.created_at").as("created_yyyymm"),
        eb.fn.toYYYYMMDD("t.created_at").as("created_yyyymmdd"),
      ])
      .where((eb) => eb.fn.toYYYYMM("t.created_at"), "=", 202501)
      .toSQL();

    expect(query.query).toBe(
      "SELECT t.label, now() AS current_time, today() AS current_date, toStartOfMonth(t.created_at) AS month_start, toStartOfWeek(t.created_at) AS week_start, toStartOfDay(t.created_at) AS day_start, toStartOfYear(t.created_at) AS year_start, formatDateTime(t.created_at, '%Y-%m-%d') AS created_date_text, dateDiff('day', toDate(t.created_at), {p0:Date}) AS days_until_cutoff, addDays(t.created_at, {p1:Int64}) AS plus_five_days, subtractHours(t.created_at, {p2:Int64}) AS minus_two_hours, toYYYYMM(t.created_at) AS created_yyyymm, toYYYYMMDD(t.created_at) AS created_yyyymmdd FROM typed_samples AS t WHERE toYYYYMM(t.created_at) = {p3:Int64}",
    );
    expect(query.params).toEqual({
      p0: "2025-01-03",
      p1: 5,
      p2: 2,
      p3: 202501,
    });
  });

  it("compiles null function expressions", () => {
    const query = db
      .selectFrom("typed_samples as t")
      .selectExpr((eb) => [
        "t.label",
        eb.fn.isNull("t.nickname").as("nickname_is_null"),
        eb.fn.isNotNull("t.nickname").as("nickname_is_not_null"),
        eb.fn.nullIf("t.label", "beta").as("maybe_label"),
        eb.fn.coalesce("t.nickname", eb.ref("t.label")).as("display_name"),
        eb.fn.coalesce("t.nickname", eb.val("Unknown")).as("display_name_with_literal"),
        eb.fn.ifNull("t.nickname", "Unknown").as("nickname_or_default"),
      ])
      .toSQL();

    expect(query.query).toBe(
      "SELECT t.label, isNull(t.nickname) AS nickname_is_null, isNotNull(t.nickname) AS nickname_is_not_null, nullIf(t.label, {p0:String}) AS maybe_label, coalesce(t.nickname, t.label) AS display_name, coalesce(t.nickname, {p1:String}) AS display_name_with_literal, ifNull(t.nickname, {p2:String}) AS nickname_or_default FROM typed_samples AS t",
    );
    expect(query.params).toEqual({
      p0: "beta",
      p1: "Unknown",
      p2: "Unknown",
    });
  });

  it("compiles null function predicates in joins and having clauses", () => {
    const query = db
      .selectFrom("typed_samples as a")
      .innerJoin("typed_samples as b", (eb) =>
        eb.cmp(
          eb.fn.coalesce("a.nickname", eb.ref("a.label")),
          "=",
          eb.fn.coalesce("b.nickname", eb.ref("b.label")),
        ),
      )
      .selectExpr((eb) => ["a.label", eb.fn.count().as("match_count")])
      .where((eb) => eb.fn.isNotNull(eb.fn.nullIf("a.label", "beta")))
      .groupBy("a.label", "a.nickname")
      .having((eb) => eb.fn.isNull(eb.fn.nullIf("a.nickname", "bee")))
      .toSQL();

    expect(query.query).toBe(
      "SELECT a.label, count() AS match_count FROM typed_samples AS a INNER JOIN typed_samples AS b ON coalesce(a.nickname, a.label) = coalesce(b.nickname, b.label) WHERE isNotNull(nullIf(a.label, {p0:String})) GROUP BY a.label, a.nickname HAVING isNull(nullIf(a.nickname, {p1:String}))",
    );
    expect(query.params).toEqual({ p0: "beta", p1: "bee" });
  });

  it("compiles left anti joins", () => {
    const query = db
      .selectFrom("event_logs as base")
      .leftAntiJoin("event_logs as denied", "base.user_id", "denied.user_id")
      .select("base.user_id", "denied.event_type")
      .toSQL();

    expect(query.query).toBe(
      "SELECT base.user_id, denied.event_type FROM event_logs AS base LEFT ANTI JOIN event_logs AS denied ON base.user_id = denied.user_id",
    );
    expect(query.params).toEqual({});
  });

  it("treats plain concat strings as literals, so column refs must use eb.ref()", () => {
    const query = db
      .selectFrom("typed_samples as t")
      .selectExpr((eb) => [eb.fn.concat("t.label", "-", "suffix").as("label_key")])
      .toSQL();

    expect(query.query).toBe(
      "SELECT concat({p0:String}, {p1:String}, {p2:String}) AS label_key FROM typed_samples AS t",
    );
    expect(query.params).toEqual({
      p0: "t.label",
      p1: "-",
      p2: "suffix",
    });
  });

  it("compiles unary having expression predicates", () => {
    const query = db
      .selectFrom("event_logs as e")
      .selectExpr((eb) => ["e.user_id", eb.fn.count().as("event_count")])
      .groupBy("e.user_id")
      .having((eb) => eb.raw<number>("count() > 0"))
      .toSQL();

    expect(query.query).toBe(
      "SELECT e.user_id, count() AS event_count FROM event_logs AS e GROUP BY e.user_id HAVING count() > 0",
    );
    expect(query.params).toEqual({});
  });

  it("accepts pre-built Expression objects in where, prewhere, and having", () => {
    const eb = new ExpressionBuilder<any>();
    const tagExpr = eb.fn.has("tags", "vip");
    const notEmptyExpr = eb.fn.notEmpty("label");

    const query = db
      .selectFrom("typed_samples")
      .selectAll()
      .prewhere(tagExpr)
      .where(notEmptyExpr)
      .toSQL();

    expect(query.query).toBe(
      "SELECT * FROM typed_samples PREWHERE has(tags, {p0:String}) WHERE notEmpty(label)",
    );
    expect(query.params).toEqual({ p0: "vip" });
  });

  it("accepts structurally-typed expression-like objects (not just instanceof Expression)", () => {
    const eb = new ExpressionBuilder<any>();
    const realExpr = eb.cmp("label", "=", "a");

    // Simulate a cross-package or wrapped value that satisfies the type
    // but is not the exact local constructor instance.
    const structuralExpr = {
      node: realExpr.node,
      clickhouseType: realExpr.clickhouseType,
    } as Expression<unknown>;

    const query = db.selectFrom("typed_samples").selectAll().where(structuralExpr).toSQL();

    expect(query.query).toBe("SELECT * FROM typed_samples WHERE label = {p0:String}");
    expect(query.params).toEqual({ p0: "a" });
  });

  it("chains pre-built Expression objects with AND via appendCondition", () => {
    const eb = new ExpressionBuilder<any>();
    const expr1 = eb.cmp("label", "=", "a");
    const expr2 = eb.cmp("nickname", "=", "b");

    const query = db.selectFrom("typed_samples").selectAll().where(expr1).where(expr2).toSQL();

    expect(query.query).toBe(
      "SELECT * FROM typed_samples WHERE label = {p0:String} AND nickname = {p1:String}",
    );
    expect(query.params).toEqual({ p0: "a", p1: "b" });
  });

  it("accepts pre-built Expression in having", () => {
    const eb = new ExpressionBuilder<any>();
    const havingExpr = eb.raw<number>("count() > 0");

    const query = db
      .selectFrom("event_logs as e")
      .selectExpr((eb2) => ["e.user_id", eb2.fn.count().as("event_count")])
      .groupBy("e.user_id")
      .having(havingExpr)
      .toSQL();

    expect(query.query).toBe(
      "SELECT e.user_id, count() AS event_count FROM event_logs AS e GROUP BY e.user_id HAVING count() > 0",
    );
    expect(query.params).toEqual({});
  });

  it("rejects bare null predicate values at runtime", () => {
    expect(() =>
      db
        .selectFrom("typed_samples")
        .selectAll()
        .where("nickname" as never, "=", null as never),
    ).toThrow(
      'Bare null predicate values are not supported. Use whereNull()/whereNotNull() or param(null, "Nullable(...)").',
    );
  });

  it("uses the configured client for executeTakeFirst helpers", async () => {
    const json = vi.fn().mockResolvedValue([
      {
        user_id: 1,
        event_type: "signup",
      },
    ]);

    const queryClient = {
      query: vi.fn().mockResolvedValue({ json }),
    };

    const dbWithClient = createClickHouseDB<QueryBuilderTestDB>({
      client: queryClient,
    });

    const query = dbWithClient
      .selectFrom("event_logs")
      .select("user_id", "event_type")
      .where("user_id", "=", 1);

    await expect(query.executeTakeFirst()).resolves.toEqual({
      user_id: 1,
      event_type: "signup",
    });
    await expect(query.executeTakeFirstOrThrow()).resolves.toEqual({
      user_id: 1,
      event_type: "signup",
    });

    expect(queryClient.query).toHaveBeenCalledTimes(2);
    expect(queryClient.query).toHaveBeenNthCalledWith(1, {
      clickhouse_settings: {
        output_format_json_quote_64bit_integers: 1,
        output_format_json_quote_64bit_floats: 0,
        output_format_json_quote_decimals: 0,
        output_format_json_quote_denormals: 0,
        output_format_json_named_tuples_as_objects: 1,
        join_use_nulls: 0,
      },
      query: "SELECT user_id, event_type FROM event_logs WHERE user_id = {p0:Int64} LIMIT 1",
      query_params: { p0: 1 },
      format: "JSONEachRow",
    });
  });

  it.each([undefined, 1, 20])(
    "caps first-row execution with original limit %s while preserving the builder and offset",
    async (limit) => {
      const client = {
        query: vi.fn().mockResolvedValue({ json: async () => [{ user_id: 2 }] }),
      };

      let query = db
        .selectFrom("event_logs")
        .select("user_id")
        .where("user_id", ">", 1)
        .orderBy("user_id")
        .offset(2);

      if (limit !== undefined) query = query.limit(limit);
      const original = query.toAST();
      const options = { client };
      await expect(query.executeTakeFirst(options)).resolves.toEqual({ user_id: 2 });
      await expect(query.executeTakeFirstOrThrow(options)).resolves.toEqual({ user_id: 2 });
      expect(client.query).toHaveBeenCalledTimes(2);

      for (const [request] of client.query.mock.calls) {
        expect(request).toMatchObject({
          query:
            "SELECT user_id FROM event_logs WHERE user_id > {p0:Int64} ORDER BY user_id ASC LIMIT 1 OFFSET 2",
          query_params: { p0: 1 },
        });
      }

      expect(query.toAST()).toEqual(original);
    },
  );

  it("preserves explicit LIMIT 0 for both first-row helpers", async () => {
    const client = { query: vi.fn().mockResolvedValue({ json: async () => [] }) };
    const query = db.selectFrom("event_logs").select("user_id").limit(0).offset(2);
    await expect(query.executeTakeFirst({ client })).resolves.toBeUndefined();
    await expect(query.executeTakeFirstOrThrow({ client })).rejects.toThrow(
      "Query returned no rows.",
    );
    expect(client.query).toHaveBeenCalledTimes(2);

    for (const [request] of client.query.mock.calls) {
      expect(request.query).toBe("SELECT user_id FROM event_logs LIMIT 0 OFFSET 2");
    }
  });

  it("forwards query_id and clickhouse_settings through execute", async () => {
    const json = vi.fn().mockResolvedValue([]);

    const queryClient = {
      query: vi.fn().mockResolvedValue({ json }),
    };

    const dbWithClient = createClickHouseDB<QueryBuilderTestDB>({
      client: queryClient,
    });

    const query = dbWithClient.selectFrom("event_logs").selectAll();

    await query.execute({
      queryId: "select-query-id",
      clickhouse_settings: {
        max_threads: 1,
        wait_end_of_query: true,
      },
    });

    expect(queryClient.query).toHaveBeenCalledWith({
      query: "SELECT * FROM event_logs",
      query_params: {},
      format: "JSONEachRow",
      query_id: "select-query-id",
      clickhouse_settings: {
        output_format_json_quote_64bit_integers: 1,
        output_format_json_quote_64bit_floats: 0,
        output_format_json_quote_decimals: 0,
        output_format_json_quote_denormals: 0,
        output_format_json_named_tuples_as_objects: 1,
        join_use_nulls: 0,
        max_threads: 1,
        wait_end_of_query: true,
      },
    });
  });

  it("streams decoded rows without buffering the full result", async () => {
    const stream = vi.fn().mockImplementation(async function* () {
      yield [
        { json: () => ({ user_id: 1, event_type: "signup" }) },
        { json: () => ({ user_id: 2, event_type: "purchase" }) },
      ];
      yield [{ json: () => ({ user_id: 3, event_type: "browse" }) }];
    });

    const queryClient = {
      query: vi.fn().mockResolvedValue({ json: vi.fn(), stream }),
    };

    const dbWithClient = createClickHouseDB<QueryBuilderTestDB>({ client: queryClient });
    const rows = [];

    for await (const row of dbWithClient
      .selectFrom("event_logs")
      .select("user_id", "event_type")
      .stream()) {
      rows.push(row);
    }

    expect(rows).toEqual([
      { user_id: 1, event_type: "signup" },
      { user_id: 2, event_type: "purchase" },
      { user_id: 3, event_type: "browse" },
    ]);
    expect(queryClient.query).toHaveBeenCalledWith({
      clickhouse_settings: {
        output_format_json_quote_64bit_integers: 1,
        output_format_json_quote_64bit_floats: 0,
        output_format_json_quote_decimals: 0,
        output_format_json_quote_denormals: 0,
        output_format_json_named_tuples_as_objects: 1,
        join_use_nulls: 0,
      },
      query: "SELECT user_id, event_type FROM event_logs",
      query_params: {},
      format: "JSONEachRow",
    });
  });

  it("forwards execution options and retries streaming queries", async () => {
    const resultStream = vi.fn().mockImplementation(async function* () {
      yield [{ json: () => ({ user_id: 1, event_type: "signup" }) }];
    });

    const queryClient = {
      query: vi
        .fn()
        .mockRejectedValueOnce(new Error("socket hang up"))
        .mockResolvedValue({ json: vi.fn(), stream: resultStream }),
    };

    const dbWithRetries = createClickHouseDB<QueryBuilderTestDB>({
      client: queryClient,
      retries: { attempts: 2, delayMs: 0 },
    });

    const rows = [];

    for await (const row of dbWithRetries
      .selectFrom("event_logs")
      .select("user_id", "event_type")
      .stream({
        queryId: "stream-query-id",
        clickhouse_settings: { max_threads: 1 },
      })) {
      rows.push(row);
    }

    expect(rows).toEqual([{ user_id: 1, event_type: "signup" }]);
    expect(queryClient.query).toHaveBeenCalledTimes(2);
    expect(queryClient.query).toHaveBeenNthCalledWith(2, {
      query: "SELECT user_id, event_type FROM event_logs",
      query_params: {},
      format: "JSONEachRow",
      query_id: "stream-query-id",
      clickhouse_settings: {
        output_format_json_quote_64bit_integers: 1,
        output_format_json_quote_64bit_floats: 0,
        output_format_json_quote_decimals: 0,
        output_format_json_quote_denormals: 0,
        output_format_json_named_tuples_as_objects: 1,
        join_use_nulls: 0,
        max_threads: 1,
      },
    });
  });

  it("reports clients that do not expose result streaming", async () => {
    const queryClient = {
      query: vi.fn().mockResolvedValue({ json: vi.fn() }),
    };

    const dbWithClient = createClickHouseDB<QueryBuilderTestDB>({ client: queryClient });

    await expect(async () => {
      for await (const _row of dbWithClient.selectFrom("event_logs").selectAll().stream()) {
        // Consume the iterator so setup errors surface.
      }
    }).rejects.toThrow("The configured ClickHouse client does not support streaming results.");
  });

  it("retries select execution with the configured DB-level retry options", async () => {
    const json = vi.fn().mockResolvedValue([{ user_id: 1, event_type: "signup" }]);

    const queryClient = {
      query: vi.fn().mockRejectedValueOnce(new Error("socket hang up")).mockResolvedValue({ json }),
    };

    const dbWithRetries = createClickHouseDB<QueryBuilderTestDB>({
      client: queryClient,
      retries: {
        attempts: 2,
        delayMs: 0,
      },
    });

    await expect(dbWithRetries.selectFrom("event_logs").selectAll().execute()).resolves.toEqual([
      { user_id: 1, event_type: "signup" },
    ]);

    expect(queryClient.query).toHaveBeenCalledTimes(2);
  });

  it("retries select execution for refused connections", async () => {
    const connectionRefused = Object.assign(new Error("connect ECONNREFUSED 127.0.0.1:8124"), {
      code: "ECONNREFUSED",
    });

    const json = vi.fn().mockResolvedValue([{ user_id: 1 }]);

    const queryClient = {
      query: vi.fn().mockRejectedValueOnce(connectionRefused).mockResolvedValue({ json }),
    };

    const dbWithRetries = createClickHouseDB<QueryBuilderTestDB>({
      client: queryClient,
      retries: {
        attempts: 2,
        delayMs: 0,
      },
    });

    await expect(
      dbWithRetries.selectFrom("event_logs").select("user_id").execute(),
    ).resolves.toEqual([{ user_id: 1 }]);

    expect(queryClient.query).toHaveBeenCalledTimes(2);
  });

  it("retries select execution for temporary HTTP status errors", async () => {
    const temporaryError = Object.assign(new Error("temporary response"), { statusCode: 503 });
    const json = vi.fn().mockResolvedValue([{ user_id: 1 }]);

    const queryClient = {
      query: vi.fn().mockRejectedValueOnce(temporaryError).mockResolvedValue({ json }),
    };

    const dbWithRetries = createClickHouseDB<QueryBuilderTestDB>({
      client: queryClient,
      retries: {
        attempts: 2,
        delayMs: 0,
      },
    });

    await expect(
      dbWithRetries.selectFrom("event_logs").select("user_id").execute(),
    ).resolves.toEqual([{ user_id: 1 }]);

    expect(queryClient.query).toHaveBeenCalledTimes(2);
  });

  it("does not retry non-transient select execution errors", async () => {
    const syntaxError = Object.assign(new Error("Syntax error"), { code: "62" });

    const queryClient = {
      query: vi.fn().mockRejectedValue(syntaxError),
    };

    const dbWithRetries = createClickHouseDB<QueryBuilderTestDB>({
      client: queryClient,
      retries: {
        attempts: 3,
        delayMs: 0,
      },
    });

    await expect(dbWithRetries.selectFrom("event_logs").selectAll().execute()).rejects.toThrow(
      "Syntax error",
    );

    expect(queryClient.query).toHaveBeenCalledTimes(1);
  });

  it("does not retry ClickHouse server errors even when the message mentions timeout", async () => {
    const serverTimeout = Object.assign(new Error("Timeout exceeded"), { code: "159" });

    const queryClient = {
      query: vi.fn().mockRejectedValue(serverTimeout),
    };

    const dbWithRetries = createClickHouseDB<QueryBuilderTestDB>({
      client: queryClient,
      retries: {
        attempts: 3,
        delayMs: 0,
      },
    });

    await expect(dbWithRetries.selectFrom("event_logs").selectAll().execute()).rejects.toThrow(
      "Timeout exceeded",
    );

    expect(queryClient.query).toHaveBeenCalledTimes(1);
  });

  it("retries select execution when JSON parsing fails", async () => {
    const queryClient = {
      query: vi
        .fn()
        .mockResolvedValueOnce({ json: vi.fn().mockRejectedValue(new Error("Timeout error.")) })
        .mockResolvedValueOnce({ json: vi.fn().mockResolvedValue([{ user_id: 2 }]) }),
    };

    const dbWithRetries = createClickHouseDB<QueryBuilderTestDB>({
      client: queryClient,
      retries: {
        attempts: 2,
        delayMs: 0,
      },
    });

    await expect(
      dbWithRetries.selectFrom("event_logs").select("user_id").execute(),
    ).resolves.toEqual([{ user_id: 2 }]);

    expect(queryClient.query).toHaveBeenCalledTimes(2);
  });

  it("does not retry select execution without DB-level retry options", async () => {
    const error = new Error("socket hang up");

    const queryClient = {
      query: vi.fn().mockRejectedValue(error),
    };

    const dbWithoutRetries = createClickHouseDB<QueryBuilderTestDB>({
      client: queryClient,
    });

    await expect(dbWithoutRetries.selectFrom("event_logs").selectAll().execute()).rejects.toThrow(
      "socket hang up",
    );

    expect(queryClient.query).toHaveBeenCalledTimes(1);
  });

  it("stops retrying select execution after the configured attempts", async () => {
    const connectionReset = Object.assign(new Error("connection reset"), { code: "ECONNRESET" });

    const queryClient = {
      query: vi.fn().mockRejectedValue(connectionReset),
    };

    const dbWithRetries = createClickHouseDB<QueryBuilderTestDB>({
      client: queryClient,
      retries: {
        attempts: 3,
        delayMs: 0,
      },
    });

    await expect(dbWithRetries.selectFrom("event_logs").selectAll().execute()).rejects.toThrow(
      "connection reset",
    );

    expect(queryClient.query).toHaveBeenCalledTimes(3);
  });

  it("rejects invalid retry attempts", async () => {
    const queryClient = {
      query: vi.fn(),
    };

    const dbWithRetries = createClickHouseDB<QueryBuilderTestDB>({
      client: queryClient,
      retries: {
        attempts: 0,
        delayMs: 0,
      },
    });

    await expect(dbWithRetries.selectFrom("event_logs").selectAll().execute()).rejects.toThrow(
      "Retry attempts must be a positive integer.",
    );

    expect(queryClient.query).not.toHaveBeenCalled();
  });

  it("rejects invalid retry delays", async () => {
    const queryClient = {
      query: vi.fn(),
    };

    const dbWithRetries = createClickHouseDB<QueryBuilderTestDB>({
      client: queryClient,
      retries: {
        attempts: 2,
        delayMs: Number.NaN,
      },
    });

    await expect(dbWithRetries.selectFrom("event_logs").selectAll().execute()).rejects.toThrow(
      "Retry delayMs must be a non-negative finite number.",
    );

    expect(queryClient.query).not.toHaveBeenCalled();
  });

  it("supports overriding the configured client through execution options", async () => {
    const defaultClient = {
      query: vi.fn(),
    };

    const overrideJson = vi.fn().mockResolvedValue([]);

    const overrideClient = {
      query: vi.fn().mockResolvedValue({ json: overrideJson }),
    };

    const dbWithClient = createClickHouseDB<QueryBuilderTestDB>({
      client: defaultClient,
    });

    const query = dbWithClient.selectFrom("event_logs").selectAll();

    const options = {
      client: overrideClient,
      queryId: "override-query-id",
      clickhouse_settings: {
        max_threads: 2,
      },
    };

    await expect(query.executeTakeFirst(options)).resolves.toBeUndefined();
    await expect(query.executeTakeFirstOrThrow(options)).rejects.toThrow("Query returned no rows.");

    expect(defaultClient.query).not.toHaveBeenCalled();
    expect(overrideClient.query).toHaveBeenCalledTimes(2);
    expect(overrideClient.query).toHaveBeenNthCalledWith(1, {
      query: "SELECT * FROM event_logs LIMIT 1",
      query_params: {},
      format: "JSONEachRow",
      query_id: "override-query-id",
      clickhouse_settings: {
        output_format_json_quote_64bit_integers: 1,
        output_format_json_quote_64bit_floats: 0,
        output_format_json_quote_decimals: 0,
        output_format_json_quote_denormals: 0,
        output_format_json_named_tuples_as_objects: 1,
        join_use_nulls: 0,
        max_threads: 2,
      },
    });
  });

  it("requires a query-capable client for execution", async () => {
    const query = db.selectFrom("event_logs").selectAll();

    await expect(query.execute()).rejects.toThrow(
      "No ClickHouse client configured. Pass one to execute() or createClickHouseDB().",
    );
  });

  it("accepts a pre-built SelectQueryBuilder in .with()", () => {
    const prebuilt = db
      .selectFrom("event_logs as e")
      .select("e.user_id")
      .where("e.event_type", "=", "signup")
      .groupBy("e.user_id");

    const query = db
      .with("active_users", prebuilt)
      .selectFrom("active_users as au")
      .select("au.user_id")
      .orderBy("au.user_id", "asc")
      .toSQL();

    expect(query.query).toBe(
      "WITH active_users AS (SELECT e.user_id FROM event_logs AS e WHERE e.event_type = {p0:String} GROUP BY e.user_id) SELECT au.user_id FROM active_users AS au ORDER BY au.user_id ASC",
    );
    expect(query.params).toEqual({ p0: "signup" });
  });

  it("compiles dictGet with single key", () => {
    const query = db
      .selectFrom("typed_samples as t")
      .selectExpr((eb) => [eb.fn.dictGet("partner_rates", "rate_cents", "t.id").as("rate")])
      .toSQL();

    expect(query.query).toBe(
      "SELECT dictGet('partner_rates', 'rate_cents', t.id) AS rate FROM typed_samples AS t",
    );
    expect(query.params).toEqual({});
  });

  it("compiles dictGet with composite key", () => {
    const query = db
      .selectFrom("typed_samples as t")
      .selectExpr((eb) => [
        eb.fn.dictGet("partner_rates", "rate_cents", ["t.id", "t.label"]).as("composite_rate"),
      ])
      .toSQL();

    expect(query.query).toBe(
      "SELECT dictGet('partner_rates', 'rate_cents', tuple(t.id, t.label)) AS composite_rate FROM typed_samples AS t",
    );
    expect(query.params).toEqual({});
  });

  it("compiles dictGetOrDefault with fallback value", () => {
    const query = db
      .selectFrom("typed_samples as t")
      .selectExpr((eb) => [
        eb.fn.dictGetOrDefault("partner_rates", "currency", "t.label", "USD").as("currency"),
      ])
      .toSQL();

    expect(query.query).toBe(
      "SELECT dictGetOrDefault('partner_rates', 'currency', t.label, {p0:String}) AS currency FROM typed_samples AS t",
    );
    expect(query.params).toEqual({ p0: "USD" });
  });

  it("compiles dictHas", () => {
    const query = db
      .selectFrom("typed_samples as t")
      .selectExpr((eb) => [eb.fn.dictHas("partner_rates", "t.id").as("has_rate")])
      .toSQL();

    expect(query.query).toBe(
      "SELECT dictHas('partner_rates', t.id) AS has_rate FROM typed_samples AS t",
    );
    expect(query.params).toEqual({});
  });

  it("compiles dictGet with range date for RANGE_HASHED", () => {
    const query = db
      .selectFrom("typed_samples as t")
      .selectExpr((eb) => [
        eb.fn.dictGet("partner_rates", "rate_cents", "t.id", "t.created_at").as("rate_at_date"),
      ])
      .toSQL();

    expect(query.query).toBe(
      "SELECT dictGet('partner_rates', 'rate_cents', t.id, t.created_at) AS rate_at_date FROM typed_samples AS t",
    );
    expect(query.params).toEqual({});
  });

  it("compiles dictGetOrDefault with range date for RANGE_HASHED", () => {
    const query = db
      .selectFrom("typed_samples as t")
      .selectExpr((eb) => [
        eb.fn
          .dictGetOrDefault("partner_rates", "currency", "t.id", "USD", "t.created_at")
          .as("currency_at_date"),
      ])
      .toSQL();

    expect(query.query).toBe(
      "SELECT dictGetOrDefault('partner_rates', 'currency', t.id, t.created_at, {p0:String}) AS currency_at_date FROM typed_samples AS t",
    );
    expect(query.params).toEqual({ p0: "USD" });
  });

  it("compiles dictHas with range date for RANGE_HASHED", () => {
    const query = db
      .selectFrom("typed_samples as t")
      .selectExpr((eb) => [
        eb.fn.dictHas("partner_rates", "t.id", "t.created_at").as("has_rate_at_date"),
      ])
      .toSQL();

    expect(query.query).toBe(
      "SELECT dictHas('partner_rates', t.id, t.created_at) AS has_rate_at_date FROM typed_samples AS t",
    );
    expect(query.params).toEqual({});
  });

  it("compiles nested dictGet with param range date", () => {
    const query = db
      .selectFrom("typed_samples as t")
      .selectExpr((eb) => [
        eb.fn
          .dictGet(
            "partner_rates",
            "rate_cents",
            eb.fn.dictGet("partner_rates", "rate_cents", "t.id"),
            eb.fn.toDate(eb.fn.coalesce("t.created_at", eb.val(param("1970-01-01", "Date")))),
          )
          .as("nested_rate"),
      ])
      .toSQL();

    expect(query.query).toBe(
      "SELECT dictGet('partner_rates', 'rate_cents', dictGet('partner_rates', 'rate_cents', t.id), toDate(coalesce(t.created_at, {p0:Date}))) AS nested_rate FROM typed_samples AS t",
    );
    expect(query.params).toEqual({ p0: "1970-01-01" });
  });
});
