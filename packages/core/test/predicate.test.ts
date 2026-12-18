import { expect, it } from "vitest";
import { createClickHouseDB } from "../src";

it("leaves absent predicates to the caller", () => {
  const db = createClickHouseDB<{ events: { id: number } }>();
  expect(db.predicate("events", () => undefined)).toBeUndefined();
});

it("preserves grouped conditions and binds every use in its enclosing query", () => {
  const db = createClickHouseDB<{ events: { id: number; kind: string } }>();
  const kind = (value: string) => db.predicate("events as e", (eb) => eb.cmp("e.kind", "=", value));
  const purchase = kind("purchase");
  const converted = db.predicate("events as e", (eb) => eb.or([purchase(eb), kind("upgrade")(eb)]));
  const base = db.selectFrom("events as e").where("e.id", ">", 5);
  expect(
    base
      .selectExpr((eb) => [eb.fn.countIf(purchase(eb)).as("n")])
      .where(converted)
      .toSQL(),
  ).toEqual({
    query:
      "SELECT countIf(e.kind = {p0:String}) AS n FROM events AS e WHERE e.id > {p1:Int64} AND (e.kind = {p2:String} OR e.kind = {p3:String})",
    params: { p0: "purchase", p1: 5, p2: "purchase", p3: "upgrade" },
  });
  expect(base.select("e.id").where(purchase).toSQL().params).toEqual({ p0: 5, p1: "purchase" });
});
