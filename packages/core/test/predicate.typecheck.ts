import {
  createClickHouseDB,
  param,
  sql,
  type InferResult,
  type TypedView,
  type TypedDictionary,
  type PredicateBuilder,
} from "../src";

type DB = {
  accounts: TypedView<{ id: number; country: string; tags: string[] }>;
  visits: { id: number; country: string };
  archived: { id: string; country: string; tags: string[] };
  payments: {
    amount: number;
    refund: number | null;
    label: string;
    status: "new" | "paid";
    active: boolean | null;
  };
  regions: TypedDictionary<{ name: string }>;
};

const db = createClickHouseDB<DB>();
const inCountries = (eb: PredicateBuilder<DB, "accounts as a">) =>
  eb.cmp("a.country", "in", ["GR", "FR"]);
const matches = db.predicate("accounts as a", (eb) =>
  eb.and([inCountries(eb), eb.fn.hasAny("a.tags", ["trial"])]),
);
const base = db.selectFrom("accounts as a");
base.where(matches);
declare const min: number | undefined;
const optional = db.predicate("accounts as a", (eb) =>
  min === undefined ? undefined : eb.cmp("a.id", ">", min),
);
if (optional) base.where(optional);
// @ts-expect-error a missing filter requires an explicit application decision
base.where(optional);
const joined = base.innerJoin("visits as v", "v.id", "a.id");
const counts = joined.where(matches).selectExpr((eb) => [eb.fn.countIf(matches(eb)).as("n")]);
const row: InferResult<typeof counts> = { n: "2" };
void row;
const byId = db.predicate("accounts as a", (eb) => eb.cmp("a.id", ">", 1));
base.where((eb) => eb.or([byId(eb), matches(eb)]));
db.selectFrom("visits").where(db.predicate("visits", (eb) => eb.cmp("visits.id", "=", 1)));
db.predicate("payments as p", (eb) => eb.cmpRef("p.amount", ">", "p.refund"));
db.predicate("accounts as a", (eb) => eb.cmp("a.id", "in", eb.val([1, 2])));
db.predicate("payments as p", (eb) => eb.cmp("p.amount", ">", eb.ref("p.refund")));
db.predicate("payments as p", (eb) => eb.cmpRef("p.status", "=", "p.label"));
db.predicate("payments as p", (eb) => eb.cmpRef("p.label", "=", "p.status"));
db.predicate("payments as p", (eb) => eb.cmp("p.status", "=", eb.ref("p.label")));
db.predicate("payments as p", (eb) => eb.ref("p.active"));
db.predicate("payments as p", (eb) => eb.fn.toUInt8("p.refund"));
db.predicate("payments as p", (eb) => eb.val(param(1, "UInt8")));
db.predicate("payments as p", (eb) =>
  eb.and([eb.val(true), eb.fn.like("p.label", "a%"), eb.fn.isNull("p.refund")]),
);
db.predicate("accounts as a", (eb) => sql<boolean>`${eb.ref("a.id")} > 1`);

// @ts-expect-error a count is a quoted UInt64
const wrong: InferResult<typeof counts> = { n: 2 };
void wrong;
// @ts-expect-error missing source
db.predicate("unknown as a", (eb) => eb.val(true));
// @ts-expect-error dictionaries are not selectable
db.predicate("regions", (eb) => eb.val(true));
declare const alias: string;
// @ts-expect-error the required alias must be statically known
db.predicate(`accounts as ${alias}`, (eb) => eb.val(true));
// @ts-expect-error an unqualified reference could be ambiguous after a join
db.predicate("accounts as a", (eb) => eb.cmp("id", "=", 2));
// @ts-expect-error nested functions must qualify columns too
db.predicate("accounts as a", (eb) => eb.fn.has("tags", "trial"));
// @ts-expect-error unknown column
db.predicate("accounts as a", (eb) => eb.cmp("a.missing", "=", 2));
// @ts-expect-error wrong alias
db.predicate("accounts as a", (eb) => eb.cmp("x.id", "=", 2));
// @ts-expect-error incompatible comparison
db.predicate("accounts as a", (eb) => eb.cmp("a.id", "=", "1"));
// @ts-expect-error incompatible explicit parameter
db.predicate("accounts as a", (eb) => eb.cmp("a.id", "=", param("1", "String")));
// @ts-expect-error comparing two references requires compatible values
db.predicate("payments as p", (eb) => eb.cmpRef("p.amount", ">", "p.label"));
// @ts-expect-error expression comparisons cannot widen the left operand to accept a string
db.predicate("accounts as a", (eb) => eb.cmp(eb.ref("a.id"), "=", eb.val("1")));
// @ts-expect-error IN requires a collection on the right
db.predicate("accounts as a", (eb) => eb.cmp("a.id", "in", eb.val(1)));
// @ts-expect-error wrong array element type
db.predicate("accounts as a", (eb) => eb.fn.hasAny("a.tags", [2]));
// @ts-expect-error string expressions aren't predicates
db.predicate("accounts as a", (eb) => eb.ref("a.country"));
// @ts-expect-error a numeric column could be Int32, which ClickHouse rejects as a condition
db.predicate("accounts as a", (eb) => eb.ref("a.id"));
// @ts-expect-error a nullable numeric column is not a condition either
db.predicate("payments as p", (eb) => eb.ref("p.refund"));
// @ts-expect-error a number literal binds as Int64
db.predicate("accounts as a", (eb) => eb.val(1));
// @ts-expect-error an explicitly typed number is not necessarily a UInt8
db.predicate("accounts as a", (eb) => eb.val(param(1, "UInt32")));
// @ts-expect-error numeric expressions cannot be nested in logical groups
db.predicate("accounts as a", (eb) => eb.or([eb.fn.toFloat64("a.id")]));
// @ts-expect-error nested conditional functions need a condition too
db.predicate("accounts as a", (eb) => eb.fn.if(eb.ref("a.id"), true, false));
// @ts-expect-error aggregate conditions cannot be arbitrary numbers
db.predicate("accounts as a", (eb) => eb.fn.isNull(eb.fn.countIf(eb.ref("a.id"))));
// @ts-expect-error an untyped expression is not a comparable operand
db.predicate("accounts as a", (eb) => eb.cmp("a.id", "=", sql`'oops'`));
// @ts-expect-error comparison of different column types is rejected for expression operands
db.predicate("payments as p", (eb) => eb.cmp("p.amount", "=", eb.ref("p.label")));
// @ts-expect-error logical groups also require predicate operands
db.predicate("accounts as a", (eb) => eb.and([eb.ref("a.country")]));
// @ts-expect-error wrong alias
db.selectFrom("accounts as other").where(matches);
// @ts-expect-error correct alias but missing tags
db.selectFrom("visits as a").where(matches);
// @ts-expect-error correct alias but incompatible id
db.selectFrom("archived as a").where(byId);
// @ts-expect-error nullable join is not equivalent to a required row
db.selectFrom("visits as v").leftJoinNullable("accounts as a", "v.id", "a.id").where(matches);
// @ts-expect-error aggregate calls check the same scope
db.selectFrom("visits as v").selectExpr((eb) => [eb.fn.countIf(matches(eb)).as("n")]);
