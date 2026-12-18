import {
  createClickHouseDB,
  param,
  type InferResult,
  type TypedView,
  type TypedDictionary,
  type PredicateBuilder,
} from "../src";

type DB = {
  accounts: TypedView<{ id: number; country: string; tags: string[] }>;
  visits: { id: number; country: string };
  archived: { id: string; country: string; tags: string[] };
  payments: { amount: number; refund: number | null; label: string };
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

// @ts-expect-error a count is a quoted UInt64
const wrong: InferResult<typeof counts> = { n: 2 };
void wrong;
// @ts-expect-error missing source
db.predicate("unknown as a", (eb) => eb.val(1));
// @ts-expect-error dictionaries are not selectable
db.predicate("regions", (eb) => eb.val(1));
declare const alias: string;
// @ts-expect-error the required alias must be statically known
db.predicate(`accounts as ${alias}`, (eb) => eb.val(1));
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
