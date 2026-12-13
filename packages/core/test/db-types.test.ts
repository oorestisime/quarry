import { describe, expect, it } from "vitest";
import {
  createClickHouseDB,
  param,
  type ClickHouseDate,
  type ClickHouseDateTime64,
  type ClickHouseUInt64,
  type ColumnType,
  type TypedTable,
  type TypedView,
} from "../src";

interface DbTypesTestDB {
  users: TypedTable<{
    id: number;
    created_at: ClickHouseDateTime64;
    big_user_id: ClickHouseUInt64;
    custom_metric: ColumnType<string, number, number>;
  }>;
  daily_users: TypedView<{
    signup_date: ClickHouseDate;
    total_users: ClickHouseUInt64;
  }>;
}

const db = createClickHouseDB<DbTypesTestDB>();

describe("db types helpers", () => {
  it("rejects integer parameters that would wrap or have already lost precision", () => {
    const users = db.selectFrom("users").select("id");
    const boundary = 2n ** 63n;
    for (const id of [-boundary - 1n, boundary, 2n ** 64n - 1n]) {
      expect(() => users.where("big_user_id", "=", id).toSQL()).toThrow(/Int64 range.*param/);
    }
    expect(() => users.where("big_user_id", "in", [1n, boundary]).toSQL()).toThrow(/Int64 range/);
    expect(() => users.where("big_user_id", "=", Number(boundary)).toSQL()).toThrow(/safe integer/);
    for (const id of [-1n, 2n ** 64n, "18446744073709551616"]) {
      expect(() => users.where("big_user_id", "=", param(id, "UInt64")).toSQL()).toThrow(
        /UInt64 range/,
      );
    }
    expect(() => users.where("id", "=", param(256, "UInt8")).toSQL()).toThrow(/UInt8 range/);
    expect(users.where("big_user_id", "in", [-boundary, boundary - 1n]).toSQL().params).toEqual({
      p0: "[-9223372036854775808,9223372036854775807]",
    });
  });

  it("keeps JSON-serializable parameters for nested exact integer arrays", () => {
    const compile = (ids: (string | null)[][]) =>
      db
        .selectFrom("users")
        .selectExpr((eb) => [eb.val(param(ids, "Array(Array(Nullable(UInt64)))")).as("ids")])
        .toSQL();
    const compiled = compile([["18446744073709551615", null], ["42"]]);
    expect(JSON.parse(JSON.stringify(compiled)).params).toEqual({
      p0: "[[18446744073709551615,NULL],[42]]",
    });
    expect(() => compile([["1"], ["2,3"]])).toThrow(/integer string/);
    expect(() => compile([["1"], ["-1"]])).toThrow(/UInt64 range/);
    expect(db.selectFrom("users").select("id").where("id", "in", [1, 2]).toSQL().params).toEqual({
      p0: [1, 2],
    });
  });

  it("compiles queries against typed tables and typed views", () => {
    const query = db
      .selectFrom("users as u")
      .leftJoin("daily_users as d", "u.created_at", "d.signup_date")
      .select("u.id", "u.created_at", "u.big_user_id", "d.total_users")
      .where("u.custom_metric", "=", 7)
      .where("u.created_at", ">=", param(new Date("2025-01-01T00:00:00.000Z"), "DateTime64(3)"))
      .orderBy("u.id", "asc")
      .toSQL();

    expect(query.query).toBe(
      "SELECT u.id, u.created_at, u.big_user_id, d.total_users FROM users AS u LEFT JOIN daily_users AS d ON u.created_at = d.signup_date WHERE u.custom_metric = {p0:Int64} AND u.created_at >= {p1:DateTime64(3)} ORDER BY u.id ASC",
    );
    expect(query.params).toEqual({
      p0: 7,
      p1: "2025-01-01 00:00:00.000",
    });
  });

  it("still builds explicit table sources for typed tables", () => {
    const query = db
      .selectFrom(db.table("users").as("u").final())
      .select("u.id", "u.big_user_id")
      .toSQL();

    expect(query.query).toBe("SELECT u.id, u.big_user_id FROM users AS u FINAL");
    expect(query.params).toEqual({});
  });

  it("compiles inserts for typed tables without changing runtime payloads", () => {
    const compiled = db
      .insertInto("users")
      .values([
        {
          id: 1,
          created_at: "2025-01-01 00:00:00.000",
          big_user_id: "42",
          custom_metric: 9,
        },
      ])
      .toSQL();

    expect(compiled.query).toBe("INSERT INTO users FORMAT JSONEachRow");
    expect(compiled.params).toEqual({});
    expect(compiled.values).toEqual([
      {
        id: 1,
        created_at: "2025-01-01 00:00:00.000",
        big_user_id: "42",
        custom_metric: 9,
      },
    ]);
  });
});
