import type { Expression, FunctionNode } from "@clickhouse/parser";
import type { Params, Report } from "./inspect";

interface Constant {
  type: string;
  value: unknown;
}

// Only reason about known inputs. Never reconstruct SQL from bound values.
export function constant(node: Expression | undefined, params: Params): Constant | undefined {
  // The parser also stores NaN and infinity as null with a nonfinite tag.
  if (node?.type === "Literal" && !node.nonfinite)
    return { type: node.value_type, value: node.value };
  if (node?.type === "QueryParameter" && params && Object.hasOwn(params, node.name)) {
    return { type: node.param_type, value: params[node.name] };
  }
}

function integer(input: Constant | undefined): bigint | undefined {
  if (!input || !/^U?Int(8|16|32|64|128|256)$/.test(input.type)) return;
  const value = input.value;
  if (typeof value === "number" && !Number.isSafeInteger(value)) return;
  if (typeof value === "bigint" || typeof value === "number") return BigInt(value);
  if (typeof value === "string" && /^-?\d{1,78}$/.test(value)) return BigInt(value);
}

export function checkConversion(node: FunctionNode, params: Params, report: Report): void {
  const [first, second] = node.arguments;
  const input = constant(first, params);
  if (!input) return;
  const target = /^to(U?Int(8|16|32|64))$/.exec(node.name);
  if (target) {
    const n = integer(input);
    if (n === undefined) return;
    const narrow = target[1].startsWith("U") ? BigInt.asUintN : BigInt.asIntN;
    if (narrow(Number(target[2]), n) !== n) {
      report(
        "integer-conversion-overflow",
        node,
        `${node.name} wraps this integer instead of checking its range. Use accurateCastOrNull(value, '${target[1]}') or a wider type.`,
      );
    }
    return;
  }
  const scale = integer(constant(second, params));
  if (node.name === "toDateTime64" && scale === 3n) {
    const n = integer(input);
    if (n !== undefined && n >= 1_000_000_000_000n && n < 10_000_000_000_000n) {
      report(
        "datetime64-epoch-unit",
        node,
        "toDateTime64(number, 3) reads seconds, not milliseconds. This 13-digit input is outside the seconds range. For Unix milliseconds use fromUnixTimestamp64Milli.",
      );
    }
  }
  if (
    node.name === "toDecimal64" &&
    input.type === "Float64" &&
    scale !== undefined &&
    scale >= 1n &&
    scale <= 9n
  ) {
    // Restrict this to plain decimals that fit at the requested scale. A
    // fractional scaled result alone isn't evidence of accidental truncation.
    const parts = /^(-?\d+)\.(\d+)$/.exec(String(input.value));
    if (!parts || parts[2].length > Number(scale)) return;
    const intended = Number(parts[1] + parts[2].padEnd(Number(scale), "0"));
    const scaled = Number(input.value) * 10 ** Number(scale);
    if (Number.isSafeInteger(intended) && Math.trunc(scaled) !== intended) {
      report(
        "decimal-float-truncation",
        node,
        "toDecimal64 scales a Float64 before truncating. This value can lose a unit at the requested scale. Pass the original decimal as a string.",
      );
    }
  }
}
