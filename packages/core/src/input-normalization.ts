function padNumber(value: number, width = 2): string {
  return globalThis.String(value).padStart(width, "0");
}

function formatDateValue(value: Date): string {
  return `${value.getUTCFullYear()}-${padNumber(value.getUTCMonth() + 1)}-${padNumber(value.getUTCDate())}`;
}

function formatDateTimeValue(value: Date, precision = 0): string {
  const base = `${formatDateValue(value)} ${padNumber(value.getUTCHours())}:${padNumber(value.getUTCMinutes())}:${padNumber(value.getUTCSeconds())}`;

  if (precision <= 0) {
    return base;
  }

  const milliseconds = padNumber(value.getUTCMilliseconds(), 3);

  const fractional =
    precision <= 3 ? milliseconds.slice(0, precision) : milliseconds.padEnd(precision, "0");

  return `${base}.${fractional}`;
}

const integerType = /^(U?)Int(8|16|32|64|128|256)$/;

export function normalizeClickHouseInputValue(value: unknown, clickhouseType: string): unknown {
  // The HTTP client quotes strings inside arrays. Integer arrays containing
  // decimal text need a single parameter in ClickHouse's array text format.
  // Keep the compiled params JSON-serializable, including for nested arrays.
  let needsIntegerText = false;
  const normalize = (value: unknown, type: string): unknown => {
    if (value === null || value === undefined) return value;
    if (type.startsWith("LowCardinality(") && type.endsWith(")")) {
      return normalize(value, type.slice("LowCardinality(".length, -1).trim());
    }
    if (type.startsWith("Nullable(") && type.endsWith(")")) {
      return normalize(value, type.slice("Nullable(".length, -1).trim());
    }
    if (type.startsWith("Array(") && type.endsWith(")") && Array.isArray(value)) {
      const memberType = type.slice("Array(".length, -1).trim();
      return value.map((member) => normalize(member, memberType));
    }
    const integer = integerType.exec(type);
    if (
      integer &&
      (typeof value === "number" || typeof value === "bigint" || typeof value === "string")
    ) {
      if (typeof value === "number" && !Number.isSafeInteger(value)) {
        throw new RangeError(
          `Expected a safe integer for ${type}. Use a bigint or an exact integer string with param().`,
        );
      }
      if (typeof value === "string" && !/^[+-]?\d+$/.test(value)) {
        throw new RangeError(`Expected an integer string for ${type}.`);
      }
      // Out-of-range bindings can wrap silently on the server.
      const bits = Number(integer[2]);
      const n = BigInt(value);
      if ((integer[1] ? BigInt.asUintN(bits, n) : BigInt.asIntN(bits, n)) !== n) {
        throw new RangeError(
          `Parameter is outside the ${type} range. Use param() with a type that fits the value.`,
        );
      }
      if (typeof value === "number") return value;
      needsIntegerText = true;
      return n.toString();
    }
    return normalizeScalar(value, type);
  };
  const normalized = normalize(value, clickhouseType.trim());
  return needsIntegerText && Array.isArray(normalized)
    ? formatIntegerArray(normalized)
    : normalized;
}

function formatIntegerArray(values: unknown[]): string {
  return `[${values
    .map((entry) => {
      if (Array.isArray(entry)) return formatIntegerArray(entry);
      if (entry === null || entry === undefined) return "NULL";
      if (typeof entry === "number" || typeof entry === "string") return entry;
      throw new TypeError("Expected integer array elements.");
    })
    .join(",")}]`;
}

function normalizeScalar(value: unknown, clickhouseType: string): unknown {
  if (typeof value === "bigint") {
    return value.toString();
  }

  if (value instanceof globalThis.Date) {
    if (clickhouseType === "Date" || clickhouseType === "Date32") {
      return formatDateValue(value);
    }

    if (clickhouseType === "DateTime") {
      return formatDateTimeValue(value);
    }

    const dateTime64Match = /^DateTime64\((\d+)(?:,\s*'UTC')?\)$/.exec(clickhouseType);

    if (dateTime64Match) {
      return formatDateTimeValue(value, Number(dateTime64Match[1]));
    }
  }

  return value;
}

export function normalizeInsertValue(value: unknown): unknown {
  if (value === null || value === undefined) {
    return value;
  }

  if (typeof value === "bigint") {
    return value.toString();
  }

  if (globalThis.Array.isArray(value)) {
    return value.map((entry) => normalizeInsertValue(entry));
  }

  if (value instanceof globalThis.Date) {
    return value;
  }

  if (typeof value === "object") {
    return Object.fromEntries(
      Object.entries(value).map(([key, entry]) => [key, normalizeInsertValue(entry)]),
    );
  }

  return value;
}
