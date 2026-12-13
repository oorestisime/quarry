// Loaded directly by Oxlint's JS plugin host. No Quarry runtime or type checker.
const modifiers = new Map([
  [
    "query",
    new Set([
      "where",
      "whereRef",
      "whereNull",
      "whereNotNull",
      "prewhere",
      "prewhereRef",
      "having",
      "select",
      "selectAll",
      "selectExpr",
      "groupBy",
      "orderBy",
      "limit",
      "offset",
      "limitBy",
      "distinct",
      "distinctOn",
      "final",
      "settings",
      "unionAll",
      "withTotals",
      "innerJoin",
      "leftJoin",
      "leftJoinNullable",
      "leftAntiJoin",
      "arrayJoin",
      "leftArrayJoin",
    ]),
  ],
  ["insert", new Set(["columns", "values", "fromSelect"])],
  ["table", new Set(["as", "final"])],
]);

function unwrap(node) {
  while (
    [
      "ChainExpression",
      "TSNonNullExpression",
      "TSAsExpression",
      "TSSatisfiesExpression",
      "TSTypeAssertion",
    ].includes(node?.type)
  ) {
    node = node.expression;
  }
  return node;
}

function method(call) {
  if (
    call?.type === "CallExpression" &&
    call.callee.type === "MemberExpression" &&
    !call.callee.computed
  )
    return call.callee.property.name;
}

function create(context) {
  const dbImports = context.options[0]?.dbImports ?? {};

  function binding(id) {
    let scope = context.sourceCode.getScope(id);
    while (scope && !scope.set.has(id.name)) scope = scope.upper;
    return scope?.set.get(id.name);
  }

  function preserves(expr, variable, kind) {
    let node = unwrap(expr);
    const methods = modifiers.get(kind);
    if (!methods) return false;
    while (methods.has(method(node))) node = unwrap(node.callee.object);
    if (node?.type === "ConditionalExpression")
      return (
        preserves(node.consequent, variable, kind) && preserves(node.alternate, variable, kind)
      );
    if (node?.type === "LogicalExpression")
      return preserves(node.left, variable, kind) && preserves(node.right, variable, kind);
    return node?.type === "Identifier" && binding(node) === variable;
  }

  // Follow lexical bindings, not the spelling of a local variable. Unknown
  // helpers, parameters or replacement assignments break the chain of proof.
  function origin(expr, seen = new Set()) {
    const node = unwrap(expr);
    if (!node) return;
    if (node.type === "Identifier") {
      const variable = binding(node);
      if (!variable || seen.has(variable) || variable.defs.length !== 1) return;
      seen.add(variable);
      const def = variable.defs[0].node;
      if (
        def.type === "ImportSpecifier" ||
        def.type === "ImportNamespaceSpecifier" ||
        def.type === "ImportDefaultSpecifier"
      ) {
        if (def.importKind === "type" || def.parent.importKind === "type") return;
        const source = def.parent.source.value;
        if (source === "quarry" || source === "@oorestisime/quarry") {
          if (def.type === "ImportNamespaceSpecifier") return "namespace";
          if (def.imported?.name === "createClickHouseDB") return "factory";
        }
        if (!Object.hasOwn(dbImports, source)) return;
        if (def.type === "ImportNamespaceSpecifier") return `module:${dbImports[source]}`;
        const imported = def.type === "ImportDefaultSpecifier" ? "default" : def.imported.name;
        if (dbImports[source] === imported) return "database";
        return;
      }
      if (def.type !== "VariableDeclarator" || def.id.type !== "Identifier") return;
      const initial = origin(def.init, seen);
      if (!initial) return;
      for (const ref of variable.references) {
        if (!ref.isWrite() || ref.init) continue;
        // `q = q.where(...)` preserves the receiver. Mixing in another
        // builder makes even calls earlier in the file ambiguous in closures.
        if (!preserves(ref.writeExpr, variable, initial)) return;
      }
      return initial;
    }
    if (
      node.type === "MemberExpression" &&
      !node.computed &&
      origin(node.object, seen) === `module:${node.property.name}`
    )
      return "database";
    if (node.type !== "CallExpression") return;
    if (node.callee.type === "Identifier" && origin(node.callee, seen) === "factory")
      return "database";
    const name = method(node);
    if (!name) return;
    const receiver = origin(node.callee.object, seen);
    if (receiver === "namespace" && name === "createClickHouseDB") return "database";
    if (receiver === "database" && name === "with") return "database";
    if (receiver === "database" && name === "selectFrom") return "query";
    if (receiver === "database" && name === "insertInto") return "insert";
    if (receiver === "database" && name === "table") return "table";
    if (modifiers.get(receiver)?.has(name)) return receiver;
  }

  function discarded(expr) {
    const node = unwrap(expr);
    // Follow only branches whose value is discarded by the statement.
    // Don't descend into arguments, assignments, callbacks or terminal calls.
    if (node.type === "LogicalExpression") return discarded(node.right);
    if (node.type === "ConditionalExpression") {
      discarded(node.consequent);
      return discarded(node.alternate);
    }
    if (node.type === "SequenceExpression") return node.expressions.forEach(discarded);
    if (
      node.type === "AwaitExpression" ||
      (node.type === "UnaryExpression" && node.operator === "void")
    )
      return discarded(node.argument);
    const name = method(node);
    if (!name || !modifiers.get(origin(node.callee.object))?.has(name)) return;
    context.report({
      node: node.callee.property,
      message: `Discarded Quarry query ending in ${name}(). Builders are immutable. Assign the result, return it or continue the chain.`,
    });
  }
  return { ExpressionStatement: (statement) => discarded(statement.expression) };
}

export default {
  meta: { name: "quarry" },
  rules: {
    "no-discarded-query": {
      meta: {
        type: "problem",
        schema: [
          {
            type: "object",
            properties: { dbImports: { type: "object", additionalProperties: { type: "string" } } },
            additionalProperties: false,
          },
        ],
      },
      create,
    },
  },
};
