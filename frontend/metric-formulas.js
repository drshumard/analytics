// The workspace rebuilds the field list in place when a different funnel loads.
function reference(name, flags) {
  const escaped = name.replace(/[.*+?^${}()|[\]\\]/g, "\\$&");
  return new RegExp("\\b" + escaped + "\\b", flags);
}

export const formulaReferences = (formula, name) => reference(name, "i").test(formula);

export function createFormulaEvaluator(fields) {
  return (formula, row, context = {}) => {
    try {
      let expression = formula.trim();
      for (const key of fields) expression = expression.replace(reference(key, "gi"), String(Number(row[key]) || 0));
      for (const [name, value] of Object.entries(context)) {
        expression = expression.replace(reference(name, "gi"), String(Number(value) || 0));
      }
      if (/[^0-9+\-*/().%\s]/.test(expression)) return null;
      expression = expression.replace(/%/g, "/100*");
      const result = Function('"use strict"; return (' + expression + ')')();
      return Number.isFinite(result) ? Math.round(result * 100) / 100 : null;
    } catch {
      return null;
    }
  };
}
