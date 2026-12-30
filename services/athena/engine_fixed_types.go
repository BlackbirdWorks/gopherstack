package athena

import "strings"

// fixedResultType is the Trino result type of aggregates whose type does not depend on their arguments.
func fixedResultType(name string) string {
	switch name {
	case "bitwise_and_agg", "bitwise_or_agg", "bitwise_xor_agg":
		return typeBigint
	case "nan", "skewness", "kurtosis", "regr_slope", "regr_intercept", "stddev", "stddev_samp", "stddev_pop",
		"variance", "var_samp", "var_pop":
		return typeDouble
	default:
		return ""
	}
}

// fixedOutputs names, per top-level output column, the type of a lone aggregate call with a fixed result type;
// it keeps a zero-row result from falling back to varchar when no value reveals the type.
func fixedOutputs(query string) []string {
	toks, err := tokenize(query)
	if err != nil {
		return nil
	}

	sig := significant(toks)

	sel := outermostSelect(sig)
	if sel < 0 {
		return nil
	}

	items := selectItems(sig, sel)
	out := make([]string, len(items))

	for k, item := range items {
		expr, _ := splitAliasSig(item)
		expr = stripParens(expr)

		if len(expr) >= argsThree && expr[0].kind == tkWord && expr[1].isPunct("(") &&
			matchParen(expr, 1) == len(expr)-1 {
			out[k] = fixedResultType(strings.ToLower(expr[0].text))
		}
	}

	return out
}
