package filter

import (
	"fmt"
	"strings"
)

var supported = map[string]struct{}{
	"eq": {}, "neq": {}, "lt": {}, "lte": {}, "gt": {}, "gte": {}, "in": {},
	"like": {}, "ilike": {}, "is": {}, "match": {}, "imatch": {}, "isdistinct": {},
}

type Expression struct {
	Column   string
	Operator string
	Value    string
	Negate   bool
}

func Parse(raw string) ([]Expression, error) {
	if strings.TrimSpace(raw) == "" {
		return nil, nil
	}
	segments := splitTopLevel(raw)
	out := make([]Expression, 0, len(segments))
	for _, segment := range segments {
		segment = strings.TrimSpace(segment)
		if segment == "" {
			return nil, fmt.Errorf("filter must not contain empty segments")
		}
		columnAndExpression := strings.SplitN(segment, "=", 2)
		if len(columnAndExpression) != 2 || columnAndExpression[0] == "" {
			return nil, fmt.Errorf("invalid filter segment %q", segment)
		}
		opAndValue := columnAndExpression[1]
		negate := false
		if strings.HasPrefix(opAndValue, "not.") {
			negate = true
			opAndValue = strings.TrimPrefix(opAndValue, "not.")
		}
		parts := strings.SplitN(opAndValue, ".", 2)
		if len(parts) != 2 {
			return nil, fmt.Errorf("invalid filter expression %q", opAndValue)
		}
		op := strings.ToLower(parts[0])
		if _, ok := supported[op]; !ok {
			return nil, fmt.Errorf("unsupported filter operator %q", op)
		}
		value := parts[1]
		if op == "in" {
			if len(value) < 2 || value[0] != '(' || value[len(value)-1] != ')' {
				return nil, fmt.Errorf("`in` filter value must be wrapped by parentheses")
			}
			value = value[1 : len(value)-1]
		}
		out = append(out, Expression{Column: strings.TrimSpace(columnAndExpression[0]), Operator: op, Value: value, Negate: negate})
	}
	return out, nil
}

func splitTopLevel(raw string) []string {
	var out []string
	start, depth := 0, 0
	for index, char := range raw {
		switch char {
		case '(':
			depth++
		case ')':
			if depth > 0 {
				depth--
			}
		case ',':
			if depth == 0 {
				out = append(out, raw[start:index])
				start = index + 1
			}
		}
	}
	return append(out, raw[start:])
}
