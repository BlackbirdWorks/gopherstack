package expr_test

import (
	"fmt"
	"testing"

	"github.com/blackbirdworks/gopherstack/services/dynamodb/expr"

	"github.com/google/go-cmp/cmp"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestEvaluator_UnwrapAttributeValue(t *testing.T) {
	t.Parallel()

	eval := &expr.Evaluator{}
	tests := []struct {
		input    any
		expected any
		name     string
	}{
		{name: "String", input: map[string]any{"S": "val"}, expected: "val"},
		{name: "Number", input: map[string]any{"N": "123"}, expected: "123"},
		{name: "Binary", input: map[string]any{"B": []byte("bin")}, expected: []byte("bin")},
		{name: "Bool", input: map[string]any{"BOOL": true}, expected: true},
		{name: "Null", input: map[string]any{"NULL": true}, expected: nil},
		{
			name:     "Map",
			input:    map[string]any{"M": map[string]any{"k": "v"}},
			expected: map[string]any{"k": "v"},
		},
		{name: "List", input: map[string]any{"L": []any{"a"}}, expected: []any{"a"}},
		{name: "StringSet", input: map[string]any{"SS": []string{"a"}}, expected: []string{"a"}},
		{name: "NumberSet", input: map[string]any{"NS": []string{"1"}}, expected: []string{"1"}},
		{
			name:     "BinarySet",
			input:    map[string]any{"BS": [][]byte{[]byte("a")}},
			expected: [][]byte{[]byte("a")},
		},
		{name: "RawValue", input: "raw", expected: "raw"},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			assert.Equal(t, tt.expected, eval.UnwrapAttributeValue(tt.input))
		})
	}
}

func TestEvaluator_CalculateSize(t *testing.T) {
	t.Parallel()

	eval := &expr.Evaluator{}
	tests := []struct {
		input    any
		name     string
		expected float64
	}{
		{name: "String", input: map[string]any{"S": "abc"}, expected: 3},
		{name: "Binary", input: map[string]any{"B": []byte{1, 2}}, expected: 2},
		{name: "List", input: map[string]any{"L": []any{1, 2, 3}}, expected: 3},
		{name: "Map", input: map[string]any{"M": map[string]any{"k": "v"}}, expected: 1},
		{name: "StringSet", input: map[string]any{"SS": []string{"a", "b"}}, expected: 2},
		{name: "BinarySet", input: map[string]any{"BS": [][]byte{[]byte("a")}}, expected: 1},
		{name: "Unsupported", input: map[string]any{"BOOL": true}, expected: 0},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			got, err := eval.CalculateSize(tt.input)
			if tt.expected == 0 && tt.name == "Unsupported" {
				require.Error(t, err)
			} else {
				require.NoError(t, err)
				assert.InDelta(t, tt.expected, got, 0)
			}
		})
	}
}

func TestEvaluator_Evaluate_Errors(t *testing.T) {
	t.Parallel()

	eval := &expr.Evaluator{
		AttrValues: map[string]any{":v": map[string]any{"S": "val"}},
	}

	t.Run("ValuePlaceholderNotFound", func(t *testing.T) {
		t.Parallel()
		_, err := eval.Evaluate(&expr.ValuePlaceholder{Name: ":missing"})
		assert.ErrorIs(t, err, expr.ErrValuePlaceholderNotFound)
	})

	t.Run("UnsupportedNode", func(t *testing.T) {
		t.Parallel()
		_, err := eval.Evaluate(nil)
		assert.ErrorIs(t, err, expr.ErrUnsupportedNodeType)
	})
}

func TestEvaluator_ApplyUpdate(t *testing.T) {
	t.Parallel()

	tests := []struct {
		item       map[string]any
		attrValues map[string]any
		expected   map[string]any
		update     *expr.UpdateExpr
		name       string
	}{
		{
			name: "SET top-level field",
			item: map[string]any{"a": map[string]any{"S": "val1"}},
			attrValues: map[string]any{
				":newVal": map[string]any{"S": "new"},
			},
			update: &expr.UpdateExpr{
				Actions: []expr.UpdateAction{
					{
						Type: expr.TokenSET,
						Items: []expr.UpdateItem{
							{
								Path: &expr.PathExpr{
									Elements: []expr.PathElement{
										{Name: "a", Type: expr.ElementKey},
									},
								},
								Value: &expr.ValuePlaceholder{Name: ":newVal"},
							},
						},
					},
				},
			},
			expected: map[string]any{"a": map[string]any{"S": "new"}},
		},
		{
			name: "REMOVE nested field",
			item: map[string]any{
				"c": map[string]any{"M": map[string]any{"d": map[string]any{"S": "val2"}}},
			},
			update: &expr.UpdateExpr{
				Actions: []expr.UpdateAction{
					{
						Type: expr.TokenREMOVE,
						Items: []expr.UpdateItem{
							{
								Path: &expr.PathExpr{Elements: []expr.PathElement{
									{Name: "c", Type: expr.ElementKey},
									{Name: "d", Type: expr.ElementKey},
								}},
							},
						},
					},
				},
			},
			expected: map[string]any{"c": map[string]any{"M": map[string]any{}}},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			eval := &expr.Evaluator{
				Item:       tt.item,
				AttrValues: tt.attrValues,
			}
			err := eval.ApplyUpdate(tt.update)
			require.NoError(t, err)

			assert.Empty(t, cmp.Diff(tt.expected, eval.Item), "ApplyUpdate() mismatch")
		})
	}
}

func TestEvaluator_ApplyAdd(t *testing.T) {
	t.Parallel()

	tests := []struct {
		item     map[string]any
		val      map[string]any
		expected map[string]any
		name     string
		path     []expr.PathElement
	}{
		{
			name: "add to existing number",
			item: map[string]any{"num": map[string]any{"N": "10"}},
			path: []expr.PathElement{{Name: "num", Type: expr.ElementKey}},
			val:  map[string]any{"N": "5"},
			expected: map[string]any{
				"num": map[string]any{"N": "15"},
			},
		},
		{
			name: "add to new number",
			item: map[string]any{},
			path: []expr.PathElement{{Name: "num", Type: expr.ElementKey}},
			val:  map[string]any{"N": "1"},
			expected: map[string]any{
				"num": map[string]any{"N": "1"},
			},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			eval := &expr.Evaluator{Item: tt.item}
			err := eval.ExportedApplyAdd(tt.path, tt.val)
			require.NoError(t, err)

			assert.Empty(t, cmp.Diff(tt.expected, eval.Item), "ApplyAdd() mismatch")
		})
	}
}

func TestEvaluator_FunctionErrors(t *testing.T) {
	t.Parallel()

	eval := &expr.Evaluator{}

	tests := []struct {
		wantErr error
		fn      *expr.FunctionExpr
		name    string
	}{
		{
			name: "size wrong args",
			fn: &expr.FunctionExpr{
				Name: "size",
				Args: []expr.Node{
					&expr.ValuePlaceholder{Name: ":v"},
					&expr.ValuePlaceholder{Name: ":v"},
				},
			},
			wantErr: expr.ErrSizeExpectsOneArg,
		},
		{
			name:    "attribute_exists wrong args",
			fn:      &expr.FunctionExpr{Name: "attribute_exists", Args: []expr.Node{}},
			wantErr: expr.ErrAttributeExistsExpectsOne,
		},
		{
			name: "attribute_exists not path",
			fn: &expr.FunctionExpr{
				Name: "attribute_exists",
				Args: []expr.Node{&expr.ValuePlaceholder{Name: ":v"}},
			},
			wantErr: expr.ErrAttributeExistsExpectsPath,
		},
		{
			name:    "attribute_not_exists wrong args",
			fn:      &expr.FunctionExpr{Name: "attribute_not_exists", Args: []expr.Node{}},
			wantErr: expr.ErrAttributeNExistsExpectsOne,
		},
		{
			name: "attribute_not_exists not path",
			fn: &expr.FunctionExpr{
				Name: "attribute_not_exists",
				Args: []expr.Node{&expr.ValuePlaceholder{Name: ":v"}},
			},
			wantErr: expr.ErrAttributeNExistsExpectsPath,
		},
		{
			name: "begins_with wrong args",
			fn: &expr.FunctionExpr{
				Name: "begins_with",
				Args: []expr.Node{&expr.ValuePlaceholder{Name: ":v"}},
			},
			wantErr: expr.ErrBeginsWithExpectsTwo,
		},
		{
			name: "contains wrong args",
			fn: &expr.FunctionExpr{
				Name: "contains",
				Args: []expr.Node{&expr.ValuePlaceholder{Name: ":v"}},
			},
			wantErr: expr.ErrContainsExpectsTwo,
		},
		{
			name:    "unknown function",
			fn:      &expr.FunctionExpr{Name: "unknown"},
			wantErr: expr.ErrUnknownFunction,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			_, err := eval.EvaluateFunction(tt.fn)
			assert.ErrorIs(t, err, tt.wantErr)
		})
	}
}

func TestEvaluator_Mutate_Errors(t *testing.T) {
	t.Parallel()

	eval := &expr.Evaluator{}

	tests := []struct {
		item    any
		wantErr error
		name    string
		path    []expr.PathElement
	}{
		{
			name:    "ExpectedMapForKey",
			item:    []any{},
			path:    []expr.PathElement{{Name: "foo", Type: expr.ElementKey}},
			wantErr: expr.ErrExpectedMapForKey,
		},
		{
			name:    "ExpectedListAtIndex",
			item:    map[string]any{"foo": "bar"},
			path:    []expr.PathElement{{Name: "foo", Type: expr.ElementIndex, Index: 0}},
			wantErr: expr.ErrExpectedListAtIndex,
		},
		{
			name:    "ExpectedListForIndex",
			item:    "not a list",
			path:    []expr.PathElement{{Name: "foo", Type: expr.ElementIndex, Index: 0}},
			wantErr: expr.ErrExpectedListForIndex,
		},
		{
			// A negative list index is not a valid document path; SET must error.
			// (A non-negative out-of-range index appends instead — see
			// TestEvaluator_Mutate_ListIndexOutOfRange.)
			name:    "IndexOutOfRange",
			item:    []any{},
			path:    []expr.PathElement{{Name: "foo", Type: expr.ElementIndex, Index: -1}},
			wantErr: expr.ErrIndexOutOfRange,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			_, err := eval.Mutate(tt.item, tt.path, "val", false)
			assert.ErrorIs(t, err, tt.wantErr)
		})
	}
}

// TestEvaluator_Mutate_ListIndexOutOfRange verifies AWS DynamoDB out-of-range
// list-index semantics for SET and REMOVE update actions:
//   - SET at index >= len appends to the end of the list (no NULL padding, no
//     error). See AWS docs: "If you add an element to a list at an index that
//     is beyond the current end of the list, the element is appended to the end
//     of the list."
//   - REMOVE at an out-of-range index is a silent no-op.
func TestEvaluator_Mutate_ListIndexOutOfRange(t *testing.T) {
	t.Parallel()

	tests := []struct {
		item     any
		value    any
		name     string
		wantList []any
		index    int
		isRemove bool
	}{
		{
			name:     "SET beyond end appends to wrapped list",
			item:     map[string]any{"L": []any{map[string]any{"N": "1"}}},
			index:    5,
			value:    map[string]any{"N": "2"},
			isRemove: false,
			wantList: []any{map[string]any{"N": "1"}, map[string]any{"N": "2"}},
		},
		{
			name:     "SET at exact end appends",
			item:     map[string]any{"L": []any{map[string]any{"S": "a"}}},
			index:    1,
			value:    map[string]any{"S": "b"},
			isRemove: false,
			wantList: []any{map[string]any{"S": "a"}, map[string]any{"S": "b"}},
		},
		{
			name:     "SET into empty list appends",
			item:     map[string]any{"L": []any{}},
			index:    3,
			value:    map[string]any{"S": "x"},
			isRemove: false,
			wantList: []any{map[string]any{"S": "x"}},
		},
		{
			name:     "REMOVE out of range is a no-op",
			item:     map[string]any{"L": []any{map[string]any{"N": "1"}}},
			index:    7,
			value:    nil,
			isRemove: true,
			wantList: []any{map[string]any{"N": "1"}},
		},
		{
			name: "REMOVE in range deletes and shifts",
			item: map[string]any{
				"L": []any{map[string]any{"N": "1"}, map[string]any{"N": "2"}},
			},
			index:    0,
			value:    nil,
			isRemove: true,
			wantList: []any{map[string]any{"N": "2"}},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			eval := &expr.Evaluator{}
			path := []expr.PathElement{{Name: "foo", Type: expr.ElementIndex, Index: tt.index}}

			got, err := eval.Mutate(tt.item, path, tt.value, tt.isRemove)
			require.NoError(t, err)

			gotMap, ok := got.(map[string]any)
			require.True(t, ok, "expected wrapped list result, got %T", got)
			assert.Equal(t, tt.wantList, gotMap["L"])
		})
	}
}

func TestEvaluator_Not(t *testing.T) {
	t.Parallel()

	pathA := []expr.PathElement{{Name: "a", Type: expr.ElementKey}}
	cmp := func(_ string) *expr.ComparisonExpr {
		return &expr.ComparisonExpr{
			Left:     &expr.PathExpr{Elements: pathA},
			Operator: expr.TokenEqual,
			Right:    &expr.ValuePlaceholder{Name: ":v"},
		}
	}

	tests := []struct {
		expr     *expr.NotExpr
		item     map[string]any
		vals     map[string]any
		name     string
		expected bool
	}{
		{
			name:     "not true becomes false",
			expr:     &expr.NotExpr{Expression: cmp("x")},
			item:     map[string]any{"a": map[string]any{"S": "x"}},
			vals:     map[string]any{":v": map[string]any{"S": "x"}},
			expected: false,
		},
		{
			name:     "not false becomes true",
			expr:     &expr.NotExpr{Expression: cmp("x")},
			item:     map[string]any{"a": map[string]any{"S": "y"}},
			vals:     map[string]any{":v": map[string]any{"S": "x"}},
			expected: true,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			ev := &expr.Evaluator{Item: tt.item, AttrValues: tt.vals}
			result, err := ev.Evaluate(tt.expr)
			require.NoError(t, err)
			assert.Equal(t, tt.expected, result)
		})
	}
}

func TestEvaluator_Between(t *testing.T) {
	t.Parallel()

	tests := []struct {
		val      any
		lower    any
		upper    any
		name     string
		expected bool
	}{
		{
			name:     "in range",
			val:      map[string]any{"N": "5"},
			lower:    map[string]any{"N": "1"},
			upper:    map[string]any{"N": "10"},
			expected: true,
		},
		{
			name:     "at lower bound",
			val:      map[string]any{"N": "1"},
			lower:    map[string]any{"N": "1"},
			upper:    map[string]any{"N": "10"},
			expected: true,
		},
		{
			name:     "at upper bound",
			val:      map[string]any{"N": "10"},
			lower:    map[string]any{"N": "1"},
			upper:    map[string]any{"N": "10"},
			expected: true,
		},
		{
			name:     "below range",
			val:      map[string]any{"N": "0"},
			lower:    map[string]any{"N": "1"},
			upper:    map[string]any{"N": "10"},
			expected: false,
		},
		{
			name:     "above range",
			val:      map[string]any{"N": "11"},
			lower:    map[string]any{"N": "1"},
			upper:    map[string]any{"N": "10"},
			expected: false,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			ev := &expr.Evaluator{
				AttrValues: map[string]any{":val": tt.val, ":lo": tt.lower, ":hi": tt.upper},
			}
			node := &expr.BetweenExpr{
				Value: &expr.ValuePlaceholder{Name: ":val"},
				Lower: &expr.ValuePlaceholder{Name: ":lo"},
				Upper: &expr.ValuePlaceholder{Name: ":hi"},
			}
			result, err := ev.Evaluate(node)
			require.NoError(t, err)
			assert.Equal(t, tt.expected, result)
		})
	}
}

func TestEvaluator_In(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name     string
		val      any
		cands    []any
		expected bool
	}{
		{
			name:     "match first",
			val:      map[string]any{"S": "a"},
			cands:    []any{map[string]any{"S": "a"}, map[string]any{"S": "b"}},
			expected: true,
		},
		{
			name:     "match second",
			val:      map[string]any{"S": "b"},
			cands:    []any{map[string]any{"S": "a"}, map[string]any{"S": "b"}},
			expected: true,
		},
		{
			name:     "no match",
			val:      map[string]any{"S": "c"},
			cands:    []any{map[string]any{"S": "a"}, map[string]any{"S": "b"}},
			expected: false,
		},
		{
			name:     "empty candidates",
			val:      map[string]any{"S": "a"},
			cands:    []any{},
			expected: false,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			vals := map[string]any{":val": tt.val}
			candNodes := make([]expr.Node, len(tt.cands))
			for i, c := range tt.cands {
				key := fmt.Sprintf(":c%d", i)
				vals[key] = c
				candNodes[i] = &expr.ValuePlaceholder{Name: key}
			}
			ev := &expr.Evaluator{AttrValues: vals}
			node := &expr.InExpr{
				Value:      &expr.ValuePlaceholder{Name: ":val"},
				Candidates: candNodes,
			}
			result, err := ev.Evaluate(node)
			require.NoError(t, err)
			assert.Equal(t, tt.expected, result)
		})
	}
}

func TestEvaluator_CompareValues(t *testing.T) {
	t.Parallel()

	ev := &expr.Evaluator{}

	tests := []struct {
		lhs      any
		rhs      any
		name     string
		op       expr.TokenType
		expected bool
	}{
		{
			name:     "equal strings",
			lhs:      map[string]any{"S": "a"},
			op:       expr.TokenEqual,
			rhs:      map[string]any{"S": "a"},
			expected: true,
		},
		{
			name:     "not equal strings",
			lhs:      map[string]any{"S": "a"},
			op:       expr.TokenNotEqual,
			rhs:      map[string]any{"S": "b"},
			expected: true,
		},
		{
			name:     "less num",
			lhs:      map[string]any{"N": "1"},
			op:       expr.TokenLess,
			rhs:      map[string]any{"N": "2"},
			expected: true,
		},
		{
			name:     "greater num",
			lhs:      map[string]any{"N": "3"},
			op:       expr.TokenGreater,
			rhs:      map[string]any{"N": "2"},
			expected: true,
		},
		{
			name:     "less equal num",
			lhs:      map[string]any{"N": "2"},
			op:       expr.TokenLessEqual,
			rhs:      map[string]any{"N": "2"},
			expected: true,
		},
		{
			name:     "greater equal num",
			lhs:      map[string]any{"N": "3"},
			op:       expr.TokenGreaterEqual,
			rhs:      map[string]any{"N": "2"},
			expected: true,
		},
		{
			name:     "less strings",
			lhs:      map[string]any{"S": "a"},
			op:       expr.TokenLess,
			rhs:      map[string]any{"S": "b"},
			expected: true,
		},
		{
			name:     "greater strings",
			lhs:      map[string]any{"S": "b"},
			op:       expr.TokenGreater,
			rhs:      map[string]any{"S": "a"},
			expected: true,
		},
		{
			name:     "unknown op",
			lhs:      map[string]any{"S": "a"},
			op:       expr.TokenType(999),
			rhs:      map[string]any{"S": "a"},
			expected: false,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			assert.Equal(t, tt.expected, ev.CompareValues(tt.lhs, tt.op, tt.rhs))
		})
	}
}

func TestEvaluator_ToString(t *testing.T) {
	t.Parallel()

	ev := &expr.Evaluator{}

	tests := []struct {
		input    any
		name     string
		expected string
	}{
		{name: "string", input: "hello", expected: "hello"},
		{name: "bool true", input: true, expected: "true"},
		{name: "bool false", input: false, expected: "false"},
		{name: "float64", input: float64(3.14), expected: "3.14"},
		{name: "int", input: int(42), expected: "42"},
		{name: "int64", input: int64(99), expected: "99"},
		{name: "int32", input: int32(7), expected: "7"},
		{name: "nil", input: nil, expected: ""},
		{name: "json fallback", input: []string{"a", "b"}, expected: `["a","b"]`},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			assert.Equal(t, tt.expected, ev.ToString(tt.input))
		})
	}
}

func TestEvaluator_NavigateList(t *testing.T) {
	t.Parallel()

	ev := &expr.Evaluator{
		Item: map[string]any{
			"items": map[string]any{"L": []any{
				map[string]any{"S": "first"},
				map[string]any{"S": "second"},
			}},
		},
	}

	tests := []struct {
		expected any
		name     string
		path     []expr.PathElement
		exists   bool
	}{
		{
			name: "index 0",
			path: []expr.PathElement{
				{Name: "items", Type: expr.ElementKey},
				{Type: expr.ElementIndex, Index: 0},
			},
			expected: map[string]any{"S": "first"},
			exists:   true,
		},
		{
			name: "index 1",
			path: []expr.PathElement{
				{Name: "items", Type: expr.ElementKey},
				{Type: expr.ElementIndex, Index: 1},
			},
			expected: map[string]any{"S": "second"},
			exists:   true,
		},
		{
			name: "out of bounds",
			path: []expr.PathElement{
				{Name: "items", Type: expr.ElementKey},
				{Type: expr.ElementIndex, Index: 5},
			},
			exists: false,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			val, ok := ev.GetValueAtPath(ev.Item, tt.path)
			assert.Equal(t, tt.exists, ok)
			if tt.exists {
				assert.Equal(t, tt.expected, val)
			}
		})
	}
}

func TestEvaluator_ApplyProjection(t *testing.T) {
	t.Parallel()

	item := map[string]any{
		"a": map[string]any{"S": "val_a"},
		"b": map[string]any{"N": "42"},
		"c": map[string]any{"S": "val_c"},
	}

	tests := []struct {
		name     string
		paths    []expr.Node
		wantKeys []string
	}{
		{
			name: "project two fields",
			paths: []expr.Node{
				&expr.PathExpr{Elements: []expr.PathElement{{Name: "a", Type: expr.ElementKey}}},
				&expr.PathExpr{Elements: []expr.PathElement{{Name: "b", Type: expr.ElementKey}}},
			},
			wantKeys: []string{"a", "b"},
		},
		{
			name: "project non-existent field",
			paths: []expr.Node{
				&expr.PathExpr{Elements: []expr.PathElement{{Name: "a", Type: expr.ElementKey}}},
				&expr.PathExpr{
					Elements: []expr.PathElement{{Name: "missing", Type: expr.ElementKey}},
				},
			},
			wantKeys: []string{"a"},
		},
		{
			name:     "non-path node skipped",
			paths:    []expr.Node{&expr.ValuePlaceholder{Name: ":v"}},
			wantKeys: []string{},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			ev := &expr.Evaluator{Item: item}
			result := ev.ApplyProjection(&expr.ProjectionExpr{Paths: tt.paths})
			assert.Len(t, result, len(tt.wantKeys))
			for _, k := range tt.wantKeys {
				assert.Contains(t, result, k)
			}
		})
	}
}

func TestEvaluator_ApplyUpdate_AddAction(t *testing.T) {
	t.Parallel()

	item := map[string]any{
		"count": map[string]any{"N": "5"},
	}

	ev := &expr.Evaluator{
		Item:       item,
		AttrValues: map[string]any{":inc": map[string]any{"N": "3"}},
	}

	update := &expr.UpdateExpr{
		Actions: []expr.UpdateAction{
			{
				Type: expr.TokenADD,
				Items: []expr.UpdateItem{
					{
						Path: &expr.PathExpr{
							Elements: []expr.PathElement{{Name: "count", Type: expr.ElementKey}},
						},
						Value: &expr.ValuePlaceholder{Name: ":inc"},
					},
				},
			},
		},
	}

	err := ev.ApplyUpdate(update)
	require.NoError(t, err)
	assert.Equal(t, "8", ev.UnwrapAttributeValue(ev.Item["count"]))
}

func TestEvaluator_MutateList(t *testing.T) {
	t.Parallel()

	listPath := []expr.PathElement{
		{Name: "vals", Type: expr.ElementKey},
		{Type: expr.ElementIndex, Index: 0},
	}

	t.Run("set list element", func(t *testing.T) {
		t.Parallel()
		ev := &expr.Evaluator{
			Item: map[string]any{
				"vals": map[string]any{"L": []any{
					map[string]any{"S": "old"},
					map[string]any{"S": "keep"},
				}},
			},
			AttrValues: map[string]any{":new": map[string]any{"S": "new"}},
		}
		update := &expr.UpdateExpr{
			Actions: []expr.UpdateAction{
				{
					Type: expr.TokenSET,
					Items: []expr.UpdateItem{
						{
							Path:  &expr.PathExpr{Elements: listPath},
							Value: &expr.ValuePlaceholder{Name: ":new"},
						},
					},
				},
			},
		}
		require.NoError(t, ev.ApplyUpdate(update))
	})

	t.Run("remove list element", func(t *testing.T) {
		t.Parallel()
		ev := &expr.Evaluator{
			Item: map[string]any{
				"vals": map[string]any{"L": []any{
					map[string]any{"S": "a"},
					map[string]any{"S": "b"},
				}},
			},
		}
		remove := &expr.UpdateExpr{
			Actions: []expr.UpdateAction{
				{
					Type:  expr.TokenREMOVE,
					Items: []expr.UpdateItem{{Path: &expr.PathExpr{Elements: listPath}}},
				},
			},
		}
		require.NoError(t, ev.ApplyUpdate(remove))
	})
}

func TestEvaluator_ApplyUpdate_Nested(t *testing.T) {
	t.Parallel()

	tests := []struct {
		item       map[string]any
		attrValues map[string]any
		expected   map[string]any
		update     *expr.UpdateExpr
		name       string
	}{
		{
			// AWS: "You cannot update nested map attributes if the parent map
			// does not exist" -- SET only succeeds here because "parent"
			// already exists as an (empty) map on the item.
			// https://docs.aws.amazon.com/amazondynamodb/latest/developerguide/Expressions.UpdateExpressions.html
			name: "SET nested path when parent map already exists",
			item: map[string]any{
				"parent": map[string]any{"M": map[string]any{}},
			},
			attrValues: map[string]any{
				":v": map[string]any{"S": "leaf"},
			},
			update: &expr.UpdateExpr{
				Actions: []expr.UpdateAction{
					{
						Type: expr.TokenSET,
						Items: []expr.UpdateItem{
							{
								Path: &expr.PathExpr{Elements: []expr.PathElement{
									{Name: "parent", Type: expr.ElementKey},
									{Name: "child", Type: expr.ElementKey},
								}},
								Value: &expr.ValuePlaceholder{Name: ":v"},
							},
						},
					},
				},
			},
			expected: map[string]any{
				"parent": map[string]any{
					"M": map[string]any{
						"child": map[string]any{"S": "leaf"},
					},
				},
			},
		},
		{
			name: "REMOVE non-existent nested path",
			item: map[string]any{},
			update: &expr.UpdateExpr{
				Actions: []expr.UpdateAction{
					{
						Type: expr.TokenREMOVE,
						Items: []expr.UpdateItem{
							{
								Path: &expr.PathExpr{Elements: []expr.PathElement{
									{Name: "missing", Type: expr.ElementKey},
									{Name: "child", Type: expr.ElementKey},
								}},
							},
						},
					},
				},
			},
			expected: map[string]any{},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			eval := &expr.Evaluator{
				Item:       tt.item,
				AttrValues: tt.attrValues,
			}
			err := eval.ApplyUpdate(tt.update)
			require.NoError(t, err)

			assert.Empty(t, cmp.Diff(tt.expected, eval.Item), "ApplyUpdate() mismatch")
		})
	}
}

// TestEvaluator_ApplyUpdate_PreUpdateSnapshot verifies AWS's documented
// semantics: every action's operands resolve against the item as it was
// BEFORE the update, not against results of earlier actions in the same
// expression.
// https://docs.aws.amazon.com/amazondynamodb/latest/developerguide/Expressions.UpdateExpressions.html
// ("REMOVE a SET b = a, c = b" on {a:1,b:2,c:3} yields {b:1,c:2}, not {b:1,c:1}.)
func TestEvaluator_ApplyUpdate_PreUpdateSnapshot(t *testing.T) {
	t.Parallel()

	ev := &expr.Evaluator{
		Item: map[string]any{
			"id": map[string]any{"S": "1"},
			"a":  map[string]any{"N": "1"},
			"b":  map[string]any{"N": "2"},
			"c":  map[string]any{"N": "3"},
		},
	}

	pathA := &expr.PathExpr{Elements: []expr.PathElement{{Name: "a", Type: expr.ElementKey}}}
	pathB := &expr.PathExpr{Elements: []expr.PathElement{{Name: "b", Type: expr.ElementKey}}}
	pathC := &expr.PathExpr{Elements: []expr.PathElement{{Name: "c", Type: expr.ElementKey}}}

	update := &expr.UpdateExpr{
		Actions: []expr.UpdateAction{
			{Type: expr.TokenREMOVE, Items: []expr.UpdateItem{{Path: pathA}}},
			{
				Type: expr.TokenSET,
				Items: []expr.UpdateItem{
					{Path: pathB, Value: pathA},
					{Path: pathC, Value: pathB},
				},
			},
		},
	}

	require.NoError(t, ev.ApplyUpdate(update))
	assert.Equal(t, "1", ev.Item["b"].(map[string]any)["N"], "b should see a's pre-update value")
	assert.Equal(t, "2", ev.Item["c"].(map[string]any)["N"], "c should see b's pre-update value")
	assert.NotContains(t, ev.Item, "a")
}

func TestEvaluator_ApplyUpdate_DeleteAction(t *testing.T) {
	t.Parallel()

	// DELETE only supports Set data types; remove one element from a String Set.
	ev := &expr.Evaluator{
		Item:       map[string]any{"a": map[string]any{"SS": []string{"v", "w"}}},
		AttrValues: map[string]any{":v": map[string]any{"SS": []string{"v"}}},
	}

	update := &expr.UpdateExpr{
		Actions: []expr.UpdateAction{
			{
				Type: expr.TokenDELETE,
				Items: []expr.UpdateItem{
					{
						Path: &expr.PathExpr{
							Elements: []expr.PathElement{{Name: "a", Type: expr.ElementKey}},
						},
						Value: &expr.ValuePlaceholder{Name: ":v"},
					},
				},
			},
		},
	}
	require.NoError(t, ev.ApplyUpdate(update))
	assert.Equal(t, []string{"w"}, ev.Item["a"].(map[string]any)["SS"])
}

func TestEvaluator_ApplyUpdate_Errors(t *testing.T) {
	t.Parallel()

	tests := []struct {
		item       map[string]any
		attrValues map[string]any
		update     *expr.UpdateExpr
		wantErr    error
		name       string
	}{
		{
			name: "NonPathError",
			item: map[string]any{},
			update: &expr.UpdateExpr{
				Actions: []expr.UpdateAction{
					{
						Type: expr.TokenSET,
						Items: []expr.UpdateItem{
							{
								Path:  &expr.ValuePlaceholder{Name: ":v"},
								Value: &expr.ValuePlaceholder{Name: ":v"},
							},
						},
					},
				},
			},
			wantErr: expr.ErrUpdatePathMustBePathExpr,
		},
		{
			name: "SET nested path errors when parent map missing",
			item: map[string]any{},
			update: &expr.UpdateExpr{
				Actions: []expr.UpdateAction{
					{
						Type: expr.TokenSET,
						Items: []expr.UpdateItem{
							{
								Path: &expr.PathExpr{Elements: []expr.PathElement{
									{Name: "parent", Type: expr.ElementKey},
									{Name: "child", Type: expr.ElementKey},
								}},
								Value: &expr.ValuePlaceholder{Name: ":v"},
							},
						},
					},
				},
			},
			wantErr: expr.ErrDocumentPathInvalidForUpdate,
		},
		{
			name: "ADD nested path errors when parent map missing",
			item: map[string]any{},
			update: &expr.UpdateExpr{
				Actions: []expr.UpdateAction{
					{
						Type: expr.TokenADD,
						Items: []expr.UpdateItem{
							{
								Path: &expr.PathExpr{Elements: []expr.PathElement{
									{Name: "parent", Type: expr.ElementKey},
									{Name: "child", Type: expr.ElementKey},
								}},
								Value: &expr.ValuePlaceholder{Name: ":v"},
							},
						},
					},
				},
			},
			wantErr: expr.ErrDocumentPathInvalidForUpdate,
		},
		{
			name: "overlapping SET paths error",
			item: map[string]any{
				"a": map[string]any{"M": map[string]any{}},
			},
			update: &expr.UpdateExpr{
				Actions: []expr.UpdateAction{
					{
						Type: expr.TokenSET,
						Items: []expr.UpdateItem{
							{
								Path:  &expr.PathExpr{Elements: []expr.PathElement{{Name: "a", Type: expr.ElementKey}}},
								Value: &expr.ValuePlaceholder{Name: ":v"},
							},
							{
								Path: &expr.PathExpr{Elements: []expr.PathElement{
									{Name: "a", Type: expr.ElementKey},
									{Name: "b", Type: expr.ElementKey},
								}},
								Value: &expr.ValuePlaceholder{Name: ":v"},
							},
						},
					},
				},
			},
			wantErr: expr.ErrOverlappingDocumentPaths,
		},
		{
			name: "SET arithmetic on non-number operand errors",
			item: map[string]any{
				"a": map[string]any{"S": "not-a-number"},
			},
			update: &expr.UpdateExpr{
				Actions: []expr.UpdateAction{
					{
						Type: expr.TokenSET,
						Items: []expr.UpdateItem{
							{
								Path: &expr.PathExpr{Elements: []expr.PathElement{
									{Name: "a", Type: expr.ElementKey},
								}},
								Value: &expr.ComparisonExpr{
									Left: &expr.PathExpr{Elements: []expr.PathElement{
										{Name: "a", Type: expr.ElementKey},
									}},
									Operator: expr.TokenPlus,
									Right:    &expr.ValuePlaceholder{Name: ":v"},
								},
							},
						},
					},
				},
			},
			wantErr: expr.ErrOperandIncorrectType,
		},
		{
			name: "ADD with non-number non-set value errors",
			item: map[string]any{},
			update: &expr.UpdateExpr{
				Actions: []expr.UpdateAction{
					{
						Type: expr.TokenADD,
						Items: []expr.UpdateItem{
							{
								Path:  &expr.PathExpr{Elements: []expr.PathElement{{Name: "a", Type: expr.ElementKey}}},
								Value: &expr.ValuePlaceholder{Name: ":v"},
							},
						},
					},
				},
			},
			attrValues: map[string]any{":v": map[string]any{"S": "not-number-or-set"}},
			wantErr:    expr.ErrUnsupportedAddType,
		},
		{
			name: "ADD number to existing String attribute errors",
			item: map[string]any{
				"a": map[string]any{"S": "x"},
			},
			update: &expr.UpdateExpr{
				Actions: []expr.UpdateAction{
					{
						Type: expr.TokenADD,
						Items: []expr.UpdateItem{
							{
								Path:  &expr.PathExpr{Elements: []expr.PathElement{{Name: "a", Type: expr.ElementKey}}},
								Value: &expr.ValuePlaceholder{Name: ":v"},
							},
						},
					},
				},
			},
			attrValues: map[string]any{":v": map[string]any{"N": "1"}},
			wantErr:    expr.ErrOperandIncorrectType,
		},
		{
			name: "DELETE with non-set value errors",
			item: map[string]any{
				"a": map[string]any{"SS": []string{"x"}},
			},
			update: &expr.UpdateExpr{
				Actions: []expr.UpdateAction{
					{
						Type: expr.TokenDELETE,
						Items: []expr.UpdateItem{
							{
								Path:  &expr.PathExpr{Elements: []expr.PathElement{{Name: "a", Type: expr.ElementKey}}},
								Value: &expr.ValuePlaceholder{Name: ":v"},
							},
						},
					},
				},
			},
			attrValues: map[string]any{":v": map[string]any{"S": "not-a-set"}},
			wantErr:    expr.ErrDeleteValueMustBeSet,
		},
		{
			name: "DELETE against non-set existing attribute errors",
			item: map[string]any{
				"a": map[string]any{"S": "x"},
			},
			update: &expr.UpdateExpr{
				Actions: []expr.UpdateAction{
					{
						Type: expr.TokenDELETE,
						Items: []expr.UpdateItem{
							{
								Path:  &expr.PathExpr{Elements: []expr.PathElement{{Name: "a", Type: expr.ElementKey}}},
								Value: &expr.ValuePlaceholder{Name: ":v"},
							},
						},
					},
				},
			},
			attrValues: map[string]any{":v": map[string]any{"SS": []string{"x"}}},
			wantErr:    expr.ErrOperandIncorrectType,
		},
		{
			name: "DELETE set type mismatch errors",
			item: map[string]any{
				"a": map[string]any{"NS": []string{"1"}},
			},
			update: &expr.UpdateExpr{
				Actions: []expr.UpdateAction{
					{
						Type: expr.TokenDELETE,
						Items: []expr.UpdateItem{
							{
								Path:  &expr.PathExpr{Elements: []expr.PathElement{{Name: "a", Type: expr.ElementKey}}},
								Value: &expr.ValuePlaceholder{Name: ":v"},
							},
						},
					},
				},
			},
			attrValues: map[string]any{":v": map[string]any{"SS": []string{"x"}}},
			wantErr:    expr.ErrSetTypeMismatch,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			attrValues := tt.attrValues
			if attrValues == nil {
				attrValues = map[string]any{":v": map[string]any{"N": "1"}}
			}
			ev := &expr.Evaluator{Item: tt.item, AttrValues: attrValues}
			assert.ErrorIs(t, ev.ApplyUpdate(tt.update), tt.wantErr)
		})
	}
}

func TestEvaluator_LogicalShortCircuit(t *testing.T) {
	t.Parallel()

	item := map[string]any{"a": map[string]any{"S": "x"}}
	vals := map[string]any{
		":x": map[string]any{"S": "x"},
		":y": map[string]any{"S": "y"},
	}
	pathA := []expr.PathElement{{Name: "a", Type: expr.ElementKey}}

	tests := []struct {
		node     *expr.LogicalExpr
		name     string
		expected bool
	}{
		{
			name: "AND short-circuits on false left",
			node: &expr.LogicalExpr{
				Operator: expr.TokenAND,
				Left: &expr.ComparisonExpr{
					Left:     &expr.PathExpr{Elements: pathA},
					Operator: expr.TokenEqual,
					Right:    &expr.ValuePlaceholder{Name: ":y"},
				},
				Right: &expr.ComparisonExpr{
					Left:     &expr.PathExpr{Elements: pathA},
					Operator: expr.TokenEqual,
					Right:    &expr.ValuePlaceholder{Name: ":x"},
				},
			},
			expected: false,
		},
		{
			name: "OR short-circuits on true left",
			node: &expr.LogicalExpr{
				Operator: expr.TokenOR,
				Left: &expr.ComparisonExpr{
					Left:     &expr.PathExpr{Elements: pathA},
					Operator: expr.TokenEqual,
					Right:    &expr.ValuePlaceholder{Name: ":x"},
				},
				Right: &expr.ComparisonExpr{
					Left:     &expr.PathExpr{Elements: pathA},
					Operator: expr.TokenEqual,
					Right:    &expr.ValuePlaceholder{Name: ":y"},
				},
			},
			expected: true,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			ev := &expr.Evaluator{Item: item, AttrValues: vals}
			result, err := ev.Evaluate(tt.node)
			require.NoError(t, err)
			assert.Equal(t, tt.expected, result)
		})
	}
}

func TestEvaluator_AttrNameResolution(t *testing.T) {
	t.Parallel()

	ev := &expr.Evaluator{
		Item:      map[string]any{"myKey": map[string]any{"S": "found"}},
		AttrNames: map[string]string{"#k": "myKey"},
		AttrValues: map[string]any{
			":v": map[string]any{"S": "found"},
		},
	}

	node := &expr.ComparisonExpr{
		Left:     &expr.PathExpr{Elements: []expr.PathElement{{Name: "#k", Type: expr.ElementKey}}},
		Operator: expr.TokenEqual,
		Right:    &expr.ValuePlaceholder{Name: ":v"},
	}

	result, err := ev.Evaluate(node)
	require.NoError(t, err)
	assert.Equal(t, true, result)
}

func TestEvaluator_ApplyAdd_SetUnion(t *testing.T) {
	t.Parallel()

	tests := []struct {
		item     map[string]any
		val      any
		expected map[string]any
		name     string
		path     []expr.PathElement
	}{
		{
			name: "SS union adds new elements",
			item: map[string]any{"tags": map[string]any{"SS": []string{"a", "b"}}},
			path: []expr.PathElement{{Name: "tags", Type: expr.ElementKey}},
			val:  map[string]any{"SS": []string{"b", "c"}},
			expected: map[string]any{
				"tags": map[string]any{"SS": []string{"a", "b", "c"}},
			},
		},
		{
			name: "NS union adds new numbers",
			item: map[string]any{"nums": map[string]any{"NS": []string{"1", "2"}}},
			path: []expr.PathElement{{Name: "nums", Type: expr.ElementKey}},
			val:  map[string]any{"NS": []string{"2", "3"}},
			expected: map[string]any{
				"nums": map[string]any{"NS": []string{"1", "2", "3"}},
			},
		},
		{
			name: "BS union adds new bytes",
			item: map[string]any{"bins": map[string]any{"BS": [][]byte{[]byte("x")}}},
			path: []expr.PathElement{{Name: "bins", Type: expr.ElementKey}},
			val:  map[string]any{"BS": [][]byte{[]byte("x"), []byte("y")}},
			expected: map[string]any{
				"bins": map[string]any{"BS": [][]byte{[]byte("x"), []byte("y")}},
			},
		},
		{
			name: "SS add to missing attribute initialises set",
			item: map[string]any{},
			path: []expr.PathElement{{Name: "tags", Type: expr.ElementKey}},
			val:  map[string]any{"SS": []string{"a"}},
			expected: map[string]any{
				"tags": map[string]any{"SS": []string{"a"}},
			},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			eval := &expr.Evaluator{Item: tt.item}
			err := eval.ExportedApplyAdd(tt.path, tt.val)
			require.NoError(t, err)
			assert.Empty(t, cmp.Diff(tt.expected, eval.Item), "ApplyAdd set union mismatch")
		})
	}
}

func TestEvaluator_ApplyDelete_BS(t *testing.T) {
	t.Parallel()

	path := []expr.PathElement{{Name: "bins", Type: expr.ElementKey}}
	update := &expr.UpdateExpr{
		Actions: []expr.UpdateAction{
			{
				Type: expr.TokenDELETE,
				Items: []expr.UpdateItem{
					{
						Path:  &expr.PathExpr{Elements: path},
						Value: &expr.ValuePlaceholder{Name: ":toRemove"},
					},
				},
			},
		},
	}

	ev := &expr.Evaluator{
		Item: map[string]any{
			"bins": map[string]any{"BS": [][]byte{[]byte("a"), []byte("b"), []byte("c")}},
		},
		AttrValues: map[string]any{
			":toRemove": map[string]any{"BS": [][]byte{[]byte("b")}},
		},
	}
	require.NoError(t, ev.ApplyUpdate(update))

	got := ev.Item["bins"].(map[string]any)["BS"].([][]byte)
	assert.Equal(t, [][]byte{[]byte("a"), []byte("c")}, got)
}

func TestEvaluator_ApplyDelete_SS_NS(t *testing.T) {
	t.Parallel()

	tests := []struct {
		item     map[string]any
		remove   map[string]any
		expected map[string]any
		name     string
	}{
		{
			name:     "SS removes element",
			item:     map[string]any{"s": map[string]any{"SS": []string{"a", "b", "c"}}},
			remove:   map[string]any{"SS": []string{"b"}},
			expected: map[string]any{"s": map[string]any{"SS": []string{"a", "c"}}},
		},
		{
			name:     "NS removes element",
			item:     map[string]any{"n": map[string]any{"NS": []string{"1", "2", "3"}}},
			remove:   map[string]any{"NS": []string{"2"}},
			expected: map[string]any{"n": map[string]any{"NS": []string{"1", "3"}}},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			update := &expr.UpdateExpr{
				Actions: []expr.UpdateAction{{
					Type: expr.TokenDELETE,
					Items: []expr.UpdateItem{{
						Path: &expr.PathExpr{
							Elements: []expr.PathElement{{Name: "s", Type: expr.ElementKey}},
						},
						Value: &expr.ValuePlaceholder{Name: ":v"},
					}},
				}},
			}
			// Fix the path for NS test
			if tt.name == "NS removes element" {
				update.Actions[0].Items[0].Path = &expr.PathExpr{
					Elements: []expr.PathElement{{Name: "n", Type: expr.ElementKey}},
				}
			}
			ev := &expr.Evaluator{Item: tt.item, AttrValues: map[string]any{":v": tt.remove}}
			require.NoError(t, ev.ApplyUpdate(update))
			assert.Empty(t, cmp.Diff(tt.expected, ev.Item))
		})
	}
}

func TestEvaluator_ApplyUpdate_AddTypeMismatch(t *testing.T) {
	t.Parallel()

	num := map[string]any{"N": "1"}
	tests := []struct {
		cur  any
		val  any
		name string
	}{
		{name: "number on string", cur: map[string]any{"S": "abc"}, val: num},
		{name: "number on numeric string", cur: map[string]any{"S": "5"}, val: num},
		{name: "number on bool", cur: map[string]any{"BOOL": true}, val: num},
		{name: "number on null", cur: map[string]any{"NULL": true}, val: num},
		{name: "number on binary", cur: map[string]any{"B": []byte("x")}, val: num},
		{name: "number on list", cur: map[string]any{"L": []any{}}, val: num},
		{name: "number on map", cur: map[string]any{"M": map[string]any{}}, val: num},
		{name: "number on string set", cur: map[string]any{"SS": []string{"a"}}, val: num},
		{name: "string set on string", cur: map[string]any{"S": "a"}, val: map[string]any{"SS": []string{"a"}}},
		{name: "string set on number", cur: map[string]any{"N": "1"}, val: map[string]any{"SS": []string{"a"}}},
		{name: "number set on number", cur: map[string]any{"N": "1"}, val: map[string]any{"NS": []string{"1"}}},
		{name: "string operand", cur: map[string]any{"N": "1"}, val: map[string]any{"S": "a"}},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			ev := &expr.Evaluator{Item: map[string]any{"v": tt.cur}}
			err := ev.ExportedApplyAdd([]expr.PathElement{{Name: "v", Type: expr.ElementKey}}, tt.val)
			require.Error(t, err)
			assert.Equal(t, map[string]any{"v": tt.cur}, ev.Item)
		})
	}
}

func TestEvaluator_ApplyUpdate_DeleteEmptiesSet(t *testing.T) {
	t.Parallel()

	tests := []struct {
		cur  map[string]any
		val  map[string]any
		name string
	}{
		{name: "ss", cur: map[string]any{"SS": []string{"a", "b"}}, val: map[string]any{"SS": []string{"b", "a"}}},
		{name: "ns", cur: map[string]any{"NS": []string{"1", "2"}}, val: map[string]any{"NS": []string{"2", "1"}}},
		{
			name: "bs",
			cur:  map[string]any{"BS": [][]byte{[]byte("a")}},
			val:  map[string]any{"BS": [][]byte{[]byte("a")}},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			ev := &expr.Evaluator{
				Item:       map[string]any{"id": map[string]any{"S": "k"}, "v": tt.cur},
				AttrValues: map[string]any{":v": tt.val},
			}
			update := &expr.UpdateExpr{Actions: []expr.UpdateAction{{
				Type: expr.TokenDELETE,
				Items: []expr.UpdateItem{{
					Path:  &expr.PathExpr{Elements: []expr.PathElement{{Name: "v", Type: expr.ElementKey}}},
					Value: &expr.ValuePlaceholder{Name: ":v"},
				}},
			}}}
			require.NoError(t, ev.ApplyUpdate(update))
			assert.Equal(t, map[string]any{"id": map[string]any{"S": "k"}}, ev.Item)
		})
	}
}
