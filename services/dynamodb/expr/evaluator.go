package expr

import (
	"bytes"
	"encoding/json/v2"
	"errors"
	"fmt"
	"math"
	"slices"
	"strconv"
	"strings"

	"github.com/blackbirdworks/gopherstack/pkgs/dynamonum"
	"github.com/blackbirdworks/gopherstack/pkgs/jsonx"
)

// Sentinel errors for evaluator.
var (
	ErrValuePlaceholderNotFound    = errors.New("value placeholder not found")
	ErrUnsupportedNodeType         = errors.New("unsupported node type")
	ErrSizeExpectsOneArg           = errors.New("size() expects 1 argument")
	ErrAttributeExistsExpectsPath  = errors.New("attribute_exists() expects a path")
	ErrAttributeExistsExpectsOne   = errors.New("attribute_exists() expects 1 argument")
	ErrAttributeNExistsExpectsPath = errors.New("attribute_not_exists() expects a path")
	ErrAttributeNExistsExpectsOne  = errors.New("attribute_not_exists() expects 1 argument")
	ErrBeginsWithExpectsTwo        = errors.New("begins_with() expects 2 arguments")
	ErrContainsExpectsTwo          = errors.New("contains() expects 2 arguments")
	ErrAttributeTypeExpectsTwo     = errors.New("attribute_type() expects 2 arguments")
	ErrListAppendExpectsTwo        = errors.New("list_append() expects 2 arguments")
	ErrUnknownFunction             = errors.New("unknown function")
	ErrUpdatePathMustBePathExpr    = errors.New("update item path must be a PathExpr")
	ErrExpectedMapForKey           = errors.New("expected map for key")
	ErrExpectedListAtIndex         = errors.New("expected list at index")
	ErrExpectedListForIndex        = errors.New("expected list for index")
	ErrIndexOutOfRange             = errors.New("index out of range")
	ErrExpectedMapForM             = errors.New("expected map for M")
	ErrExpectedListForL            = errors.New("expected list for L")
	ErrUnsupportedArithmeticOp     = errors.New("unsupported arithmetic operator")
	ErrIfNotExistsExpectsTwo       = errors.New("if_not_exists() expects 2 arguments")
	ErrDeleteValueMustBeSet        = errors.New("DELETE value must be a set")
	ErrSSValueMustBeSlice          = errors.New("SS value must be []string")
	ErrCurrentValueMustBeMap       = errors.New("current value must be a map")
	ErrCurrentSSValueMustBeSlice   = errors.New("current SS value must be []string")
	ErrNSValueMustBeSlice          = errors.New("NS value must be []string")
	ErrCurrentNSValueMustBeSlice   = errors.New("current NS value must be []string")
	ErrBSValueMustBeSlice          = errors.New("BS value must be [][]byte")
	ErrCurrentBSValueMustBeSlice   = errors.New("current BS value must be [][]byte")
	ErrSetTypeMismatch             = errors.New(
		"ADD: existing set type does not match the type being added",
	)
	ErrSetSizeOverflow = errors.New("set size overflow")
	ErrInvalidSizeArg  = errors.New(
		"size() only supports String, Binary, Map, List, and Set types",
	)
	ErrUnsupportedAddType = errors.New(
		"ADD action is only supported for Number and Set types",
	)
	// ErrDocumentPathInvalidForUpdate matches the real AWS ValidationException
	// message: SET cannot create a nested attribute under a parent map that
	// does not already exist on the item.
	// https://docs.aws.amazon.com/amazondynamodb/latest/developerguide/Expressions.UpdateExpressions.html
	ErrDocumentPathInvalidForUpdate = errors.New(
		"the document path provided in the update expression is invalid for update",
	)
	// ErrOperandIncorrectType is returned when an update expression operand's
	// runtime type does not match what the operation requires (e.g. ADD/DELETE
	// against an existing attribute that is not a Number/Set, or +/- against a
	// non-Number operand).
	ErrOperandIncorrectType = errors.New(
		"an operand in the update expression has an incorrect data type",
	)
	// ErrRequestOperandType marks an ErrOperandIncorrectType that the request
	// alone determines (a non-Number ExpressionAttributeValue used with +/-).
	ErrRequestOperandType = fmt.Errorf("%w (determined by the request)", ErrOperandIncorrectType)
	// ErrOverlappingDocumentPaths is returned when two actions in the same
	// UpdateExpression reference the same or overlapping document paths.
	ErrOverlappingDocumentPaths = errors.New(
		"two document paths overlap with each other; must remove or rewrite one of these paths",
	)
	// ErrContainsOperandsNotDistinct matches the documented contains() restriction:
	// "The path and the operand must be distinct. That is, contains (a, a) returns an error."
	// https://docs.aws.amazon.com/amazondynamodb/latest/developerguide/Expressions.OperatorsAndFunctions.html
	ErrContainsOperandsNotDistinct = errors.New(
		"contains() arguments must be distinct",
	)
)

// DynamoDB function names shared by the lexer, evaluator and compiler.
const (
	funcBeginsWith         = "begins_with"
	funcAttributeExists    = "attribute_exists"
	funcAttributeNotExists = "attribute_not_exists"
)

// twoArgs is the expected argument count for two-argument functions.
const twoArgs = 2

type Evaluator struct {
	Item       map[string]any
	AttrNames  map[string]string
	AttrValues map[string]any

	// UpdatedPaths tracks the top-level attribute names touched by ApplyUpdate.
	UpdatedPaths map[string]struct{}

	// original snapshots Item before ApplyUpdate mutates it. AWS evaluates every
	// action's right-hand side against the pre-update item, not against results
	// of earlier actions in the same expression, so SET/ADD/DELETE values are
	// resolved against this snapshot rather than the (possibly already-mutated) Item.
	// https://docs.aws.amazon.com/amazondynamodb/latest/developerguide/Expressions.UpdateExpressions.html
	original map[string]any

	// Snapshot, when set, is a read-only pre-update item used instead of copying Item.
	Snapshot map[string]any
}

// operand is an unwrapped value with its numeric parse.
type operand struct {
	unwrapped any
	num       dynamonum.Num
	isNum     bool
}

// resolveOperand evaluates n and returns its unwrapped value with numeric parse.
func (e *Evaluator) resolveOperand(n Node) (operand, error) {
	raw, err := e.Evaluate(n)
	if err != nil {
		return operand{}, err
	}

	op := operand{unwrapped: e.unwrapAttributeValue(raw)}
	op.num, op.isNum = e.parseUnwrappedNumeric(op.unwrapped)

	return op, nil
}

func (e *Evaluator) Evaluate(node Node) (any, error) {
	switch n := node.(type) {
	case *LogicalExpr:
		return e.evaluateLogical(n)
	case *NotExpr:
		return e.evaluateNot(n)
	case *ComparisonExpr:
		// Check if this is an arithmetic operation instead of a comparison
		if n.Operator == TokenPlus || n.Operator == TokenMinus {
			return e.evaluateArithmetic(n)
		}

		return e.evaluateComparison(n)

	case *BetweenExpr:
		return e.evaluateBetween(n)
	case *InExpr:
		return e.evaluateIn(n)
	case *FunctionExpr:
		return e.evaluateFunction(n)
	case *PathExpr:
		val, _ := e.getValueAtPath(e.Item, n.Elements)

		return val, nil
	case *ValuePlaceholder:
		if val, ok := e.AttrValues[n.Name]; ok {
			return val, nil
		}

		return nil, fmt.Errorf("%w: %s", ErrValuePlaceholderNotFound, n.Name)
	default:
		return nil, fmt.Errorf("%w: %T", ErrUnsupportedNodeType, node)
	}
}

func (e *Evaluator) evaluateLogical(n *LogicalExpr) (bool, error) {
	leftVal, err := e.Evaluate(n.Left)
	if err != nil {
		return false, err
	}
	left, _ := leftVal.(bool)

	if n.Operator == TokenAND && !left {
		return false, nil
	}
	if n.Operator == TokenOR && left {
		return true, nil
	}

	rightVal, err := e.Evaluate(n.Right)
	if err != nil {
		return false, err
	}
	right, _ := rightVal.(bool)

	return right, nil
}

func (e *Evaluator) evaluateNot(n *NotExpr) (bool, error) {
	val, err := e.Evaluate(n.Expression)
	if err != nil {
		return false, err
	}
	b, _ := val.(bool)

	return !b, nil
}

func (e *Evaluator) evaluateComparison(n *ComparisonExpr) (bool, error) {
	left, err := e.resolveOperand(n.Left)
	if err != nil {
		return false, err
	}
	right, err := e.resolveOperand(n.Right)
	if err != nil {
		return false, err
	}

	return e.compareResolved(left, n.Operator, right), nil
}

// evaluateArithmetic evaluates arithmetic operations (+ and -) for UPDATE expressions.
// Returns the result in DynamoDB attribute value format (e.g., map[string]any{"N": "5"}).
func (e *Evaluator) evaluateArithmetic(n *ComparisonExpr) (any, error) {
	left, err := e.Evaluate(n.Left)
	if err != nil {
		return nil, err
	}
	right, err := e.Evaluate(n.Right)
	if err != nil {
		return nil, err
	}

	// +/- require both operands to be Number; AWS rejects other types rather
	// than silently coercing them.
	leftNum, leftIsNum := e.parseArithmeticOperand(left)
	rightNum, rightIsNum := e.parseArithmeticOperand(right)
	if !leftIsNum || !rightIsNum {
		if e.isNonNumberPlaceholder(n.Left, leftIsNum) || e.isNonNumberPlaceholder(n.Right, rightIsNum) {
			return nil, ErrRequestOperandType
		}

		return nil, ErrOperandIncorrectType
	}

	var (
		result dynamonum.Num
		opErr  error
	)

	switch n.Operator {
	case TokenPlus:
		result, opErr = dynamonum.Add(leftNum, rightNum)
	case TokenMinus:
		result, opErr = dynamonum.Sub(leftNum, rightNum)
	default:
		return nil, fmt.Errorf("%w: %v", ErrUnsupportedArithmeticOp, n.Operator)
	}

	if opErr != nil {
		return nil, opErr
	}

	return map[string]any{"N": result.String()}, nil
}

// parseArithmeticOperand rejects typed non-Number values (e.g. {"S": "1"}) that
// parseNumeric would otherwise coerce from numeric-looking strings.
func (e *Evaluator) parseArithmeticOperand(v any) (dynamonum.Num, bool) {
	if m, ok := v.(map[string]any); ok {
		if _, isNum := m["N"]; !isNum {
			return dynamonum.Num{}, false
		}
	}

	return e.parseNumeric(v)
}

func (e *Evaluator) isNonNumberPlaceholder(node any, isNum bool) bool {
	_, ok := node.(*ValuePlaceholder)

	return ok && !isNum
}

func (e *Evaluator) evaluateBetween(n *BetweenExpr) (bool, error) {
	val, err := e.resolveOperand(n.Value)
	if err != nil {
		return false, err
	}
	lower, err := e.resolveOperand(n.Lower)
	if err != nil {
		return false, err
	}
	upper, err := e.resolveOperand(n.Upper)
	if err != nil {
		return false, err
	}

	return e.compareResolved(val, TokenGreaterEqual, lower) && e.compareResolved(val, TokenLessEqual, upper), nil
}

func (e *Evaluator) evaluateIn(n *InExpr) (bool, error) {
	val, err := e.Evaluate(n.Value)
	if err != nil {
		return false, err
	}

	for _, candNode := range n.Candidates {
		cand, candErr := e.Evaluate(candNode)
		if candErr != nil {
			return false, candErr
		}
		if e.compareValues(val, TokenEqual, cand) {
			return true, nil
		}
	}

	return false, nil
}

func (e *Evaluator) evaluateFunction(n *FunctionExpr) (any, error) {
	switch n.Name {
	case "size":
		return e.evalSizeFunc(n)
	case funcAttributeExists:
		return e.evalAttributeExistsFunc(n)
	case funcAttributeNotExists:
		return e.evalAttributeNotExistsFunc(n)
	case funcBeginsWith:
		return e.evalBeginsWithFunc(n)
	case "contains":
		return e.evalContainsFunc(n)
	case "attribute_type":
		return e.evalAttributeTypeFunc(n)
	case "if_not_exists":
		return e.evalIfNotExistsFunc(n)
	case "list_append":
		return e.evalListAppendFunc(n)
	default:
		return nil, fmt.Errorf("%w: %s", ErrUnknownFunction, n.Name)
	}
}

func (e *Evaluator) evalSizeFunc(n *FunctionExpr) (any, error) {
	if len(n.Args) != 1 {
		return nil, ErrSizeExpectsOneArg
	}
	val, err := e.Evaluate(n.Args[0])
	if err != nil {
		return nil, err
	}

	sz, err := e.calculateSize(val)
	if err != nil {
		return nil, err
	}

	return sz, nil
}

func (e *Evaluator) evalAttributeExistsFunc(n *FunctionExpr) (any, error) {
	if len(n.Args) != 1 {
		return nil, ErrAttributeExistsExpectsOne
	}
	path, ok := n.Args[0].(*PathExpr)
	if !ok {
		return nil, ErrAttributeExistsExpectsPath
	}
	_, exists := e.getValueAtPath(e.Item, path.Elements)

	return exists, nil
}

func (e *Evaluator) evalAttributeNotExistsFunc(n *FunctionExpr) (any, error) {
	if len(n.Args) != 1 {
		return nil, ErrAttributeNExistsExpectsOne
	}
	path, ok := n.Args[0].(*PathExpr)
	if !ok {
		return nil, ErrAttributeNExistsExpectsPath
	}
	_, exists := e.getValueAtPath(e.Item, path.Elements)

	return !exists, nil
}

func (e *Evaluator) evalBeginsWithFunc(n *FunctionExpr) (any, error) {
	if len(n.Args) != twoArgs {
		return nil, ErrBeginsWithExpectsTwo
	}
	pathVal, err := e.Evaluate(n.Args[0])
	if err != nil {
		return nil, err
	}
	prefixVal, err := e.Evaluate(n.Args[1])
	if err != nil {
		return nil, err
	}

	return strings.HasPrefix(e.toString(pathVal), e.toString(prefixVal)), nil
}

func (e *Evaluator) evalContainsFunc(n *FunctionExpr) (any, error) {
	if len(n.Args) != twoArgs {
		return nil, ErrContainsExpectsTwo
	}
	if samePathExpr(n.Args[0], n.Args[1]) {
		return nil, ErrContainsOperandsNotDistinct
	}
	pathVal, err := e.Evaluate(n.Args[0])
	if err != nil {
		return nil, err
	}
	targetVal, err := e.Evaluate(n.Args[1])
	if err != nil {
		return nil, err
	}

	// Dispatch on the DynamoDB type wrapper before unwrapping, so set/list types
	// are handled by membership semantics rather than substring matching.
	m, isMap := pathVal.(map[string]any)
	if !isMap {
		return strings.Contains(e.toString(pathVal), e.toString(targetVal)), nil
	}
	if result, handled := e.evalContainsSetOrList(m, targetVal); handled {
		return result, nil
	}

	return strings.Contains(e.toString(pathVal), e.toString(targetVal)), nil
}

// samePathExpr reports whether both nodes are PathExpr with identical
// elements, matching AWS's "contains (a, a) returns an error" restriction.
func samePathExpr(a, b Node) bool {
	pa, okA := a.(*PathExpr)
	pb, okB := b.(*PathExpr)
	if !okA || !okB || len(pa.Elements) != len(pb.Elements) {
		return false
	}
	for i := range pa.Elements {
		if pa.Elements[i] != pb.Elements[i] {
			return false
		}
	}

	return true
}

// evalContainsSetOrList handles contains() for SS, NS, BS, and L operands.
// Returns (result, true) when the type was handled, or (false, false) when the
// caller should fall back to substring matching.
func (e *Evaluator) evalContainsSetOrList(m map[string]any, targetVal any) (bool, bool) {
	if ss, hasSS := m["SS"]; hasSS {
		return containsStringSlice(ss, e.toString(targetVal)), true
	}
	if ns, hasNS := m["NS"]; hasNS {
		return containsStringSlice(ns, dynamonum.Canonical(e.toString(targetVal))), true
	}
	if bs, hasBS := m["BS"]; hasBS {
		return e.containsBinarySlice(bs, targetVal), true
	}
	if l, hasL := m["L"]; hasL {
		return containsList(l, targetVal), true
	}

	return false, false
}

// containsStringSlice checks whether target is an element of a SS or NS slice.
// Accepts both []string (typical after JSON unmarshal into a typed struct) and []any.
func containsStringSlice(slice any, target string) bool {
	switch ss := slice.(type) {
	case []string:
		return slices.Contains(ss, target)
	case []any:
		for _, v := range ss {
			if s, isStr := v.(string); isStr && s == target {
				return true
			}
		}
	}

	return false
}

// containsBinarySlice checks whether target is an element of a BS slice.
func (e *Evaluator) containsBinarySlice(slice, targetVal any) bool {
	targetUnwrapped := e.unwrapAttributeValue(targetVal)
	targetBytes, isByteSlice := targetUnwrapped.([]byte)
	if !isByteSlice {
		return false
	}
	bsList, isList := slice.([]any)
	if !isList {
		return false
	}
	for _, v := range bsList {
		if b, isByte := v.([]byte); isByte && bytes.Equal(b, targetBytes) {
			return true
		}
	}

	return false
}

// containsList checks whether targetVal is an element of a DynamoDB L (list) value.
// Comparison uses JSON-marshalled representation for structural equality.
func containsList(l, targetVal any) bool {
	items, isList := l.([]any)
	if !isList {
		return false
	}
	targetJSON, _ := json.Marshal(targetVal, jsonx.V1())
	for _, item := range items {
		itemJSON, _ := json.Marshal(item, jsonx.V1())
		if string(itemJSON) == string(targetJSON) {
			return true
		}
	}

	return false
}

// evalIfNotExistsFunc implements the if_not_exists() function for UPDATE expressions.
// if_not_exists(path, value) returns the value at path if it exists, otherwise returns value.
func (e *Evaluator) evalIfNotExistsFunc(n *FunctionExpr) (any, error) {
	if len(n.Args) != twoArgs {
		return nil, fmt.Errorf("%w: got %d", ErrIfNotExistsExpectsTwo, len(n.Args))
	}

	// Try to evaluate the path argument
	pathVal, err := e.Evaluate(n.Args[0])

	// If path doesn't exist or evaluation fails, return the default value
	if err != nil || pathVal == nil {
		return e.Evaluate(n.Args[1])
	}

	// Path exists, return its value
	return pathVal, nil
}

// evalAttributeTypeFunc implements the attribute_type() function.
// attribute_type(path, type) returns true if the attribute at path is of the specified type.
// Valid types: S, SS, N, NS, B, BS, BOOL, NULL, L, M.
func (e *Evaluator) evalAttributeTypeFunc(n *FunctionExpr) (any, error) {
	if len(n.Args) != twoArgs {
		return nil, ErrAttributeTypeExpectsTwo
	}

	pathVal, err := e.Evaluate(n.Args[0])
	if err != nil {
		return nil, err
	}
	if pathVal == nil {
		return false, nil
	}

	expectedType, err := e.Evaluate(n.Args[1])
	if err != nil {
		return nil, err
	}

	expectedTypeStr := e.toString(expectedType)

	// Get the DynamoDB type from the attribute value
	if attrMap, ok := pathVal.(map[string]any); ok {
		for attrType := range attrMap {
			return attrType == expectedTypeStr, nil
		}
	}

	return false, nil
}

// evalListAppendFunc implements the list_append() function for UPDATE expressions.
// list_append(list1, list2) appends list2 to list1 and returns the combined list.
func (e *Evaluator) evalListAppendFunc(n *FunctionExpr) (any, error) {
	if len(n.Args) != twoArgs {
		return nil, ErrListAppendExpectsTwo
	}

	list1Val, err := e.Evaluate(n.Args[0])
	if err != nil {
		return nil, err
	}

	list2Val, err := e.Evaluate(n.Args[1])
	if err != nil {
		return nil, err
	}

	// Extract the L (list) values from DynamoDB format
	var list1, list2 []any

	if list1Map, ok := list1Val.(map[string]any); ok {
		if l, ok2 := list1Map["L"].([]any); ok2 {
			list1 = l
		}
	}

	if list2Map, ok := list2Val.(map[string]any); ok {
		if l, ok2 := list2Map["L"].([]any); ok2 {
			list2 = l
		}
	}

	// Append and return in DynamoDB format
	list1 = append(list1, list2...)

	return map[string]any{"L": list1}, nil
}

func (e *Evaluator) calculateSize(v any) (float64, error) {
	unwrapped := e.unwrapAttributeValue(v)
	switch val := unwrapped.(type) {
	case string:
		return float64(len(val)), nil
	case []byte:
		return float64(len(val)), nil
	case []any:
		return float64(len(val)), nil
	case map[string]any:
		return float64(len(val)), nil
	case []string: // SS or NS
		return float64(len(val)), nil
	case [][]byte: // BS
		return float64(len(val)), nil
	}

	return 0, fmt.Errorf("%w: type not supported", ErrInvalidSizeArg)
}

// Reused utilities adapted for expr package.
// unwrapAttributeValue returns the internal value from a single-key wire-format map.
func (e *Evaluator) unwrapAttributeValue(v any) any {
	m, ok := v.(map[string]any)
	if !ok {
		return v
	}

	if val, exists := m["S"]; exists {
		return val
	}
	if val, exists := m["N"]; exists {
		return val
	}
	if val, exists := m["B"]; exists {
		return val
	}
	if val, exists := m["BOOL"]; exists {
		return val
	}
	if _, exists := m["NULL"]; exists {
		return nil
	}
	if val, exists := m["L"]; exists {
		return val
	}
	if val, exists := m["M"]; exists {
		return val
	}
	if val, exists := m["SS"]; exists {
		return val
	}
	if val, exists := m["NS"]; exists {
		return val
	}
	if val, exists := m["BS"]; exists {
		return val
	}

	return v
}

func (e *Evaluator) toString(v any) string {
	unwrapped := e.unwrapAttributeValue(v)
	switch s := unwrapped.(type) {
	case string:
		return s
	case bool:
		return strconv.FormatBool(s)
	case float64:
		return fmt.Sprintf("%v", s)
	case int, int64, int32:
		return fmt.Sprintf("%v", s)
	case nil:
		return ""
	default:
		b, _ := json.Marshal(s, jsonx.V1())

		return string(b)
	}
}

func (e *Evaluator) compareValues(lhs any, op TokenType, rhs any) bool {
	l := operand{unwrapped: e.unwrapAttributeValue(lhs)}
	l.num, l.isNum = e.parseUnwrappedNumeric(l.unwrapped)

	r := operand{unwrapped: e.unwrapAttributeValue(rhs)}
	r.num, r.isNum = e.parseUnwrappedNumeric(r.unwrapped)

	return e.compareResolved(l, op, r)
}

// compareResolved compares two operands that were already unwrapped and numerically parsed.
func (e *Evaluator) compareResolved(l operand, op TokenType, r operand) bool {
	lhs, rhs, lNum, rNum, lIsNum, rIsNum := l.unwrapped, r.unwrapped, l.num, r.num, l.isNum, r.isNum

	if lhs == nil || rhs == nil {
		return op == TokenEqual && lhs == rhs
	}

	// DynamoDB cross-type comparisons return false unless they are both numbers.
	if lIsNum && rIsNum {
		return compareNumbers(lNum, rNum, op)
	}

	if lIsNum != rIsNum {
		return op == TokenNotEqual
	}

	if !sameType(lhs, rhs) {
		return op == TokenNotEqual
	}

	return compareTyped(lhs, rhs, op)
}

// parseUnwrappedNumeric is parseNumeric for a value unwrapAttributeValue already processed.
func (e *Evaluator) parseUnwrappedNumeric(v any) (dynamonum.Num, bool) {
	switch val := v.(type) {
	case string:
		if !couldBeNumeric(val) {
			return dynamonum.Num{}, false
		}

		x, err := dynamonum.Parse(val)

		return x, err == nil
	case nil:
		return dynamonum.Num{}, false
	default:
		return e.parseNumeric(v)
	}
}

// sameType reports whether a and b have the same dynamic type, using a type
// switch instead of fmt.Sprintf("%T",...) to avoid heap allocations.
func sameType(a, b any) bool {
	switch a.(type) {
	case string:
		_, ok := b.(string)

		return ok
	case float64:
		_, ok := b.(float64)

		return ok
	case bool:
		_, ok := b.(bool)

		return ok
	case []byte:
		_, ok := b.([]byte)

		return ok
	case []any:
		_, ok := b.([]any)

		return ok
	case map[string]any:
		_, ok := b.(map[string]any)

		return ok
	default:
		return false
	}
}

// compareNumbers compares two exact numbers with the given operator.
func compareNumbers(l, r dynamonum.Num, op TokenType) bool {
	c := l.Cmp(r)

	switch op {
	case TokenEqual:
		return c == 0
	case TokenNotEqual:
		return c != 0
	case TokenLess:
		return c < 0
	case TokenLessEqual:
		return c <= 0
	case TokenGreater:
		return c > 0
	case TokenGreaterEqual:
		return c >= 0
	default:
		return false
	}
}

// compareTyped compares two values of the same concrete type with the given operator.
func compareTyped(lhs, rhs any, op TokenType) bool {
	switch s1 := lhs.(type) {
	case string:
		s2, ok := rhs.(string)
		if !ok {
			return false
		}

		return compareStrings(s1, s2, op)
	case bool:
		b2, ok := rhs.(bool)
		if !ok {
			return false
		}
		if op == TokenEqual {
			return s1 == b2
		}
		if op == TokenNotEqual {
			return s1 != b2
		}
	case []byte:
		b2, ok := rhs.([]byte)
		if !ok {
			return false
		}
		if op == TokenEqual {
			return bytes.Equal(s1, b2)
		}
		if op == TokenNotEqual {
			return !bytes.Equal(s1, b2)
		}
	}

	return false
}

// compareStrings compares two strings with the given operator.
func compareStrings(s1, s2 string, op TokenType) bool {
	switch op {
	case TokenEqual:
		return s1 == s2
	case TokenNotEqual:
		return s1 != s2
	case TokenLess:
		return s1 < s2
	case TokenLessEqual:
		return s1 <= s2
	case TokenGreater:
		return s1 > s2
	case TokenGreaterEqual:
		return s1 >= s2
	default:
		return false
	}
}

func (e *Evaluator) parseNumeric(v any) (dynamonum.Num, bool) {
	switch val := e.unwrapAttributeValue(v).(type) {
	case float64:
		return dynamonum.FromFloat(val)
	case int:
		return dynamonum.FromInt64(int64(val)), true
	case int64:
		return dynamonum.FromInt64(val), true
	case string:
		if !couldBeNumeric(val) {
			return dynamonum.Num{}, false
		}

		x, err := dynamonum.Parse(val)

		return x, err == nil
	}

	return dynamonum.Num{}, false
}

// couldBeNumeric reports whether s has only decimal-float characters.
func couldBeNumeric(s string) bool {
	if s == "" {
		return false
	}

	for i := range len(s) {
		switch c := s[i]; {
		case c >= '0' && c <= '9':
		case c == '-' || c == '+' || c == '.' || c == 'e' || c == 'E':
		default:
			return false
		}
	}

	return true
}

func (e *Evaluator) getValueAtPath(item map[string]any, path []PathElement) (any, bool) {
	if len(path) == 0 {
		return nil, false
	}

	return e.walk(item, path, true)
}

// resolveName substitutes a #name placeholder; unknown placeholders stay literal.
func (e *Evaluator) resolveName(name string) string {
	if strings.HasPrefix(name, "#") {
		if resolved, ok := e.AttrNames[name]; ok {
			return resolved
		}
	}

	return name
}

// walkPath follows a path whose names were already resolved by resolvePathNames.
func (e *Evaluator) walkPath(item map[string]any, path []PathElement) (any, bool) {
	return e.walk(item, path, false)
}

func (e *Evaluator) walk(item map[string]any, path []PathElement, resolve bool) (any, bool) {
	if len(path) == 0 {
		return nil, false
	}

	current := any(item)
	for i, elem := range path {
		var (
			val    any
			exists bool
		)

		if elem.Type == ElementKey {
			name := elem.Name
			if resolve {
				name = e.resolveName(name)
			}

			val, exists = e.navigateMap(current, name)
		} else {
			val, exists = e.navigateList(current, elem.Index)
		}

		if !exists {
			return nil, false
		}

		if i == len(path)-1 {
			return val, true
		}

		current = e.unwrapAttributeValue(val)
	}

	return nil, false
}

func (e *Evaluator) navigateMap(current any, key string) (any, bool) {
	m, ok := current.(map[string]any)
	if !ok {
		return nil, false
	}
	val, exists := m[key]

	return val, exists
}

func (e *Evaluator) navigateList(current any, index int) (any, bool) {
	current = e.unwrapAttributeValue(current)
	list, ok := current.([]any)
	if !ok || index < 0 || index >= len(list) {
		return nil, false
	}

	return list[index], true
}

// Update and Projection methods

func (e *Evaluator) ApplyUpdate(u *UpdateExpr) error {
	e.UpdatedPaths = make(map[string]struct{})
	if e.Snapshot != nil {
		e.original = e.Snapshot
	} else {
		e.original = deepCopyItemMap(e.Item)
	}

	if err := e.checkNoOverlappingPaths(u); err != nil {
		return err
	}

	for _, action := range u.Actions {
		if err := e.applyUpdateAction(action); err != nil {
			return err
		}
	}

	return nil
}

// checkNoOverlappingPaths rejects an UpdateExpression that references the same
// document path twice, or two paths where one is a prefix of the other (e.g.
// "a" and "a.b" in the same expression). AWS rejects both with a
// ValidationException; exact wording not published in the developer guide,
// this uses the commonly observed AWS error text.
func (e *Evaluator) checkNoOverlappingPaths(u *UpdateExpr) error {
	var resolved [][]string
	for _, action := range u.Actions {
		for _, item := range action.Items {
			path, ok := item.Path.(*PathExpr)
			if !ok {
				return ErrUpdatePathMustBePathExpr
			}
			resolved = append(resolved, e.resolvePathTokens(path.Elements))
		}
	}

	for i := range resolved {
		for j := i + 1; j < len(resolved); j++ {
			if pathOverlaps(resolved[i], resolved[j]) {
				return ErrOverlappingDocumentPaths
			}
		}
	}

	return nil
}

// resolvePathTokens converts path elements into comparable string tokens,
// resolving #name aliases so overlap detection compares real attribute names.
func (e *Evaluator) resolvePathTokens(elems []PathElement) []string {
	tokens := make([]string, len(elems))
	for i, el := range elems {
		if el.Type == ElementIndex {
			tokens[i] = "[" + strconv.Itoa(el.Index) + "]"

			continue
		}
		name := el.Name
		if resolved, ok := e.AttrNames[name]; ok {
			name = resolved
		}
		tokens[i] = name
	}

	return tokens
}

// pathOverlaps reports whether a and b are equal or one is a prefix of the other.
func pathOverlaps(a, b []string) bool {
	minLen := min(len(b), len(a))
	for i := range minLen {
		if a[i] != b[i] {
			return false
		}
	}

	return true
}

func (e *Evaluator) applyUpdateAction(action UpdateAction) error {
	for _, item := range action.Items {
		path, ok := item.Path.(*PathExpr)
		if !ok {
			return ErrUpdatePathMustBePathExpr
		}

		e.trackUpdatedPath(path)

		if err := e.applyUpdateItem(action.Type, path, item); err != nil {
			return err
		}
	}

	return nil
}

// evalAgainstSnapshot evaluates a SET/ADD/DELETE right-hand-side value node
// against the item as it was before ApplyUpdate began, matching AWS's
// documented all-actions-see-the-pre-update-item semantics.
func (e *Evaluator) evalAgainstSnapshot(node Node) (any, error) {
	snapshot := e.original
	if snapshot == nil {
		snapshot = e.Item
	}
	reader := &Evaluator{Item: snapshot, AttrNames: e.AttrNames, AttrValues: e.AttrValues}

	val, err := reader.Evaluate(node)
	if err != nil || e.Snapshot == nil {
		return val, err
	}

	return deepCopyValue(val), nil
}

// deepCopyItemMap deep-copies an item map, falling back to the original
// (never mutated further after this call fails, since ApplyUpdate errors out
// long before it would matter) if the copy is somehow not itself a map.
func deepCopyItemMap(m map[string]any) map[string]any {
	if copied, ok := deepCopyValue(m).(map[string]any); ok {
		return copied
	}

	return m
}

// deepCopyValue recursively copies map[string]any / []any structures so that
// a snapshot survives later in-place mutation of the original.
func deepCopyValue(v any) any {
	switch val := v.(type) {
	case map[string]any:
		out := make(map[string]any, len(val))
		for k, inner := range val {
			out[k] = deepCopyValue(inner)
		}

		return out
	case []any:
		out := make([]any, len(val))
		for i, inner := range val {
			out[i] = deepCopyValue(inner)
		}

		return out
	case []string:
		return append([]string(nil), val...)
	default:
		return v
	}
}

// trackUpdatedPath records the top-level attribute name touched by an update action.
func (e *Evaluator) trackUpdatedPath(path *PathExpr) {
	if len(path.Elements) == 0 {
		return
	}

	name := path.Elements[0].Name
	if resolved, ok := e.AttrNames[name]; ok {
		name = resolved
	}

	e.UpdatedPaths[name] = struct{}{}
}

func (e *Evaluator) applyUpdateItem(actionType TokenType, path *PathExpr, item UpdateItem) error {
	switch actionType { //nolint:exhaustive // Only update action types are expected
	case TokenSET:
		return e.applySet(path, item)
	case TokenREMOVE:
		return e.applyRemove(path)
	case TokenADD:
		return e.applyAddAction(path, item)
	case TokenDELETE:
		return e.applyDeleteAction(path, item)
	}

	return nil
}

// checkParentPathExists rejects SET/ADD of a nested document path when the
// parent (every non-terminal segment) does not already exist on the item.
// AWS does not auto-vivify intermediate maps.
// https://docs.aws.amazon.com/amazondynamodb/latest/developerguide/Expressions.UpdateExpressions.html
func (e *Evaluator) checkParentPathExists(path []PathElement) error {
	if len(path) <= 1 {
		return nil
	}

	current := any(e.Item)
	for _, elem := range path[:len(path)-1] {
		name := elem.Name
		if strings.HasPrefix(name, "#") {
			if resolved, ok := e.AttrNames[name]; ok {
				name = resolved
			}
		}

		var next any
		var exists bool
		if elem.Type == ElementKey {
			next, exists = e.navigateMap(current, name)
		} else {
			next, exists = e.navigateList(current, elem.Index)
		}
		if !exists {
			return ErrDocumentPathInvalidForUpdate
		}
		current = e.unwrapAttributeValue(next)
	}

	return nil
}

func (e *Evaluator) applySet(path *PathExpr, item UpdateItem) error {
	if err := e.checkParentPathExists(path.Elements); err != nil {
		return err
	}

	val, err := e.evalAgainstSnapshot(item.Value)
	if err != nil {
		return err
	}
	updated, err := e.setValueAtPath(e.Item, path.Elements, val)
	if err != nil {
		return err
	}
	if m, isMap := updated.(map[string]any); isMap {
		e.Item = m
	}

	return nil
}

func (e *Evaluator) applyRemove(path *PathExpr) error {
	updated, err := e.removeValueAtPath(e.Item, path.Elements)
	if err != nil {
		return err
	}
	if m, isMap := updated.(map[string]any); isMap {
		e.Item = m
	}

	return nil
}

func (e *Evaluator) applyAddAction(path *PathExpr, item UpdateItem) error {
	val, err := e.evalAgainstSnapshot(item.Value)
	if err != nil {
		return err
	}

	return e.applyAdd(path.Elements, val)
}

func (e *Evaluator) applyDeleteAction(path *PathExpr, item UpdateItem) error {
	// DELETE removes values from a set
	val, err := e.evalAgainstSnapshot(item.Value)
	if err != nil {
		return err
	}

	return e.applyDelete(path.Elements, val)
}

func (e *Evaluator) ApplyProjection(p *ProjectionExpr) map[string]any {
	newItem := make(map[string]any)
	for _, pathNode := range p.Paths {
		path, ok := pathNode.(*PathExpr)
		if !ok {
			continue
		}
		val, exists := e.getValueAtPath(e.Item, path.Elements)
		if exists {
			updated, _ := e.setValueAtPath(newItem, path.Elements, val)
			if m, isMap := updated.(map[string]any); isMap {
				newItem = m
			}
		}
	}

	return newItem
}

// applyAdd implements the ADD action. AWS: "The ADD action supports only
// number and set data types." An ADD value of any other type, or an ADD
// against an existing attribute that is not itself Number/Set, is rejected.
// https://docs.aws.amazon.com/amazondynamodb/latest/developerguide/Expressions.UpdateExpressions.html
func (e *Evaluator) applyAdd(path []PathElement, val any) error {
	valMap, isValMap := val.(map[string]any)
	_, isValNumber := valMap["N"]
	ssVal, isValSS := valMap["SS"]
	nsVal, isValNS := valMap["NS"]
	bsVal, isValBS := valMap["BS"]

	if !isValMap || (!isValNumber && !isValSS && !isValNS && !isValBS) {
		return ErrUnsupportedAddType
	}

	cur, exists := e.getValueAtPath(e.Item, path)
	if !exists {
		return e.applyAddCreate(path, val)
	}

	if isValNumber {
		return e.applyAddNumber(path, cur, val)
	}

	return e.applyAddSet(path, cur, isValSS, isValNS, ssVal, nsVal, bsVal)
}

// applyAddCreate handles ADD against a path that does not yet exist: the
// value is written directly, once the parent path is confirmed to exist.
func (e *Evaluator) applyAddCreate(path []PathElement, val any) error {
	if err := e.checkParentPathExists(path); err != nil {
		return err
	}
	updated, err := e.setValueAtPath(e.Item, path, val)
	if err != nil {
		return err
	}
	if m, isMap := updated.(map[string]any); isMap {
		e.Item = m
	}

	return nil
}

// applyAddSet dispatches ADD's set-union branch (SS/NS/BS) once the existing
// attribute is confirmed to itself be some kind of Set.
func (e *Evaluator) applyAddSet(
	path []PathElement,
	cur any,
	isValSS, isValNS bool,
	ssVal, nsVal, bsVal any,
) error {
	curMap, ok := cur.(map[string]any)
	if !ok {
		return ErrOperandIncorrectType
	}
	_, curHasSS := curMap["SS"]
	_, curHasNS := curMap["NS"]
	_, curHasBS := curMap["BS"]
	if !curHasSS && !curHasNS && !curHasBS {
		return ErrOperandIncorrectType
	}

	switch {
	case isValSS:
		return e.addToStringSet(path, curMap, "SS", ssVal)
	case isValNS:
		return e.addToStringSet(path, curMap, "NS", nsVal)
	default:
		return e.addToBinarySet(path, curMap, bsVal)
	}
}

func (e *Evaluator) applyAddNumber(path []PathElement, cur, val any) error {
	curMap, curIsMap := cur.(map[string]any)
	if _, isNum := curMap["N"]; !curIsMap || !isNum {
		return ErrOperandIncorrectType
	}
	curNum, ok := e.parseNumeric(cur)
	if !ok {
		return ErrOperandIncorrectType
	}
	valNum, _ := e.parseNumeric(val)

	sum, err := dynamonum.Add(curNum, valNum)
	if err != nil {
		return err
	}

	updated, err := e.setValueAtPath(e.Item, path, map[string]any{"N": sum.String()})
	if err != nil {
		return err
	}
	if m, isMap := updated.(map[string]any); isMap {
		e.Item = m
	}

	return nil
}

func (e *Evaluator) addToStringSet(
	path []PathElement,
	curMap map[string]any,
	setKey string,
	toAdd any,
) error {
	addSlice, ok := toAdd.([]string)
	if !ok {
		return nil
	}

	// Reject the operation if the existing attribute is a different set type.
	// SS and NS are mutually exclusive; both are incompatible with BS.
	otherKeys := map[string][]string{
		"SS": {"NS", "BS"},
		"NS": {"SS", "BS"},
	}
	for _, other := range otherKeys[setKey] {
		if _, hasOther := curMap[other]; hasOther {
			return ErrSetTypeMismatch
		}
	}

	existing, _ := curMap[setKey].([]string)
	if len(addSlice) > math.MaxInt-len(existing) {
		return ErrSetSizeOverflow
	}
	merged := make([]string, len(existing)+len(addSlice))
	copy(merged, existing)
	copy(merged[len(existing):], addSlice)
	// Deduplicate while preserving order
	seen := make(map[string]bool, len(merged))
	unique := merged[:0]
	for _, s := range merged {
		if setKey == "NS" {
			s = dynamonum.Canonical(s)
		}

		if !seen[s] {
			seen[s] = true
			unique = append(unique, s)
		}
	}

	return e.updateItemSet(path, setKey, unique)
}

func (e *Evaluator) addToBinarySet(path []PathElement, curMap map[string]any, toAdd any) error {
	addSlice, ok := toAdd.([][]byte)
	if !ok {
		return nil
	}

	// Reject if the existing attribute is a different set type.
	if _, hasSS := curMap["SS"]; hasSS {
		return ErrSetTypeMismatch
	}
	if _, hasNS := curMap["NS"]; hasNS {
		return ErrSetTypeMismatch
	}

	existing, _ := curMap["BS"].([][]byte)
	if len(addSlice) > math.MaxInt-len(existing) {
		return ErrSetSizeOverflow
	}
	merged := make([][]byte, len(existing)+len(addSlice))
	copy(merged, existing)
	copy(merged[len(existing):], addSlice)
	// Deduplicate
	unique := make([][]byte, 0, len(merged))
	for _, b := range merged {
		if !containsBytes(unique, b) {
			unique = append(unique, b)
		}
	}

	return e.updateItemSet(path, "BS", unique)
}

// applyDelete implements the DELETE action, which "supports only Set data
// types" per AWS. A non-set operand, or an existing attribute that is not
// itself a Set, is rejected rather than silently ignored.
// https://docs.aws.amazon.com/amazondynamodb/latest/developerguide/Expressions.UpdateExpressions.html
func (e *Evaluator) applyDelete(path []PathElement, val any) error {
	valMap, ok := val.(map[string]any)
	ssToRemove, okSS := valMap["SS"]
	nsToRemove, okNS := valMap["NS"]
	bsToRemove, okBS := valMap["BS"]

	if !ok || (!okSS && !okNS && !okBS) {
		return ErrDeleteValueMustBeSet
	}

	cur, exists := e.getValueAtPath(e.Item, path)
	if !exists {
		return nil
	}

	curMap, curIsMap := cur.(map[string]any)
	_, curHasSS := curMap["SS"]
	_, curHasNS := curMap["NS"]
	_, curHasBS := curMap["BS"]
	if !curIsMap || (!curHasSS && !curHasNS && !curHasBS) {
		return ErrOperandIncorrectType
	}

	if okSS {
		return e.deleteSS(path, cur, ssToRemove)
	}
	if okNS {
		return e.deleteNS(path, cur, nsToRemove)
	}

	return e.deleteBS(path, cur, bsToRemove)
}

func (e *Evaluator) deleteSS(path []PathElement, cur any, ssToRemove any) error {
	toRemove, okCast := ssToRemove.([]string)
	if !okCast {
		return ErrSSValueMustBeSlice
	}

	curMap, okCur := cur.(map[string]any)
	if !okCur {
		return ErrCurrentValueMustBeMap
	}

	if ssCurrent, okSSCur := curMap["SS"]; okSSCur {
		currentSet, okSet := ssCurrent.([]string)
		if !okSet {
			return ErrCurrentSSValueMustBeSlice
		}

		newSet := make([]string, 0, len(currentSet))
		for _, item := range currentSet {
			if !slices.Contains(toRemove, item) {
				newSet = append(newSet, item)
			}
		}

		return e.updateDeletedSet(path, "SS", newSet, len(newSet))
	}

	return ErrSetTypeMismatch
}

func (e *Evaluator) deleteNS(path []PathElement, cur any, nsToRemove any) error {
	toRemove, okCast := nsToRemove.([]string)
	if !okCast {
		return ErrNSValueMustBeSlice
	}

	curMap, okCur := cur.(map[string]any)
	if !okCur {
		return ErrCurrentValueMustBeMap
	}

	if nsCurrent, okNSCur := curMap["NS"]; okNSCur {
		currentSet, okSet := nsCurrent.([]string)
		if !okSet {
			return ErrCurrentNSValueMustBeSlice
		}

		removeKeys := make([]string, len(toRemove))
		for i, r := range toRemove {
			removeKeys[i] = dynamonum.Canonical(r)
		}

		newSet := make([]string, 0, len(currentSet))
		for _, item := range currentSet {
			if !slices.Contains(removeKeys, dynamonum.Canonical(item)) {
				newSet = append(newSet, item)
			}
		}

		return e.updateDeletedSet(path, "NS", newSet, len(newSet))
	}

	return ErrSetTypeMismatch
}

func (e *Evaluator) deleteBS(path []PathElement, cur any, bsToRemove any) error {
	toRemove, okCast := bsToRemove.([][]byte)
	if !okCast {
		return ErrBSValueMustBeSlice
	}

	curMap, okCur := cur.(map[string]any)
	if !okCur {
		return ErrCurrentValueMustBeMap
	}

	if bsCurrent, okBSCur := curMap["BS"]; okBSCur {
		currentSet, okSet := bsCurrent.([][]byte)
		if !okSet {
			return ErrCurrentBSValueMustBeSlice
		}

		newSet := make([][]byte, 0, len(currentSet))
		for _, item := range currentSet {
			if !containsBytes(toRemove, item) {
				newSet = append(newSet, item)
			}
		}

		return e.updateDeletedSet(path, "BS", newSet, len(newSet))
	}

	return ErrSetTypeMismatch
}

// containsBytes reports whether the slice contains a value equal to b.
func containsBytes(slice [][]byte, b []byte) bool {
	for _, v := range slice {
		if bytes.Equal(v, b) {
			return true
		}
	}

	return false
}

// updateDeletedSet stores the result of a DELETE action; a set emptied by it
// removes the attribute, as DynamoDB does.
func (e *Evaluator) updateDeletedSet(path []PathElement, key string, val any, n int) error {
	if n > 0 {
		return e.updateItemSet(path, key, val)
	}

	updated, err := e.removeValueAtPath(e.Item, path)
	if err != nil {
		return err
	}
	if m, ok := updated.(map[string]any); ok {
		e.Item = m
	}

	return nil
}

func (e *Evaluator) updateItemSet(path []PathElement, key string, val any) error {
	updated, err := e.setValueAtPath(e.Item, path, map[string]any{key: val})
	if err != nil {
		return err
	}
	if m, okM := updated.(map[string]any); okM {
		e.Item = m
	}

	return nil
}

// Mutation helpers ported from expressions.go

func (e *Evaluator) setValueAtPath(target any, path []PathElement, value any) (any, error) {
	if len(path) == 0 {
		return target, nil
	}

	return e.mutate(target, path, value, false)
}

func (e *Evaluator) removeValueAtPath(target any, path []PathElement) (any, error) {
	if len(path) == 0 {
		return target, nil
	}

	return e.mutate(target, path, nil, true)
}

func (e *Evaluator) mutate(current any, path []PathElement, value any, isRemove bool) (any, error) {
	if len(path) == 0 {
		return current, nil
	}

	elem := path[0]
	isLast := len(path) == 1
	name := elem.Name
	if strings.HasPrefix(name, "#") {
		if resolved, ok := e.AttrNames[name]; ok {
			name = resolved
		}
	}

	if elem.Type == ElementKey {
		return e.mutateMap(current, path, name, isLast, value, isRemove)
	}

	return e.mutateList(current, path, elem, isLast, value, isRemove)
}

func (e *Evaluator) mutateMap(
	current any,
	path []PathElement,
	name string,
	isLast bool,
	value any,
	isRemove bool,
) (any, error) {
	var m map[string]any
	var isWrapped bool

	wrappedMap, isMap := current.(map[string]any)
	if !isMap {
		return nil, fmt.Errorf("%w: %s", ErrExpectedMapForKey, name)
	}

	if mVal, exists := wrappedMap["M"]; exists {
		if mValMap, ok := mVal.(map[string]any); ok {
			m = mValMap
			isWrapped = true
		} else {
			return nil, fmt.Errorf("%w: got %T", ErrExpectedMapForM, mVal)
		}
	} else {
		m = wrappedMap
	}

	if isLast {
		if isRemove {
			delete(m, name)
		} else {
			m[name] = value
		}
	} else {
		if err := e.mutateMapNested(m, path, name, value, isRemove); err != nil {
			return nil, err
		}
	}

	if isWrapped {
		return map[string]any{"M": m}, nil
	}

	return m, nil
}

func (e *Evaluator) mutateMapNested(
	m map[string]any,
	path []PathElement,
	name string,
	value any,
	isRemove bool,
) error {
	next, exists := m[name]
	if !exists {
		if isRemove {
			return nil // Path doesn't exist, nothing to remove
		}
		// This low-level mutate() is shared by ApplyUpdate's SET and by
		// ApplyProjection building a fresh output item, so it still auto-creates
		// intermediate maps here. AWS's "SET a.b fails when a doesn't already
		// exist on the item" rule is enforced earlier, by checkParentPathExists,
		// before SET/ADD reach this helper.
		next = map[string]any{"M": make(map[string]any)}
		m[name] = next
	}

	updatedNext, err := e.mutate(next, path[1:], value, isRemove)
	if err != nil {
		return err
	}
	m[name] = updatedNext

	return nil
}

func (e *Evaluator) mutateList(
	current any,
	path []PathElement,
	elem PathElement,
	isLast bool,
	value any,
	isRemove bool,
) (any, error) {
	list, isWrapped, err := e.resolveList(current, elem.Index)
	if err != nil {
		return nil, err
	}

	inRange := elem.Index >= 0 && elem.Index < len(list)

	if isLast {
		newList, mutErr := e.mutateListAtIndex(list, elem.Index, value, isRemove, inRange)
		if mutErr != nil {
			return nil, mutErr
		}

		return e.wrapList(newList, isWrapped), nil
	}

	newList, mutErr := e.mutateListNested(list, path, elem.Index, inRange, value, isRemove)
	if mutErr != nil {
		return nil, mutErr
	}

	return e.wrapList(newList, isWrapped), nil
}

// mutateListNested descends into a list element to apply the remaining path.
// The element must already exist for the path to resolve: for SET an
// out-of-range index is an error (DynamoDB cannot create a nested path under a
// non-existent list slot), while for REMOVE it is a silent no-op (matching AWS).
func (e *Evaluator) mutateListNested(
	list []any,
	path []PathElement,
	index int,
	inRange bool,
	value any,
	isRemove bool,
) ([]any, error) {
	if !inRange {
		if isRemove {
			return list, nil
		}

		return nil, fmt.Errorf("%w: %d", ErrIndexOutOfRange, index)
	}

	updatedNext, err := e.mutate(list[index], path[1:], value, isRemove)
	if err != nil {
		return nil, err
	}
	list[index] = updatedNext

	return list, nil
}

// wrapList re-wraps a list slice in DynamoDB list-attribute form when the
// original value was wrapped (i.e. {"L": [...]}).
func (e *Evaluator) wrapList(list []any, isWrapped bool) any {
	if isWrapped {
		return map[string]any{"L": list}
	}

	return list
}

// resolveList extracts the underlying []any slice from a list attribute value.
// Bounds checking is intentionally left to the caller so that AWS-specific
// out-of-range semantics (append on SET, no-op on REMOVE) can be applied.
func (e *Evaluator) resolveList(current any, index int) ([]any, bool, error) {
	var list []any
	var isWrapped bool

	switch v := current.(type) {
	case map[string]any:
		lVal, exists := v["L"]
		if !exists {
			return nil, false, fmt.Errorf("%w: %d", ErrExpectedListAtIndex, index)
		}
		if lValList, ok := lVal.([]any); ok {
			list = lValList
			isWrapped = true
		} else {
			return nil, false, fmt.Errorf("%w: got %T", ErrExpectedListForL, lVal)
		}
	case []any:
		list = v
	default:
		return nil, false, fmt.Errorf("%w: %d", ErrExpectedListForIndex, index)
	}

	return list, isWrapped, nil
}

// mutateListAtIndex applies a SET or REMOVE to a list at the given index.
//
// DynamoDB out-of-range semantics (matching real AWS):
//   - SET at an index >= len(list): the value is appended to the end of the
//     list. DynamoDB does not pad with NULLs or create sparse slots, and it
//     never errors. Multiple appends in one UpdateItem resolve to the end.
//   - REMOVE at an out-of-range index: silently ignored (no-op), the same as
//     REMOVE of a non-existent attribute path.
func (e *Evaluator) mutateListAtIndex(
	list []any,
	index int,
	value any,
	isRemove bool,
	inRange bool,
) ([]any, error) {
	if index < 0 {
		// Negative indices are not valid document paths. Treat REMOVE as a
		// no-op and SET as an error to avoid corrupting the list.
		if isRemove {
			return list, nil
		}

		return nil, fmt.Errorf("%w: %d", ErrIndexOutOfRange, index)
	}

	if isRemove {
		if !inRange {
			return list, nil // REMOVE of a non-existent index is a no-op.
		}
		// Remove element and shift.
		return append(list[:index], list[index+1:]...), nil
	}

	if !inRange {
		// SET beyond the end of the list appends to the end (AWS clamps the
		// index rather than creating sparse NULL slots).
		return append(list, value), nil
	}
	list[index] = value

	return list, nil
}
