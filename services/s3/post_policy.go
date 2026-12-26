package s3

import (
	"encoding/base64"
	"encoding/json/v2"
	"encoding/xml"
	"errors"
	"fmt"
	"net/http"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/blackbirdworks/gopherstack/pkgs/httputils"
	"github.com/blackbirdworks/gopherstack/pkgs/jsonx"
	"github.com/blackbirdworks/gopherstack/pkgs/xmlappend"
)

const (
	policyFailedPrefix  = "Invalid according to Policy: "
	errInvalidPolicyDoc = "InvalidPolicyDocument"
	errEntityTooLarge   = "EntityTooLarge"
	errEntityTooSmall   = "EntityTooSmall"
	policyTimeLayout    = "2006-01-02T15:04:05Z"
	fieldAWSAccessKeyID = "awsaccesskeyid"
	policyArrayLen      = 3
)

var errBadExpiration = errors.New("unparseable expiration")

type postPolicyDoc struct {
	Expiration string `json:"expiration"`
	Conditions []any  `json:"conditions"`
}

// postPolicyError is a failed POST policy check, rendered as an S3 error.
type postPolicyError struct {
	code     string
	message  string
	status   int
	proposed int64
	bound    int64
	hasSize  bool
}

type postSizeErrorXML struct {
	XMLName      xml.Name       `xml:"Error"`
	Code         string         `xml:"Code"`
	Message      xmlappend.Text `xml:"Message"`
	ProposedSize string         `xml:"ProposedSize"`
	MaxSize      string         `xml:"MaxSizeAllowed,omitempty"`
	MinSize      string         `xml:"MinSizeAllowed,omitempty"`
	Resource     xmlappend.Text `xml:"Resource"`
	RequestID    string         `xml:"RequestId"`
}

func (e *postPolicyError) write(w http.ResponseWriter, r *http.Request) {
	if !e.hasSize {
		httputils.WriteS3ErrorResponse(r.Context(), w, r,
			ErrorResponse{Code: e.code, Message: xmlappend.Text(e.message)}, e.status)

		return
	}

	body := postSizeErrorXML{
		Code: e.code, Message: xmlappend.Text(e.message), ProposedSize: strconv.FormatInt(e.proposed, 10),
	}
	if e.code == errEntityTooLarge {
		body.MaxSize = strconv.FormatInt(e.bound, 10)
	} else {
		body.MinSize = strconv.FormatInt(e.bound, 10)
	}

	httputils.WriteS3ErrorResponse(r.Context(), w, r, body, e.status)
}

func policyDenied(msg string) *postPolicyError {
	return &postPolicyError{code: errAccessDenied, message: policyFailedPrefix + msg, status: http.StatusForbidden}
}

func policyInvalid(msg string) *postPolicyError {
	return &postPolicyError{code: errInvalidPolicyDoc, message: "Invalid Policy: " + msg, status: http.StatusBadRequest}
}

// postPolicyInput is what a POST policy is evaluated against; fields keep the
// form's original names, key is the object key after ${filename} expansion.
type postPolicyInput struct {
	now    time.Time
	fields map[string]string
	bucket string
	key    string
	size   int64
}

func postPolicyExempt(lname string) bool {
	switch lname {
	case "x-amz-signature", "file", "policy", "signature", fieldAWSAccessKeyID:
		return true
	}

	return strings.HasPrefix(lname, "x-ignore-")
}

// evalPostPolicy checks the base64 policy document against the form: expiration,
// each condition, then that every form field is covered by a condition.
func evalPostPolicy(policyB64 string, in postPolicyInput) *postPolicyError {
	raw, err := base64.StdEncoding.DecodeString(policyB64)
	if err != nil {
		return policyInvalid("Invalid JSON.")
	}

	var doc postPolicyDoc
	if jerr := json.Unmarshal(raw, &doc, jsonx.V1()); jerr != nil {
		return policyInvalid("Invalid JSON.")
	}

	if doc.Expiration == "" {
		return policyInvalid("Policy missing expiration.")
	}

	exp, perr := parsePolicyExpiration(doc.Expiration)
	if perr != nil {
		return policyInvalid("Invalid 'expiration' value: '" + doc.Expiration + "'")
	}

	if !in.now.Before(exp) {
		return policyDenied("Policy expired.")
	}

	lower := make(map[string]string, len(in.fields))
	for k, v := range in.fields {
		lower[strings.ToLower(k)] = v
	}

	covered := map[string]bool{}

	for _, c := range doc.Conditions {
		if e := evalPostCondition(c, in, lower, covered); e != nil {
			return e
		}
	}

	var extra []string

	for name := range in.fields {
		if ln := strings.ToLower(name); !postPolicyExempt(ln) && !covered[ln] {
			extra = append(extra, name)
		}
	}

	if len(extra) > 0 {
		slices.Sort(extra)

		return policyDenied("Extra input fields: " + strings.Join(extra, ", "))
	}

	return nil
}

func parsePolicyExpiration(s string) (time.Time, error) {
	for _, layout := range []string{time.RFC3339Nano, policyTimeLayout, "2006-01-02T15:04:05.000Z"} {
		if t, err := time.Parse(layout, s); err == nil {
			return t, nil
		}
	}

	return time.Time{}, errBadExpiration
}

func evalPostCondition(c any, in postPolicyInput, lower map[string]string, covered map[string]bool) *postPolicyError {
	switch v := c.(type) {
	case map[string]any:
		if len(v) != 1 {
			return policyInvalid("Invalid Condition: " + condString(c))
		}

		for name, val := range v {
			s, ok := val.(string)
			if !ok {
				return policyInvalid("Invalid Condition: " + condString(c))
			}

			return evalFieldCondition("eq", name, s, in, lower, covered)
		}
	case []any:
		return evalArrayCondition(v, in, lower, covered)
	}

	return policyInvalid("Invalid Condition: " + condString(c))
}

func evalArrayCondition(
	v []any, in postPolicyInput, lower map[string]string, covered map[string]bool,
) *postPolicyError {
	if len(v) != policyArrayLen {
		return policyInvalid("Invalid Condition: " + condString(v))
	}

	op, _ := v[0].(string)
	op = strings.ToLower(op)

	if op == "content-length-range" {
		return evalLengthRange(v, in.size)
	}

	name, ok1 := v[1].(string)
	val, ok2 := v[2].(string)

	if (op != "eq" && op != "starts-with") || !ok1 || !ok2 || !strings.HasPrefix(name, "$") {
		return policyInvalid("Invalid Condition: " + condString(v))
	}

	return evalFieldCondition(op, strings.TrimPrefix(name, "$"), val, in, lower, covered)
}

func evalLengthRange(v []any, size int64) *postPolicyError {
	lo, ok1 := policyNumber(v[1])
	hi, ok2 := policyNumber(v[2])

	if !ok1 || !ok2 {
		return policyInvalid("Invalid Condition: " + condString(v))
	}

	if size < lo {
		return &postPolicyError{
			code: errEntityTooSmall, message: "Your proposed upload is smaller than the minimum allowed size",
			status: http.StatusBadRequest, proposed: size, bound: lo, hasSize: true,
		}
	}

	if size > hi {
		return &postPolicyError{
			code: errEntityTooLarge, message: "Your proposed upload exceeds the maximum allowed size",
			status: http.StatusBadRequest, proposed: size, bound: hi, hasSize: true,
		}
	}

	return nil
}

func policyNumber(v any) (int64, bool) {
	switch n := v.(type) {
	case float64:
		return int64(n), true
	case string:
		i, err := strconv.ParseInt(n, 10, 64)

		return i, err == nil
	}

	return 0, false
}

func evalFieldCondition(
	op, name, want string, in postPolicyInput, lower map[string]string, covered map[string]bool,
) *postPolicyError {
	ln := strings.ToLower(name)
	covered[ln] = true

	candidates := []string{lower[ln]}

	switch ln {
	case "bucket":
		candidates = []string{in.bucket}
	case "key":
		candidates = []string{in.key}
	}

	for _, got := range candidates {
		if postFieldMatches(op, ln, got, want) {
			return nil
		}
	}

	return policyDenied(fmt.Sprintf("Policy Condition failed: [%q, %q, %q]", op, "$"+name, want))
}

func postFieldMatches(op, lname, got, want string) bool {
	switch op {
	case "eq":
		return got == want
	case "starts-with":
		if lname != "content-type" {
			return strings.HasPrefix(got, want)
		}

		for v := range strings.SplitSeq(got, ",") {
			if !strings.HasPrefix(strings.TrimSpace(v), want) {
				return false
			}
		}

		return true
	}

	return false
}

func condString(c any) string {
	b, err := json.Marshal(c, jsonx.V1())
	if err != nil {
		return "?"
	}

	return string(b)
}
