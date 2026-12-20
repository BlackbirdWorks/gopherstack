package s3

import (
	"encoding/json/v2"
	"net/http"
	"strings"

	"github.com/blackbirdworks/gopherstack/pkgs/arn"
	"github.com/blackbirdworks/gopherstack/pkgs/jsonx"
	"github.com/blackbirdworks/gopherstack/services/iam"
)

const actionPutBucketPolicy = "s3:PutBucketPolicy"

// confirmRemoveSelfBucketAccess reports x-amz-confirm-remove-self-bucket-access: true
// (s3@v1.118.1 api_op_PutBucketPolicy.go ConfirmRemoveSelfBucketAccess).
func confirmRemoveSelfBucketAccess(r *http.Request) bool {
	return strings.EqualFold(strings.TrimSpace(r.Header.Get("X-Amz-Confirm-Remove-Self-Bucket-Access")), "true")
}

// policyRemovesSelfAccess reports whether the policy holds an unconditional Deny of
// s3:PutBucketPolicy on the bucket that applies to the caller, evaluated by the IAM
// policy evaluator. Deny statements with a Condition are skipped: their outcome depends
// on request context the caller may not match.
func policyRemovesSelfAccess(r *http.Request, bucket string, body []byte) bool {
	var doc iam.PolicyDocument
	if err := json.Unmarshal([]byte(arn.Canonical(string(body))), &doc, jsonx.V1()); err != nil {
		return false
	}

	who := callerIdentity(r)
	denies := doc.Statement[:0:0]

	for _, st := range doc.Statement {
		if !strings.EqualFold(st.Effect, "deny") || len(st.Condition) > 0 {
			continue
		}

		if applies, _ := (&bucketPolicyStatement{Principal: st.Principal}).principalApplies(who); applies {
			denies = append(denies, st)
		}
	}

	if len(denies) == 0 {
		return false
	}

	filtered, err := json.Marshal(iam.PolicyDocument{Version: doc.Version, Statement: denies}, jsonx.V1())
	if err != nil {
		return false
	}

	res := iam.EvaluatePolicies(
		[]string{string(filtered)}, actionPutBucketPolicy, arn.S3("", bucket), iam.ConditionContext{},
	)

	return res == iam.EvalExplicitDeny
}
