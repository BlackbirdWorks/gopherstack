package kms

import (
	"bytes"
	"context"
	"encoding/hex"
	"encoding/json/v2"
	"fmt"
	"io"
	"net/http"
	"slices"
	"sort"
	"strings"

	"github.com/blackbirdworks/gopherstack/pkgs/jsonx"
	"github.com/blackbirdworks/gopherstack/services/iam"
)

const (
	grantConditionBodyLimit = 1 << 20
	encCtxKeyPrefix         = "kms:encryptioncontext:"
	encCtxKeysKey           = "kms:encryptioncontextkeys"
	encCtxKeysSeparator     = ","
	grantOperationsKey      = "kms:grantoperations"
	exactCtxPrefix          = "kms:ctxexact:"
	exactCtxKeysKey         = "kms:ctxexactkeys"
	targetPrefix            = "TrentService."
	targetCreateGrant       = targetPrefix + opCreateGrant
	targetReEncrypt         = targetPrefix + "ReEncrypt"
	arnSplitParts           = 6
)

// KeyPolicyWithGrants returns the key policy plus one Allow statement per live grant on the key,
// so IAM enforcement can treat grants as an authorization source.
func (b *InMemoryBackend) KeyPolicyWithGrants(ctx context.Context, keyID string) (string, error) {
	out, err := b.GetKeyPolicy(ctx, &GetKeyPolicyInput{KeyID: keyID})
	if err != nil {
		return "", err
	}

	grants, err := b.grantsForKey(ctx, keyID)
	if err != nil || len(grants) == 0 {
		return out.Policy, err
	}

	var doc map[string]any
	if err = json.Unmarshal([]byte(out.Policy), &doc, jsonx.V1()); err != nil {
		return "", fmt.Errorf("parsing key policy: %w", err)
	}

	stmts, _ := doc["Statement"].([]any)
	if single, ok := doc["Statement"].(map[string]any); ok {
		stmts = []any{single}
	}

	for _, g := range grants {
		for _, st := range grantStatements(g) {
			stmts = append(stmts, st)
		}
	}

	doc["Statement"] = stmts

	raw, err := json.Marshal(doc, jsonx.V1())
	if err != nil {
		return "", fmt.Errorf("rendering key policy with grants: %w", err)
	}

	return string(raw), nil
}

func (b *InMemoryBackend) grantsForKey(ctx context.Context, keyID string) ([]*Grant, error) {
	b.mu.RLock("KeyPolicyWithGrants")
	defer b.mu.RUnlock()

	key, region, err := b.resolveKeyAndRegion(ctx, keyID, ErrInvalidArn)
	if err != nil {
		return nil, err
	}

	stored := b.grantsRegion(region).byKey.Get(key.KeyID)
	out := make([]*Grant, len(stored))

	for i, g := range stored {
		cp := *g
		out[i] = &cp
	}

	sort.Slice(out, func(i, j int) bool { return out[i].GrantID < out[j].GrantID })

	return out, nil
}

// carriesEncryptionContext reports whether a grant operation takes an encryption context.
func carriesEncryptionContext(op string) bool {
	switch op {
	case "Decrypt", "Encrypt", "GenerateDataKey", "GenerateDataKeyWithoutPlaintext",
		"GenerateDataKeyPair", "GenerateDataKeyPairWithoutPlaintext", "ReEncryptFrom", "ReEncryptTo":
		return true
	default:
		return false
	}
}

// grantStatements renders g for IAM principals only: the evaluator ignores Principal, so the grantee is
// pinned by an aws:PrincipalArn condition. Service-principal grants are not evaluated here because
// service-to-service calls never pass through the enforcement middleware.
//
// Encryption-context constraints bind only the operations that carry a context. CreateGrant is limited to
// child grants whose operations and constraints stay within g, so a grant cannot delegate more than it holds.
func grantStatements(g *Grant) []map[string]any {
	if g.GranteePrincipal == "" {
		return nil
	}

	var ctxOps, plainOps, createOps []string

	for _, op := range g.Operations {
		switch {
		case op == opCreateGrant:
			createOps = append(createOps, "kms:"+op)
		case carriesEncryptionContext(op):
			ctxOps = append(ctxOps, "kms:"+op)
		default:
			plainOps = append(plainOps, "kms:"+op)
		}
	}

	eq := grantConditions(g.Constraints)
	pin := func() map[string]any {
		return map[string]any{"ArnLike": map[string]any{"aws:PrincipalArn": granteeArnPatterns(g.GranteePrincipal)}}
	}

	build := func(suffix string, actions []string, cond map[string]any) map[string]any {
		return map[string]any{
			"Sid": "grant-" + g.GrantID + suffix, "Effect": "Allow",
			"Principal": map[string]any{"AWS": g.GranteePrincipal},
			"Action":    actions, "Resource": "*", "Condition": cond,
		}
	}

	var out []map[string]any

	if len(plainOps) > 0 {
		out = append(out, build("", plainOps, pin()))
	}

	if len(ctxOps) > 0 {
		cond := pin()
		if len(eq) > 0 {
			cond["StringEquals"] = eq
		}

		out = append(out, build("-ctx", ctxOps, cond))
	}

	if len(createOps) > 0 {
		cond := pin()
		cond["ForAllValues:StringEquals"] = map[string]any{grantOperationsKey: g.Operations}
		cond["Null"] = map[string]any{grantOperationsKey: "false"}

		if len(eq) > 0 {
			cond["StringEquals"] = eq
		}

		out = append(out, build("-create", createOps, cond))
	}

	return out
}

// granteeArnPatterns lets a role grantee match its assumed-role sessions.
func granteeArnPatterns(grantee string) []string {
	parts := strings.SplitN(grantee, ":", arnSplitParts)
	if len(parts) == arnSplitParts && strings.HasPrefix(parts[5], "role/") {
		name := parts[5][strings.LastIndex(parts[5], "/")+1:]

		return []string{grantee, "arn:" + parts[1] + ":sts::" + parts[4] + ":assumed-role/" + name + "/*"}
	}

	return []string{grantee}
}

// grantConditions renders encryption-context constraints as exact-spelling pairs, because grant
// constraints compare keys case-sensitively; an EncryptionContextEquals constraint also pins the exact key set.
func grantConditions(c *GrantConstraints) map[string]any {
	if c == nil {
		return nil
	}

	cond := map[string]any{}

	for k, v := range c.EncryptionContextSubset {
		cond[exactCtxPrefix+hexOf(k)] = hexOf(v)
	}

	for k, v := range c.EncryptionContextEquals {
		cond[exactCtxPrefix+hexOf(k)] = hexOf(v)
	}

	if len(c.EncryptionContextEquals) > 0 {
		cond[exactCtxKeysKey] = joinedExactKeys(c.EncryptionContextEquals)
	}

	return cond
}

// hexOf encodes a constraint key or value so the evaluator can neither expand a policy variable in it
// nor read a wildcard from it.
func hexOf(s string) string { return hex.EncodeToString([]byte(s)) }

func joinedExactKeys(m map[string]string) string {
	keys := make([]string, 0, len(m))
	for k := range m {
		keys = append(keys, hex.EncodeToString([]byte(k)))
	}

	sort.Strings(keys)

	return strings.Join(keys, encCtxKeysSeparator)
}

func joinedContextKeys(m map[string]string) string {
	keys := make([]string, 0, len(m))
	for k := range m {
		keys = append(keys, strings.ToLower(k))
	}

	sort.Strings(keys)

	return strings.Join(keys, encCtxKeysSeparator)
}

// MayHaveConditionKeys is the allocation-free gate that keeps non-KMS requests off the extraction path.
func (h *Handler) MayHaveConditionKeys(r *http.Request) bool {
	return strings.HasPrefix(r.Header.Get("X-Amz-Target"), "TrentService.")
}

// IAMConditionKeys exposes the request's EncryptionContext as kms:EncryptionContext:<key> condition
// keys (and the sorted key list as kms:EncryptionContextKeys) for IAM policy and grant evaluation.
// CreateGrant also exposes its Operations as kms:GrantOperations and its constraint context as the
// same encryption-context keys, so a grant that authorizes CreateGrant can bound the child grant.
func (h *Handler) IAMConditionKeys(r *http.Request) map[string]string {
	if !h.MayHaveConditionKeys(r) || r.Body == nil {
		return nil
	}

	switch r.Header.Get("X-Amz-Target") {
	case targetCreateGrant:
		var req createGrantBody
		if !readIAMBody(r, &req) {
			return nil
		}

		return grantRequestKeys(&req)
	case targetReEncrypt:
		return nil
	default:
		var req contextBody
		if !readIAMBody(r, &req) {
			return nil
		}

		return contextKeys(req.EncryptionContext)
	}
}

// Each body type holds only what its target's handler also reads, so a field the handler ignores can
// never fail the IAM-side parse. A parse failure leaves the keys absent, which the grant statements
// treat as a deny (Null check on kms:grantoperations, StringEquals on the exact context keys).
type contextBody struct {
	EncryptionContext map[string]string `json:"EncryptionContext"`
}

type createGrantBody struct {
	Constraints *GrantConstraints `json:"Constraints"`
	Operations  []string          `json:"Operations"`
}

type reEncryptBody struct {
	SourceEncryptionContext      map[string]string `json:"SourceEncryptionContext"`
	DestinationEncryptionContext map[string]string `json:"DestinationEncryptionContext"`
	SourceKeyID                  string            `json:"SourceKeyId"`
	DestinationKeyID             string            `json:"DestinationKeyId"`
	CiphertextBlob               []byte            `json:"CiphertextBlob"`
}

// readIAMBody parses the request body into req and leaves the body readable for the handler.
func readIAMBody[T any](r *http.Request, req *T) bool {
	head, err := io.ReadAll(io.LimitReader(r.Body, grantConditionBodyLimit))
	r.Body = struct {
		io.Reader
		io.Closer
	}{io.MultiReader(bytes.NewReader(head), r.Body), r.Body}

	return err == nil && json.Unmarshal(head, req, jsonx.V1()) == nil
}

func contextKeys(ec map[string]string) map[string]string {
	keys := make(map[string]string, len(ec)+1)
	for k, v := range ec {
		keys[encCtxKeyPrefix+strings.ToLower(k)] = v
	}

	keys[encCtxKeysKey] = joinedContextKeys(ec)

	for k, v := range ec {
		keys[exactCtxPrefix+hexOf(k)] = hexOf(v)
	}

	keys[exactCtxKeysKey] = joinedExactKeys(ec)

	return keys
}

func grantRequestKeys(req *createGrantBody) map[string]string {
	var equals, subset map[string]string
	if req.Constraints != nil {
		equals, subset = req.Constraints.EncryptionContextEquals, req.Constraints.EncryptionContextSubset
	}

	keys := contextKeys(equals)
	for k, v := range subset {
		name := encCtxKeyPrefix + strings.ToLower(k)
		if _, pinned := keys[name]; !pinned {
			keys[name] = v
		}

		if _, pinned := equals[k]; !pinned {
			keys[exactCtxPrefix+hexOf(k)] = hexOf(v)
		}
	}

	ops := slices.Clone(req.Operations)
	sort.Strings(ops)
	keys[grantOperationsKey] = strings.Join(ops, encCtxKeysSeparator)

	return keys
}

// IAMRequestChecks splits ReEncrypt into kms:ReEncryptFrom on the source key and kms:ReEncryptTo on
// the destination, each with its own encryption context.
func (h *Handler) IAMRequestChecks(r *http.Request, account, region string) []iam.RequestScope {
	if r.Header.Get("X-Amz-Target") != targetReEncrypt || r.Body == nil {
		return nil
	}

	var req reEncryptBody
	if !readIAMBody(r, &req) {
		return nil
	}

	source := req.SourceKeyID
	if source == "" && len(req.CiphertextBlob) >= keyIDPrefixLen {
		source = strings.TrimRight(string(req.CiphertextBlob[:keyIDPrefixLen]), "\x00")
	}

	if source == "" || req.DestinationKeyID == "" {
		return nil
	}

	return []iam.RequestScope{
		{
			Action: "kms:ReEncryptFrom", ResourceARN: iam.KMSKeyARN(source, region, account),
			Extra: contextKeys(req.SourceEncryptionContext),
		},
		{
			Action: "kms:ReEncryptTo", ResourceARN: iam.KMSKeyARN(req.DestinationKeyID, region, account),
			Extra: contextKeys(req.DestinationEncryptionContext),
		},
	}
}
