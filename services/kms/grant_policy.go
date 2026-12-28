package kms

import (
	"bytes"
	"context"
	"encoding/json/v2"
	"fmt"
	"io"
	"net/http"
	"sort"
	"strings"

	"github.com/blackbirdworks/gopherstack/pkgs/jsonx"
)

const (
	grantConditionBodyLimit = 1 << 20
	encCtxKeyPrefix         = "kms:encryptioncontext:"
	encCtxKeysKey           = "kms:encryptioncontextkeys"
	encCtxKeysSeparator     = ","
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
		if st := grantStatement(g); st != nil {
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

// grantStatement renders g for IAM principals only: the evaluator ignores Principal, so the grantee is
// pinned by an aws:PrincipalArn condition. Service-principal grants are not evaluated here because
// service-to-service calls never pass through the enforcement middleware.
func grantStatement(g *Grant) map[string]any {
	if g.GranteePrincipal == "" {
		return nil
	}

	actions := make([]string, 0, len(g.Operations))
	for _, op := range g.Operations {
		actions = append(actions, "kms:"+op)
	}

	cond := map[string]any{"ArnLike": map[string]any{"aws:PrincipalArn": granteeArnPatterns(g.GranteePrincipal)}}
	if eq := grantConditions(g.Constraints); len(eq) > 0 {
		cond["StringEquals"] = eq
	}

	return map[string]any{
		"Sid": "grant-" + g.GrantID, "Effect": "Allow", "Principal": map[string]any{"AWS": g.GranteePrincipal},
		"Action": actions, "Resource": "*", "Condition": cond,
	}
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

// grantConditions renders encryption-context constraints as StringEquals pairs; an
// EncryptionContextEquals constraint also pins the exact key set.
func grantConditions(c *GrantConstraints) map[string]any {
	if c == nil {
		return nil
	}

	cond := map[string]any{}

	for k, v := range c.EncryptionContextSubset {
		cond[encCtxKeyPrefix+strings.ToLower(k)] = v
	}

	for k, v := range c.EncryptionContextEquals {
		cond[encCtxKeyPrefix+strings.ToLower(k)] = v
	}

	if len(c.EncryptionContextEquals) > 0 {
		cond[encCtxKeysKey] = joinedContextKeys(c.EncryptionContextEquals)
	}

	return cond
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
func (h *Handler) IAMConditionKeys(r *http.Request) map[string]string {
	if !h.MayHaveConditionKeys(r) || r.Body == nil {
		return nil
	}

	head, err := io.ReadAll(io.LimitReader(r.Body, grantConditionBodyLimit))
	r.Body = struct {
		io.Reader
		io.Closer
	}{io.MultiReader(bytes.NewReader(head), r.Body), r.Body}

	if err != nil {
		return nil
	}

	var req struct {
		EncryptionContext map[string]string `json:"EncryptionContext"`
	}

	if json.Unmarshal(head, &req, jsonx.V1()) != nil {
		return nil
	}

	keys := make(map[string]string, len(req.EncryptionContext)+1)
	for k, v := range req.EncryptionContext {
		keys[encCtxKeyPrefix+strings.ToLower(k)] = v
	}

	keys[encCtxKeysKey] = joinedContextKeys(req.EncryptionContext)

	return keys
}
