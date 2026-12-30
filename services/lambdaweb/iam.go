package lambdaweb

import (
	"context"
	"net/http"
	"strings"

	"github.com/labstack/echo/v5"

	"github.com/blackbirdworks/gopherstack/pkgs/arn"
	"github.com/blackbirdworks/gopherstack/pkgs/httputils"
	iamsvc "github.com/blackbirdworks/gopherstack/services/iam"
)

// endpointResolver maps an endpoint domain to its ARN.
type endpointResolver interface {
	EndpointARN(host string) string
}

// EndpointARN returns the ARN of the endpoint a Host names, or "" when it names none.
func (b *InMemoryBackend) EndpointARN(host string) string {
	domain, ok := canonicalDomain(host)
	if !ok {
		return ""
	}

	b.mu.RLock("EndpointARN")
	defer b.mu.RUnlock()

	if e := b.findEndpointLocked(domain); e != nil {
		return e.ARN
	}

	return ""
}

func (h *Handler) requestRegion(r *http.Request) string {
	return httputils.ExtractRegionFromRequest(r, h.DefaultRegion)
}

// owner is the account that holds the web functions: the backend's, which is not the caller's.
func (h *Handler) owner(principal string) string {
	if h.AccountID != "" {
		return h.AccountID
	}

	return principal
}

// resolveFunction normalizes a function name or ARN to its Region, owning account and name, as the backend does.
func resolveFunction(ref, region, owner string) (string, string, string, bool) {
	if !strings.HasPrefix(ref, "arn:") {
		return region, owner, ref, true
	}

	p, ok := parseWebARN(ref)
	if !ok || p.kind != "" {
		return "", "", "", false
	}

	return p.region, p.account, p.function, true
}

// childID normalizes a revision or endpoint reference to its id or name.
func childID(ref, kind string) string {
	if p, ok := parseWebARN(ref); ok && p.kind == kind {
		return p.child
	}

	return ref
}

// IAMResourceARN returns the web function, revision or endpoint ARN a request addresses, or "" when it names none.
func (h *Handler) IAMResourceARN(r *http.Request, account, _ string) string {
	if IsEndpointHost(r.Host) {
		if res, ok := h.Backend.(endpointResolver); ok {
			return res.EndpointARN(r.Host)
		}

		return ""
	}

	region := h.requestRegion(r)
	t := parseRequest(r.Method, effectivePath(r))

	switch t.op {
	case "", opListWebFunctions, opGetWebAccountSettings:
		return ""
	case opCreateWebFunction:
		var q createFunctionRequest

		_ = decode(h.bodyBytes(r), &q)

		return functionARN(region, h.owner(account), q.FunctionName)
	case opTagResource, opUntagResource, opListTags, opPutResourcePolicy, opGetResourcePolicy, opDeleteResourcePolicy:
		return t.resource
	}

	fnRegion, fnAccount, fn, ok := resolveFunction(t.function, region, h.owner(account))
	if !ok {
		return t.function
	}

	switch t.op {
	case opGetWebFunctionRevision, opDeleteWebFunctionRevision:
		return arn.Build(
			serviceName,
			fnRegion,
			fnAccount,
			resFunction+"/"+fn+"/"+resRevision+"/"+childID(t.child, resRevision),
		)
	case opGetWebFunctionEndpoint, opUpdateWebFunctionEndpoint, opDeleteWebFunctionEndpoint:
		return arn.Build(
			serviceName,
			fnRegion,
			fnAccount,
			resFunction+"/"+fn+"/"+resEndpoint+"/"+childID(t.child, resEndpoint),
		)
	}

	return functionARN(fnRegion, fnAccount, fn)
}

func (h *Handler) bodyBytes(r *http.Request) []byte {
	body, err := httputils.ReadBody(r)
	if err != nil {
		return nil
	}

	return body
}

// revisionConfigOf parses the revision configuration of a create request with the DTO its handler decodes,
// reporting false when the body does not parse.
func (h *Handler) revisionConfigOf(r *http.Request, op string) (*revisionConfigDTO, bool) {
	body := h.bodyBytes(r)

	switch op {
	case opCreateWebFunction:
		var q createFunctionRequest
		if decode(body, &q) != nil {
			return nil, false
		}

		return q.RevisionConfig, true
	case opCreateWebFunctionRevision:
		var q createRevisionRequest
		if decode(body, &q) != nil {
			return nil, false
		}

		return &revisionConfigDTO{
			BuildConfig: q.BuildConfig, ServiceConfig: q.ServiceConfig, Description: q.Description,
			KmsKeyArn: q.KmsKeyArn,
		}, true
	}

	return nil, true
}

// IAMRequestChecks returns the authorizations a create or read needs beyond its own action: pass the execution
// role and network connector, read the code object, and use the revision's KMS key.
func (h *Handler) IAMRequestChecks(r *http.Request, account, _ string) []iamsvc.RequestScope {
	if IsEndpointHost(r.Host) {
		return nil
	}

	region := h.requestRegion(r)
	t := parseRequest(r.Method, effectivePath(r))

	var extra []iamsvc.RequestScope

	switch t.op {
	case opCreateWebFunction, opCreateWebFunctionRevision:
		rev, ok := h.revisionConfigOf(r, t.op)
		if !ok {
			return nil
		}

		if rev != nil {
			keyRegion := h.revisionKeyRegion(t, region, account)
			extra = revisionChecks(rev, h.canonicalKey(r.Context(), keyRegion))
		}
	case opGetWebFunctionRevision:
		fnRegion, fnAccount, fn, ok := resolveFunction(t.function, region, h.owner(account))
		if !ok {
			return nil
		}

		if res, found := h.Backend.(revisionKeyResolver); found {
			if key := res.RevisionKeyARN(fnRegion, fnAccount, fn, childID(t.child, resRevision)); key != "" {
				key = h.canonicalKey(r.Context(), fnRegion)(key)
				extra = []iamsvc.RequestScope{{Action: "kms:Decrypt", ResourceARN: key}}
			}
		}
	}

	if len(extra) == 0 {
		return nil
	}

	checks := make([]iamsvc.RequestScope, 0, len(extra)+1)
	checks = append(checks, iamsvc.RequestScope{ResourceARN: h.IAMResourceARN(r, account, region)})

	for _, ch := range extra {
		ch.Deny = denyAs(ch.Action, ch.ResourceARN)
		checks = append(checks, ch)
	}

	return checks
}

// revisionKeyRegion is the Region the revision's KMS key resolves in: the function's own for a new revision.
func (h *Handler) revisionKeyRegion(t target, region, account string) string {
	if t.op != opCreateWebFunctionRevision {
		return region
	}

	if fnRegion, _, _, ok := resolveFunction(t.function, region, h.owner(account)); ok {
		return fnRegion
	}

	return region
}

// denyAs answers a failed dependent check in the REST-JSON shape the Lambda Web SDK deserializes.
func denyAs(action, resource string) func(*echo.Context) error {
	return func(c *echo.Context) error {
		c.Response().Header().Set("X-Amzn-Errortype", "AccessDeniedException")

		return c.JSON(http.StatusForbidden, map[string]string{
			"message": "User is not authorized to perform: " + action + " on resource: " + resource,
		})
	}
}

type keyCanonicalizer interface {
	CanonicalKeyARN(ctx context.Context, region, ref string) string
}

// canonicalKey returns a function mapping a key reference to its canonical ARN, the identity when the backend
// cannot resolve keys.
func (h *Handler) canonicalKey(ctx context.Context, region string) func(string) string {
	res, ok := h.Backend.(keyCanonicalizer)
	if !ok {
		return func(ref string) string { return ref }
	}

	return func(ref string) string { return res.CanonicalKeyARN(ctx, region, ref) }
}

func revisionChecks(rev *revisionConfigDTO, canon func(string) string) []iamsvc.RequestScope {
	var out []iamsvc.RequestScope

	if sc := rev.ServiceConfig; sc != nil {
		if sc.ExecutionRoleArn != "" {
			out = append(out, iamsvc.RequestScope{
				Action: "iam:PassRole", ResourceARN: sc.ExecutionRoleArn,
				Extra: map[string]string{"iam:PassedToService": "lambda.amazonaws.com"},
			})
		}

		if sc.EgressNetworkConnectorArn != "" {
			out = append(out, iamsvc.RequestScope{
				Action: "lambda:PassNetworkConnector", ResourceARN: sc.EgressNetworkConnectorArn,
			})
		}
	}

	if bc := rev.BuildConfig; bc != nil && bc.CodeConfig != nil && bc.CodeConfig.S3Object != nil {
		obj := arn.BuildS3(bc.CodeConfig.S3Object.Bucket + "/" + bc.CodeConfig.S3Object.Key)
		out = append(out,
			iamsvc.RequestScope{Action: "s3:GetObject", ResourceARN: obj},
			iamsvc.RequestScope{Action: "s3:GetObjectVersion", ResourceARN: obj})
	}

	if rev.KmsKeyArn != "" {
		key := canon(rev.KmsKeyArn)
		out = append(out,
			iamsvc.RequestScope{Action: "kms:DescribeKey", ResourceARN: key},
			iamsvc.RequestScope{Action: "kms:GenerateDataKey", ResourceARN: key},
			iamsvc.RequestScope{Action: "kms:Decrypt", ResourceARN: key})
	}

	return out
}

type revisionKeyResolver interface {
	RevisionKeyARN(region, account, fn, ref string) string
}

// RevisionKeyARN returns the customer managed key protecting a revision's environment, or "" when there is none.
func (b *InMemoryBackend) RevisionKeyARN(region, _, fn, ref string) string {
	b.mu.RLock("RevisionKeyARN")
	defer b.mu.RUnlock()

	if rev, ok := b.revisions.Get(revisionKey(region, fn, childID(ref, resRevision))); ok &&
		len(rev.EnvCiphertext) > 0 {
		return rev.sealKeyARN()
	}

	return ""
}
