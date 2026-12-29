package lambdaweb

import (
	"net/http"
	"strings"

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

type iamRequest struct {
	RevisionConfig *revisionConfigDTO `json:"revisionConfig,omitempty"`
	BuildConfig    *buildConfigDTO    `json:"buildConfig,omitempty"`
	ServiceConfig  *serviceConfigDTO  `json:"serviceConfig,omitempty"`
	FunctionName   string             `json:"functionName"`
	KmsKeyArn      string             `json:"kmsKeyArn,omitempty"`
}

// revision folds the create-function and create-revision request shapes into one revision configuration.
func (q *iamRequest) revision() *revisionConfigDTO {
	if q.RevisionConfig != nil {
		return q.RevisionConfig
	}

	if q.BuildConfig == nil && q.ServiceConfig == nil && q.KmsKeyArn == "" {
		return nil
	}

	return &revisionConfigDTO{BuildConfig: q.BuildConfig, ServiceConfig: q.ServiceConfig, KmsKeyArn: q.KmsKeyArn}
}

// IAMResourceARN returns the web function, revision or endpoint ARN a request addresses, or "" when it names none.
func (h *Handler) IAMResourceARN(r *http.Request, account, region string) string {
	if IsEndpointHost(r.Host) {
		if res, ok := h.Backend.(endpointResolver); ok {
			return res.EndpointARN(r.Host)
		}

		return ""
	}

	t := parseRequest(r.Method, effectivePath(r))

	switch t.op {
	case "", opListWebFunctions, opGetWebAccountSettings:
		return ""
	case opCreateWebFunction:
		return functionARN(region, account, h.bodyOf(r).FunctionName)
	case opTagResource, opUntagResource, opListTags, opPutResourcePolicy, opGetResourcePolicy, opDeleteResourcePolicy:
		return t.resource
	}

	fn := t.function
	if strings.HasPrefix(fn, "arn:") {
		return fn
	}

	switch t.op {
	case opGetWebFunctionRevision, opDeleteWebFunctionRevision:
		return childARN(region, account, fn, resRevision, t.child)
	case opGetWebFunctionEndpoint, opUpdateWebFunctionEndpoint, opDeleteWebFunctionEndpoint:
		return childARN(region, account, fn, resEndpoint, t.child)
	}

	return functionARN(region, account, fn)
}

func childARN(region, account, fn, kind, child string) string {
	if strings.HasPrefix(child, "arn:") {
		return child
	}

	return arn.Build(serviceName, region, account, resFunction+"/"+fn+"/"+kind+"/"+child)
}

func (h *Handler) bodyOf(r *http.Request) iamRequest {
	var q iamRequest

	body, err := httputils.ReadBody(r)
	if err == nil {
		_ = decode(body, &q)
	}

	return q
}

// IAMDependentChecks returns the further permissions the caller of a create or read needs: pass the execution role
// and network connector, read the code object, and use the revision's KMS key.
func (h *Handler) IAMDependentChecks(r *http.Request, account, region string) []iamsvc.DependentCheck {
	if IsEndpointHost(r.Host) {
		return nil
	}

	t := parseRequest(r.Method, effectivePath(r))

	switch t.op {
	case opCreateWebFunction, opCreateWebFunctionRevision:
		q := h.bodyOf(r)
		rev := q.revision()
		if rev == nil {
			return nil
		}

		return revisionChecks(rev)
	case opGetWebFunctionRevision:
		if res, ok := h.Backend.(revisionKeyResolver); ok {
			if key := res.RevisionKeyARN(region, account, t.function, t.child); key != "" {
				return []iamsvc.DependentCheck{{Action: "kms:Decrypt", Resource: key}}
			}
		}
	}

	return nil
}

func revisionChecks(rev *revisionConfigDTO) []iamsvc.DependentCheck {
	var out []iamsvc.DependentCheck

	if sc := rev.ServiceConfig; sc != nil {
		if sc.ExecutionRoleArn != "" {
			out = append(out, iamsvc.DependentCheck{Action: "iam:PassRole", Resource: sc.ExecutionRoleArn})
		}

		if sc.EgressNetworkConnectorArn != "" {
			out = append(out, iamsvc.DependentCheck{
				Action: "lambda:PassNetworkConnector", Resource: sc.EgressNetworkConnectorArn,
			})
		}
	}

	if bc := rev.BuildConfig; bc != nil && bc.CodeConfig != nil && bc.CodeConfig.S3Object != nil {
		obj := arn.BuildS3(bc.CodeConfig.S3Object.Bucket + "/" + bc.CodeConfig.S3Object.Key)
		out = append(out,
			iamsvc.DependentCheck{Action: "s3:GetObject", Resource: obj},
			iamsvc.DependentCheck{Action: "s3:GetObjectVersion", Resource: obj})
	}

	if rev.KmsKeyArn != "" {
		out = append(out,
			iamsvc.DependentCheck{Action: "kms:DescribeKey", Resource: rev.KmsKeyArn},
			iamsvc.DependentCheck{Action: "kms:GenerateDataKey", Resource: rev.KmsKeyArn},
			iamsvc.DependentCheck{Action: "kms:Decrypt", Resource: rev.KmsKeyArn})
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

	id := ref
	if p, ok := parseWebARN(ref); ok && p.kind == resRevision {
		id = p.child
	}

	if rev, ok := b.revisions.Get(revisionKey(region, fn, id)); ok && len(rev.EnvCiphertext) > 0 {
		return rev.KmsKeyArn
	}

	return ""
}
