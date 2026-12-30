package app

import (
	"context"
	"strings"

	"github.com/labstack/echo/v5"

	"github.com/blackbirdworks/gopherstack/internal/wiring/common"
	"github.com/blackbirdworks/gopherstack/pkgs/awsmeta"
	"github.com/blackbirdworks/gopherstack/pkgs/service"
	bedrockbackend "github.com/blackbirdworks/gopherstack/services/bedrock"
	cwlogsbackend "github.com/blackbirdworks/gopherstack/services/cloudwatchlogs"
	ecrbackend "github.com/blackbirdworks/gopherstack/services/ecr"
	ebbackend "github.com/blackbirdworks/gopherstack/services/eventbridge"
	iambackend "github.com/blackbirdworks/gopherstack/services/iam"
	kmsbackend "github.com/blackbirdworks/gopherstack/services/kms"
	lambdabackend "github.com/blackbirdworks/gopherstack/services/lambda"
	lambdawebbackend "github.com/blackbirdworks/gopherstack/services/lambdaweb"
	s3backend "github.com/blackbirdworks/gopherstack/services/s3"
	secretsmanagerbackend "github.com/blackbirdworks/gopherstack/services/secretsmanager"
	signinbackend "github.com/blackbirdworks/gopherstack/services/signin"
	snsbackend "github.com/blackbirdworks/gopherstack/services/sns"
	sqsbackend "github.com/blackbirdworks/gopherstack/services/sqs"
	stsbackend "github.com/blackbirdworks/gopherstack/services/sts"
)

// findCloudTrailRecorder locates the live CloudTrail backend from the service
// list, so the registry can wire it as its global management-event recorder
// instead of constructing a second, disconnected CloudTrail backend.
func findCloudTrailRecorder(services []service.Registerable) service.CloudTrailRecorder {
	for _, svc := range services {
		if rec, ok := svc.(service.CloudTrailRecorder); ok {
			return rec
		}
	}

	return nil
}

// findIAMBackend locates the IAM EnforcementBackend from the service list.
func findIAMBackend(services []service.Registerable) iambackend.EnforcementBackend {
	for _, svc := range services {
		if h, ok := svc.(*iambackend.Handler); ok {
			if b, ok2 := h.Backend.(iambackend.EnforcementBackend); ok2 {
				return b
			}
		}
	}

	return nil
}

// buildActionExtractors collects ActionExtractor implementations from all registered
// services. Services that implement the iam.ActionExtractor interface are automatically
// included so their REST-API action mappings are used by the enforcement middleware.
func buildActionExtractors(services []service.Registerable) []iambackend.ActionExtractor {
	extractors := make([]iambackend.ActionExtractor, 0, len(services))

	for _, svc := range services {
		if ae, ok := svc.(iambackend.ActionExtractor); ok {
			extractors = append(extractors, ae)
		} else {
			extractors = append(extractors, iambackend.NewRegisterableActionExtractor(svc))
		}
	}

	return extractors
}

// extractStorageResourcePolicyProvider extracts a ResourcePolicyProvider adapter for storage/compute services.
func extractStorageResourcePolicyProvider(svc service.Registerable) iambackend.ResourcePolicyProvider {
	switch h := svc.(type) {
	case *s3backend.S3Handler:
		if b, ok := h.Backend.(s3PolicyBackend); ok {
			return &s3PolicyAdapter{backend: b}
		}
	case *sqsbackend.Handler:
		if b, ok := h.Backend.(sqsPolicyBackend); ok {
			return &sqsPolicyAdapter{backend: b}
		}
	case *iambackend.Handler:
		if b, ok := h.Backend.(iambackend.RoleGetter); ok {
			p := iambackend.RoleTrustPolicyProvider{Roles: b}
			if w, wok := h.Backend.(iambackend.WorkloadPolicyGetter); wok {
				p.Workloads = w
			}

			return p
		}
	}

	return nil
}

// extractSecureComputeResourcePolicyProvider adapts key, secret and function services.
func extractSecureComputeResourcePolicyProvider(svc service.Registerable) iambackend.ResourcePolicyProvider {
	switch h := svc.(type) {
	case *kmsbackend.Handler:
		if b, ok := h.Backend.(kmsPolicyBackend); ok {
			return &kmsPolicyAdapter{backend: b}
		}
	case *secretsmanagerbackend.Handler:
		if b, ok := h.Backend.(secretsManagerPolicyBackend); ok {
			return &secretsManagerPolicyAdapter{backend: b}
		}
	case *lambdabackend.Handler:
		if _, ok := h.Backend.(lambdaPolicyBackend); ok {
			return &lambdaPolicyAdapter{handler: h}
		}
	case *lambdawebbackend.Handler:
		if b, ok := h.Backend.(lambdaWebPolicyBackend); ok {
			return lambdaWebPolicyAdapter{backend: b}
		}
	}

	return nil
}

// extractExtendedResourcePolicyProvider extracts a ResourcePolicyProvider adapter for extended services.
func extractExtendedResourcePolicyProvider(svc service.Registerable) iambackend.ResourcePolicyProvider {
	switch h := svc.(type) {
	case *ecrbackend.Handler:
		if b, ok := h.Backend.(ecrPolicyBackend); ok {
			return &ecrPolicyAdapter{backend: b}
		}
	case *snsbackend.Handler:
		if b, ok := h.Backend.(snsPolicyBackend); ok {
			return &snsPolicyAdapter{backend: b}
		}
	case *ebbackend.Handler:
		if b, ok := h.Backend.(ebPolicyBackend); ok {
			return &ebPolicyAdapter{backend: b}
		}
	case *bedrockbackend.Handler:
		if h.Backend != nil {
			return &bedrockPolicyAdapter{backend: h.Backend}
		}
	case *cwlogsbackend.Handler:
		if b, ok := h.Backend.(logsPolicyBackend); ok {
			return &logsPolicyAdapter{backend: b}
		}
	}

	return nil
}

// extractResourcePolicyProvider extracts a ResourcePolicyProvider adapter for a service if supported.
func extractResourcePolicyProvider(svc service.Registerable) iambackend.ResourcePolicyProvider {
	if p := extractStorageResourcePolicyProvider(svc); p != nil {
		return p
	}

	if p := extractSecureComputeResourcePolicyProvider(svc); p != nil {
		return p
	}

	if p := extractAPIResourcePolicyProvider(svc); p != nil {
		return p
	}

	return extractExtendedResourcePolicyProvider(svc)
}

// buildResourcePolicyProviders builds a list of ResourcePolicyProvider adapters
// from the registered service backends that support resource-based policies.
func buildResourcePolicyProviders(
	services []service.Registerable,
) []iambackend.ResourcePolicyProvider {
	var providers []iambackend.ResourcePolicyProvider

	for _, svc := range services {
		if p := extractResourcePolicyProvider(svc); p != nil {
			providers = append(providers, p)
		}
	}

	return providers
}

// buildPrincipalResolvers collects PrincipalResolver implementations from registered service backends.
func buildPrincipalResolvers(services []service.Registerable) awsmeta.PrincipalResolverChain {
	var chain awsmeta.PrincipalResolverChain

	for _, svc := range services {
		switch h := svc.(type) {
		case *iambackend.Handler:
			if r, ok := h.Backend.(awsmeta.PrincipalResolver); ok {
				chain = append(chain, r)
			}
		case *stsbackend.Handler:
			if r, ok := h.Backend.(awsmeta.PrincipalResolver); ok {
				chain = append(chain, r)
			}
		case *signinbackend.Handler:
			chain = append(chain, h.Backend)
		}
	}

	return chain
}

// principalMiddleware populates the resolved caller Principal onto the request context.
// Account precedence: X-Amz-Account-Id header > resolved principal (STS session or
// IAM user key, any account) > 12-digit access key ID > default.
func principalMiddleware(resolvers awsmeta.PrincipalResolverChain) echo.MiddlewareFunc {
	return func(next echo.HandlerFunc) echo.HandlerFunc {
		return func(c *echo.Context) error {
			req := c.Request()
			ctx := req.Context()
			meta := awsmeta.Get(ctx)

			if meta != nil && meta.AccessKeyID != "" && meta.Principal == nil {
				if p, ok := resolvers.ResolvePrincipal(ctx, meta.AccessKeyID, meta.SecurityToken); ok && p != nil {
					meta.Principal = p

					if p.AccountID != "" && req.Header.Get(awsmeta.AccountHeader) == "" {
						meta.Account = p.AccountID
					}

					ctx = awsmeta.Set(ctx, meta)
					c.SetRequest(req.WithContext(ctx))
				}
			}

			return next(c)
		}
	}
}

// s3PolicyBackend is the minimal S3 backend interface needed for bucket policies.
type s3PolicyBackend interface {
	GetBucketPolicy(ctx context.Context, bucketName string) (string, error)
}

// sqsPolicyBackend is the minimal SQS backend interface needed for queue policies.
type sqsPolicyBackend interface {
	GetQueueAttributes(
		input *sqsbackend.GetQueueAttributesInput,
	) (*sqsbackend.GetQueueAttributesOutput, error)
}

// kmsPolicyBackend is the minimal KMS backend interface needed for key policies.
type kmsPolicyBackend interface {
	GetKeyPolicy(ctx context.Context, input *kmsbackend.GetKeyPolicyInput) (*kmsbackend.GetKeyPolicyOutput, error)
}

// secretsManagerPolicyBackend is the minimal Secrets Manager backend interface needed for resource policies.
type secretsManagerPolicyBackend interface {
	GetResourcePolicy(
		ctx context.Context,
		input *secretsmanagerbackend.GetResourcePolicyInput,
	) (*secretsmanagerbackend.GetResourcePolicyOutput, error)
}

// lambdaPolicyBackend is the minimal Lambda backend interface needed for function policies.
type lambdaPolicyBackend interface {
	GetPolicy(functionName, qualifier string) (*lambdabackend.GetPolicyOutput, error)
}

// ecrPolicyBackend is the minimal ECR backend interface needed for repository policies.
type ecrPolicyBackend interface {
	GetRepositoryPolicy(ctx context.Context, repositoryName string) (*ecrbackend.RepositoryPolicyResult, error)
}

// snsPolicyBackend is the minimal SNS backend interface needed for topic policies.
type snsPolicyBackend interface {
	GetTopicAttributes(topicArn string) (map[string]string, error)
}

// ebPolicyBackend is the minimal EventBridge backend interface needed for bus policies.
type ebPolicyBackend interface {
	DescribeEventBus(ctx context.Context, name string) (*ebbackend.EventBus, error)
}

// bedrockPolicyBackend is the minimal Bedrock backend interface needed for resource policies.
type bedrockPolicyBackend interface {
	GetResourcePolicy(resourceArn string) (*bedrockbackend.ResourcePolicy, error)
}

// s3PolicyAdapter wraps an S3 backend to implement ResourcePolicyProvider.
// It handles ARNs of the form arn:aws:s3:::bucket or arn:aws:s3:::bucket/key.
type s3PolicyAdapter struct {
	backend s3PolicyBackend
}

func (a *s3PolicyAdapter) GetResourcePolicy(
	ctx context.Context,
	resourceARN string,
) (string, error) {
	const prefix = "arn:aws:s3:::"
	if !strings.HasPrefix(resourceARN, prefix) {
		return "", nil
	}

	path := strings.TrimPrefix(resourceARN, prefix)
	bucketName, _, _ := strings.Cut(path, "/")

	if bucketName == "" {
		return "", nil
	}

	return a.backend.GetBucketPolicy(ctx, bucketName)
}

// sqsPolicyAdapter wraps a SQS backend to implement ResourcePolicyProvider.
// It handles ARNs of the form arn:aws:sqs:region:account:queue-name.
type sqsPolicyAdapter struct {
	backend sqsPolicyBackend
}

func (a *sqsPolicyAdapter) GetResourcePolicy(
	_ context.Context,
	resourceARN string,
) (string, error) {
	const prefix = "arn:aws:sqs:"
	if !strings.HasPrefix(resourceARN, prefix) {
		return "", nil
	}

	// arn:aws:sqs:region:account:queue-name → extract queue name (last segment)
	parts := strings.Split(resourceARN, ":")
	const arnParts = 6
	if len(parts) < arnParts {
		return "", nil
	}

	queueName := parts[len(parts)-1]
	if queueName == "" {
		return "", nil
	}

	accountID := parts[4]
	queueURL := "http://localhost/" + accountID + "/" + queueName

	out, err := a.backend.GetQueueAttributes(&sqsbackend.GetQueueAttributesInput{
		QueueURL:       queueURL,
		AttributeNames: []string{"Policy"},
		Region:         accountID + "@" + parts[3],
	})
	if err != nil {
		return "", err
	}

	return out.Attributes["Policy"], nil
}

// kmsPolicyAdapter wraps a KMS backend to implement ResourcePolicyProvider.
type kmsPolicyAdapter struct {
	backend kmsPolicyBackend
}

func (a *kmsPolicyAdapter) GetResourcePolicy(
	ctx context.Context,
	resourceARN string,
) (string, error) {
	const prefix = "arn:aws:kms:"
	if !strings.HasPrefix(resourceARN, prefix) {
		return "", nil
	}

	if g, ok := a.backend.(interface {
		KeyPolicyWithGrants(ctx context.Context, keyID string) (string, error)
	}); ok {
		return g.KeyPolicyWithGrants(ctx, resourceARN)
	}

	out, err := a.backend.GetKeyPolicy(ctx, &kmsbackend.GetKeyPolicyInput{KeyID: resourceARN})
	if err != nil {
		return "", err
	}

	return out.Policy, nil
}

// secretsManagerPolicyAdapter wraps a Secrets Manager backend to implement ResourcePolicyProvider.
type secretsManagerPolicyAdapter struct {
	backend secretsManagerPolicyBackend
}

func (a *secretsManagerPolicyAdapter) GetResourcePolicy(
	ctx context.Context,
	resourceARN string,
) (string, error) {
	const prefix = "arn:aws:secretsmanager:"
	if !strings.HasPrefix(resourceARN, prefix) {
		return "", nil
	}

	out, err := a.backend.GetResourcePolicy(
		ctx,
		&secretsmanagerbackend.GetResourcePolicyInput{SecretID: resourceARN},
	)
	if err != nil {
		return "", err
	}

	return out.ResourcePolicy, nil
}

// lambdaPolicyAdapter wraps a Lambda backend to implement ResourcePolicyProvider.
type lambdaPolicyAdapter struct {
	handler *lambdabackend.Handler
}

func (a *lambdaPolicyAdapter) GetResourcePolicy(
	_ context.Context,
	resourceARN string,
) (string, error) {
	const prefix = "arn:aws:lambda:"
	if !strings.HasPrefix(resourceARN, prefix) {
		return "", nil
	}

	const arnMinParts = 6

	parts := strings.SplitN(resourceARN, ":", arnMinParts)
	if len(parts) < arnMinParts {
		return "", nil
	}

	fnName, qualifier, _ := strings.Cut(strings.TrimPrefix(parts[5], "function:"), ":")
	if fnName == "" {
		return "", nil
	}

	bk, _ := a.handler.BackendFor(common.ARNRegion(resourceARN)).(lambdaPolicyBackend)
	if bk == nil {
		return "", nil
	}

	out, err := bk.GetPolicy(fnName, qualifier)
	if err != nil || out == nil || out.Policy == nil {
		return "", err
	}

	return *out.Policy, nil
}

// ecrPolicyAdapter wraps an ECR backend to implement ResourcePolicyProvider.
type ecrPolicyAdapter struct {
	backend ecrPolicyBackend
}

func (a *ecrPolicyAdapter) GetResourcePolicy(
	ctx context.Context,
	resourceARN string,
) (string, error) {
	const prefix = "arn:aws:ecr:"
	if !strings.HasPrefix(resourceARN, prefix) {
		return "", nil
	}

	parts := strings.Split(resourceARN, ":")
	const arnMinParts = 6
	if len(parts) < arnMinParts {
		return "", nil
	}

	repoName := strings.TrimPrefix(parts[5], "repository/")
	if repoName == "" {
		return "", nil
	}

	out, err := a.backend.GetRepositoryPolicy(ctx, repoName)
	if err != nil || out == nil {
		return "", err
	}

	return out.PolicyText, nil
}

// snsPolicyAdapter wraps a SNS backend to implement ResourcePolicyProvider.
type snsPolicyAdapter struct {
	backend snsPolicyBackend
}

func (a *snsPolicyAdapter) GetResourcePolicy(
	_ context.Context,
	resourceARN string,
) (string, error) {
	const prefix = "arn:aws:sns:"
	if !strings.HasPrefix(resourceARN, prefix) {
		return "", nil
	}

	attrs, err := a.backend.GetTopicAttributes(resourceARN)
	if err != nil {
		return "", err
	}

	return attrs["Policy"], nil
}

// ebPolicyAdapter wraps an EventBridge backend to implement ResourcePolicyProvider.
type ebPolicyAdapter struct {
	backend ebPolicyBackend
}

func (a *ebPolicyAdapter) GetResourcePolicy(
	ctx context.Context,
	resourceARN string,
) (string, error) {
	const prefix = "arn:aws:events:"
	if !strings.HasPrefix(resourceARN, prefix) {
		return "", nil
	}

	parts := strings.Split(resourceARN, ":")
	const arnMinParts = 6
	if len(parts) < arnMinParts {
		return "", nil
	}

	busName := strings.TrimPrefix(parts[5], "event-bus/")
	if busName == "" {
		busName = "default"
	}

	bus, err := a.backend.DescribeEventBus(ctx, busName)
	if err != nil || bus == nil {
		return "", err
	}

	return bus.Policy, nil
}

// bedrockPolicyAdapter wraps a Bedrock backend to implement ResourcePolicyProvider.
type bedrockPolicyAdapter struct {
	backend bedrockPolicyBackend
}

func (a *bedrockPolicyAdapter) GetResourcePolicy(
	_ context.Context,
	resourceARN string,
) (string, error) {
	const prefix = "arn:aws:bedrock:"
	if !strings.HasPrefix(resourceARN, prefix) {
		return "", nil
	}

	rp, err := a.backend.GetResourcePolicy(resourceARN)
	if err != nil || rp == nil {
		return "", err
	}

	return rp.PolicyDocument, nil
}
