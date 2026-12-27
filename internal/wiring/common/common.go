// Package common holds leaf helpers shared by cross-service wiring code. It
// must not import internal/app or any services/* package.
package common

import (
	"context"
	"errors"
	"strings"

	"github.com/blackbirdworks/gopherstack/pkgs/apptrace"
	"github.com/blackbirdworks/gopherstack/pkgs/awsmeta"
	"github.com/blackbirdworks/gopherstack/pkgs/regionpeers"
	"github.com/blackbirdworks/gopherstack/pkgs/service"
)

// KeyMessageField is the JSON key used for human-readable messages in responses.
const KeyMessageField = "message"

// ARNFieldCount is the number of colon-delimited fields in an ARN.
const ARNFieldCount = 6

// TaggedARNEntry holds an ARN and its tag map for cross-service tagging helpers.
type TaggedARNEntry struct {
	Tags map[string]string
	ARN  string
}

// ServiceByName builds a lookup map from service Name() to the service instance.
func ServiceByName(services []service.Registerable) map[string]service.Registerable {
	m := make(map[string]service.Registerable, len(services))
	for _, svc := range services {
		m[svc.Name()] = svc
	}

	return m
}

// ARNRegion returns the region field of an ARN, or "" when s is not an ARN.
func ARNRegion(s string) string {
	parts := strings.SplitN(s, ":", ARNFieldCount)
	if len(parts) < ARNFieldCount || parts[0] != "arn" {
		return ""
	}

	return parts[3]
}

// IgnoreMissing returns nil when err matches any of the missing sentinels, else err.
func IgnoreMissing(err error, missing ...error) error {
	for _, m := range missing {
		if errors.Is(err, m) {
			return nil
		}
	}

	return err
}

// ARNServiceIs returns true if the ARN's service segment (the third colon-delimited field)
// matches the given service name exactly. This is more precise than a substring search since
// ARN format is "arn:aws:SERVICE:REGION:ACCOUNT:RESOURCE".
func ARNServiceIs(a, serviceName string) bool {
	// Fast path: ARN must start with "arn:aws:" (or "arn:aws-cn:", "arn:aws-us-gov:", etc.)
	// We split on ":" up to 3 parts to extract just the service field.
	start := strings.Index(a, ":")
	if start < 0 {
		return false
	}

	start++ // skip past first ":"

	next := strings.Index(a[start:], ":")
	if next < 0 {
		return false
	}

	start += next + 1 // skip past second ":"

	end := strings.Index(a[start:], ":")
	if end < 0 {
		return false
	}

	return a[start:start+end] == serviceName
}

// MapToTagSlice converts a tag map into a slice of a service's own Key/Value tag
// struct type via newTag, for services whose native TagResource takes []T rather than
// map[string]string. Shared by every wireTaggingXxx that needs this conversion so the
// conversion loop isn't duplicated per service (each service's tag struct is a
// distinct named type, so the loop itself can't be shared without this).
func MapToTagSlice[T any](tags map[string]string, newTag func(key, value string) T) []T {
	out := make([]T, 0, len(tags))
	for k, v := range tags {
		out = append(out, newTag(k, v))
	}

	return out
}

// ResourceTypeFromARN derives an AWS resource-type string (e.g. "ecs:cluster") from
// arn's own resource segment, for services whose flat ARN-keyed tag store spans more
// than one resource kind. By AWS's own ARN convention the resource segment is either
// "type/id" (e.g. "cluster/my-cluster") or "type:id" (e.g. "function:my-fn"); this
// takes the portion before the first "/" or ":" and prefixes it with service. Falls
// back to service alone when the ARN is malformed or its resource segment has no
// type/id separator (matching the constant-type case for a single-kind resource,
// e.g. SQS/SNS whose resource segment is the bare resource name).
func ResourceTypeFromARN(arn, service string) string {
	parts := strings.SplitN(arn, ":", ARNFieldCount)
	if len(parts) != ARNFieldCount {
		return service
	}

	resource := parts[ARNFieldCount-1]

	if idx := strings.IndexAny(resource, "/:"); idx >= 0 {
		return service + ":" + resource[:idx]
	}

	return service
}

// OriginRegion returns the region of the first ARN that names one, else the context region.
func OriginRegion(ctx context.Context, arns ...string) string {
	for _, a := range arns {
		if r := ARNRegion(a); r != "" {
			return r
		}
	}

	return awsmeta.Region(ctx)
}

// InRegion returns ctx carrying region; an empty region leaves ctx unchanged.
func InRegion(ctx context.Context, region string) context.Context {
	return awsmeta.WithRegion(ctx, region)
}

// RegionalBackend maps a region to its backend of type B via backendFor, falling back to home.
func RegionalBackend[B, I any](backendFor func(region string) I, home B) func(string) B {
	return func(region string) B {
		if bk, ok := regionpeers.Backend[B](backendFor, region); ok {
			return bk
		}

		return home
	}
}

// SQSQueueURL converts an SQS ARN to the queue URL form the SQS backend expects.
func SQSQueueURL(arn string) string {
	parts := strings.Split(arn, ":")
	const minARNParts = 6
	if len(parts) < minARNParts {
		return arn
	}

	return "http://local/" + parts[4] + "/" + parts[5]
}

// TraceSQSDelivery opens a child span for a delivery into an SQS queue; call the returned func with the error.
func TraceSQSDelivery(ctx context.Context, queueARN string) func(error) {
	_, span := apptrace.StartChild(ctx, apptrace.ChildInfo{
		Service: "sqs", Operation: "SendMessage", Resource: queueARN, Region: ARNRegion(queueARN),
	})

	return func(err error) {
		if err != nil {
			span.Finish("DeliveryFailed")

			return
		}

		span.Finish("")
	}
}
