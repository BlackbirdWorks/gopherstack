package s3

import (
	"context"
	"encoding/xml"
	"slices"
	"sort"
	"strings"
	"time"

	"github.com/blackbirdworks/gopherstack/pkgs/awsmeta"
	"github.com/blackbirdworks/gopherstack/pkgs/lockmetrics"
	"github.com/blackbirdworks/gopherstack/pkgs/page"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/s3"
	"github.com/aws/aws-sdk-go-v2/service/s3/types"
)

// buildOwnershipControlsXML synthesizes the OwnershipControls document that
// CreateBucket's ObjectOwnership header implies, matching the shape
// PutBucketOwnershipControls stores verbatim from a client-supplied body.
func buildOwnershipControlsXML(ownership string) string {
	cfg := OwnershipControls{
		Xmlns: xmlNamespaceS3,
		Rules: []OwnershipControlsRule{{ObjectOwnership: ownership}},
	}

	out, err := xml.Marshal(cfg)
	if err != nil {
		return ""
	}

	return string(out)
}

func (b *InMemoryBackend) CreateBucket(
	ctx context.Context,
	input *s3.CreateBucketInput,
) (*s3.CreateBucketOutput, error) {
	// Prefer the LocationConstraint from the input (set by the SDK for non-us-east-1
	// regions) over the region extracted from the context, so the bucket is stored
	// in the region the caller actually requested.
	region := getRegionFromS3Context(ctx, b.defaultRegion)
	if input.CreateBucketConfiguration != nil &&
		input.CreateBucketConfiguration.LocationConstraint != "" {
		region = string(input.CreateBucketConfiguration.LocationConstraint)
	}

	limit := b.bucketLimit(ctx, region)

	b.mu.Lock("CreateBucket")
	defer b.mu.Unlock()

	bucketName := *input.Bucket

	// Use b.buckets for O(1) global-uniqueness check. Since this is a
	// single-tenant mock, a pre-existing bucket is always owned by the
	// caller → return BucketAlreadyOwnedByYou (not BucketAlreadyExists).
	// Pending-delete buckets remain in the table and still block re-creation,
	// matching real S3 behaviour (you must wait for deletion to complete).
	if existing, ok := b.buckets.Get(bucketName); ok {
		if !b.recreateOwnedBucketLocked(ctx, existing, region) {
			return nil, ErrBucketAlreadyOwnedByYou
		}

		return &s3.CreateBucketOutput{Location: aws.String("/" + bucketName)}, nil
	}

	if limit.Reached(b.bucketCountLocked(awsmeta.Account(ctx))) {
		return nil, ErrTooManyBuckets
	}

	var tags []types.Tag
	if input.CreateBucketConfiguration != nil {
		tags = input.CreateBucketConfiguration.Tags
	}

	var ownershipControls string
	if input.ObjectOwnership != "" {
		ownershipControls = buildOwnershipControlsXML(string(input.ObjectOwnership))
	}

	// A directory bucket is identified by its --{azid}--x-s3 name suffix (the
	// only signal a real client's own bucket-naming convention leaves us);
	// CreateBucketConfiguration.Bucket.Type/Location (types.go:376,3072) are a
	// second, corroborating signal from the same request, read here so a
	// caller using them is never silently ignored.
	isDirectoryBucket := strings.HasSuffix(bucketName, "--x-s3")
	if input.CreateBucketConfiguration != nil && input.CreateBucketConfiguration.Bucket != nil {
		isDirectoryBucket = isDirectoryBucket ||
			input.CreateBucketConfiguration.Bucket.Type == types.BucketTypeDirectory
	}

	b.buckets.Put(&StoredBucket{
		Name:         bucketName,
		Region:       region,
		CreationDate: time.Now().UTC(),
		Objects:      make(map[string]*StoredObject),
		Tags:         tags,
		// Versioning is intentionally not set: new buckets have never had versioning
		// configured, which AWS represents as an empty VersioningConfiguration element.
		mu:                        lockmetrics.New("s3.bucket." + bucketName),
		AnalyticsConfigs:          make(map[string]string),
		IntelligentTieringConfigs: make(map[string]string),
		InventoryConfigs:          make(map[string]string),
		MetricsConfigs:            make(map[string]string),
		// S3 Express directory buckets use the naming convention {name}--{az-id}--x-s3.
		// Detect this at creation time so ListBuckets and ListDirectoryBuckets can
		// correctly partition general-purpose vs. directory buckets.
		IsDirectoryBucket:       isDirectoryBucket,
		ObjectLockEnabled:       aws.ToBool(input.ObjectLockEnabledForBucket),
		Versioning:              initialVersioning(aws.ToBool(input.ObjectLockEnabledForBucket)),
		OwnershipControlsConfig: ownershipControls,
		OwnerAccountID:          awsmeta.Account(ctx),
	})

	return &s3.CreateBucketOutput{
		Location: aws.String("/" + bucketName),
	}, nil
}

// recreateOwnedBucketLocked implements the us-east-1 legacy behaviour where
// re-creating an owned bucket succeeds and resets its ACL. Reports false when
// the 409 applies instead.
func (b *InMemoryBackend) recreateOwnedBucketLocked(
	ctx context.Context,
	existing *StoredBucket,
	region string,
) bool {
	if region != defaultRegionName || existing.Region != defaultRegionName || existing.DeletePending {
		return false
	}

	if owner := existing.OwnerAccountID; owner != "" && owner != awsmeta.Account(ctx) {
		return false
	}

	existing.mu.Lock("CreateBucket")
	existing.ACL = ""
	existing.mu.Unlock()

	return true
}

func initialVersioning(objectLock bool) types.BucketVersioningStatus {
	if objectLock {
		return types.BucketVersioningStatusEnabled
	}

	return ""
}

func (b *InMemoryBackend) DeleteBucket(
	ctx context.Context,
	input *s3.DeleteBucketInput,
) (*s3.DeleteBucketOutput, error) {
	out, pending, err := b.markBucketDeleted(input)
	if err != nil {
		return nil, err
	}

	if pending != nil {
		if err = b.releasePendingMetadata(ctx, pending); err != nil {
			return nil, err
		}
	}

	return out, nil
}

// markBucketDeleted flags the bucket for removal; pending is the bucket instance whose metadata tables still
// need releasing, so a retry or the janitor finishes the same cleanup.
func (b *InMemoryBackend) markBucketDeleted(
	input *s3.DeleteBucketInput,
) (*s3.DeleteBucketOutput, *StoredBucket, error) {
	bucketName := *input.Bucket

	b.mu.Lock("DeleteBucket")
	defer b.mu.Unlock()

	// Use b.buckets for O(1) lookup. Pending buckets remain in the table so
	// that idempotent deletes can be detected without a region scan.
	bucket, ok := b.buckets.Get(bucketName)
	if !ok {
		return nil, nil, ErrNoSuchBucket
	}

	// If already pending deletion, return success (idempotent).
	if bucket.DeletePending {
		bucket.mu.RLock("DeleteBucket")
		retry := bucket.MetadataReleasePending
		bucket.mu.RUnlock()

		if retry {
			return &s3.DeleteBucketOutput{}, bucket, nil
		}

		return &s3.DeleteBucketOutput{}, nil, nil
	}

	// Real S3 refuses to delete a bucket that still has content: any object,
	// object version, or delete marker (409 BucketNotEmpty) — the caller must
	// empty the bucket first. b.mu is held exclusively for the whole check, so
	// no concurrent PutObject/CompleteMultipartUpload/etc. that has already
	// passed its own b.mu lookup can race in a new object between the check
	// and marking the bucket pending.
	bucket.mu.RLock("DeleteBucket")
	hasObjects := len(bucket.Objects) > 0
	bucket.mu.RUnlock()

	if hasObjects {
		return nil, nil, ErrBucketNotEmpty
	}

	// In-progress (incomplete) multipart uploads also block deletion in real
	// S3, even though they never appear in ListObjects/ListObjectsV2 — a
	// well-documented gotcha where DeleteBucket fails with BucketNotEmpty
	// despite the bucket looking empty until the uploads are aborted.
	if len(b.uploadsByBucket.Get(bucketName)) > 0 {
		return nil, nil, ErrBucketNotEmpty
	}

	// Mark bucket as pending — the Janitor will remove it (it is already
	// empty, so this completes on the next sweep tick without draining).
	bucket.DeletePending = true

	bucket.mu.Lock("DeleteBucket")
	defer bucket.mu.Unlock()

	if b.metadataTables != nil && (bucket.MetadataConfig != "" ||
		bucket.MetadataTableConfig != "" || len(bucket.MetadataStaleDestinations) > 0) {
		bucket.MetadataReleasePending = true

		return &s3.DeleteBucketOutput{}, bucket, nil
	}

	return &s3.DeleteBucketOutput{}, nil, nil
}

func (b *InMemoryBackend) HeadBucket(
	_ context.Context,
	input *s3.HeadBucketInput,
) (*s3.HeadBucketOutput, error) {
	b.mu.RLock("HeadBucket")
	defer b.mu.RUnlock()

	if _, err := b.getBucket(*input.Bucket); err != nil {
		return nil, err
	}

	return &s3.HeadBucketOutput{}, nil
}

// s3DefaultMaxBuckets is the real ListBuckets default page size when MaxBuckets is
// omitted (aws-sdk-go-v2/service/s3 api_op_ListBuckets.go doc comment: "default 10,000").
const s3DefaultMaxBuckets = 10000

func (b *InMemoryBackend) ListBuckets(
	_ context.Context,
	input *s3.ListBucketsInput,
) (*s3.ListBucketsOutput, error) {
	prefix := aws.ToString(input.Prefix)
	bucketRegion := aws.ToString(input.BucketRegion)

	// Snapshot bucket data under lock, release immediately.
	var buckets []types.Bucket
	func() {
		b.mu.RLock("ListBuckets")
		defer b.mu.RUnlock()

		all := b.buckets.All()
		buckets = make([]types.Bucket, 0, len(all))
		for _, bucket := range all {
			if bucket.DeletePending || bucket.IsDirectoryBucket {
				continue
			}
			if prefix != "" && !strings.HasPrefix(bucket.Name, prefix) {
				continue
			}
			if bucketRegion != "" && bucket.Region != bucketRegion {
				continue
			}
			buckets = append(buckets, types.Bucket{
				Name:         aws.String(bucket.Name),
				CreationDate: aws.Time(bucket.CreationDate),
				BucketRegion: aws.String(bucket.Region),
			})
		}
	}()

	// Sort outside the lock
	sort.Slice(buckets, func(i, j int) bool {
		return *buckets[i].Name < *buckets[j].Name
	})

	maxBuckets := int(aws.ToInt32(input.MaxBuckets))

	p := page.New(buckets, aws.ToString(input.ContinuationToken), maxBuckets, s3DefaultMaxBuckets)

	out := &s3.ListBucketsOutput{
		Buckets: p.Data,
		Owner: &types.Owner{
			DisplayName: aws.String("Gopherstack"),
			ID:          aws.String("placeholder-id"),
		},
	}
	if p.Next != "" {
		out.ContinuationToken = aws.String(p.Next)
	}

	if prefix != "" {
		out.Prefix = aws.String(prefix)
	}

	return out, nil
}

// ListDirectoryBuckets returns all S3 Express directory buckets (name suffix
// --x-s3) owned by the account, excluding general-purpose buckets. Matches
// AWS behaviour where ListBuckets and ListDirectoryBuckets partition the two
// bucket types into separate lists.
func (b *InMemoryBackend) ListDirectoryBuckets(_ context.Context) ([]types.Bucket, error) {
	buckets := make([]types.Bucket, 0)
	func() {
		b.mu.RLock("ListDirectoryBuckets")
		defer b.mu.RUnlock()

		for _, bucket := range b.buckets.All() {
			if bucket.DeletePending || !bucket.IsDirectoryBucket {
				continue
			}

			buckets = append(buckets, types.Bucket{
				Name:         aws.String(bucket.Name),
				CreationDate: aws.Time(bucket.CreationDate),
			})
		}
	}()

	sort.Slice(buckets, func(i, j int) bool {
		return *buckets[i].Name < *buckets[j].Name
	})

	return buckets, nil
}

// Regions returns all distinct regions that contain at least one active bucket.
func (b *InMemoryBackend) Regions() []string {
	b.mu.RLock("Regions")
	defer b.mu.RUnlock()

	seen := make(map[string]struct{})
	var regions []string

	for _, bucket := range b.buckets.All() {
		if bucket.DeletePending {
			continue
		}

		if _, ok := seen[bucket.Region]; ok {
			continue
		}

		seen[bucket.Region] = struct{}{}
		regions = append(regions, bucket.Region)
	}

	sort.Strings(regions)

	return regions
}

// BucketsByRegion returns a snapshot of all Bucket SDK objects in the given region.
// Returns all buckets (cross-region) if region is empty.
func (b *InMemoryBackend) BucketsByRegion(region string) []types.Bucket {
	b.mu.RLock("BucketsByRegion")
	defer b.mu.RUnlock()

	var buckets []types.Bucket

	for _, bucket := range b.buckets.All() {
		if region != "" && bucket.Region != region {
			continue
		}

		if bucket.DeletePending {
			continue
		}

		buckets = append(buckets, types.Bucket{
			Name:         aws.String(bucket.Name),
			CreationDate: aws.Time(bucket.CreationDate),
		})
	}

	sort.Slice(buckets, func(i, j int) bool {
		return *buckets[i].Name < *buckets[j].Name
	})

	return buckets
}

func (b *InMemoryBackend) GetBucketMetadata(
	_ context.Context,
	bucketName string,
) (string, string, []types.Tag, error) {
	var bucket *StoredBucket
	var err error
	func() {
		b.mu.RLock("GetBucketMetadata")
		defer b.mu.RUnlock()

		bucket, err = b.getBucket(bucketName)
	}()

	if err != nil {
		return "", "", nil, err
	}

	var region, lcXML string
	var tags []types.Tag
	func() {
		bucket.mu.RLock("GetBucketMetadata")
		defer bucket.mu.RUnlock()

		region = bucket.Region
		lcXML = bucket.LifecycleConfig
		tags = slices.Clone(bucket.Tags)
	}()

	return region, lcXML, tags, nil
}
