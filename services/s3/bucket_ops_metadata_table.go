package s3

import (
	"context"
	"encoding/xml"
	"net/http"

	"github.com/blackbirdworks/gopherstack/pkgs/httputils"
)

func (h *S3Handler) createBucketMetadataConfiguration(
	ctx context.Context,
	w http.ResponseWriter,
	r *http.Request,
	bucket string,
) {
	h.setOperation(ctx, "CreateBucketMetadataConfiguration")
	body, err := httputils.ReadBody(r)
	if err != nil {
		WriteError(ctx, w, r, err)

		return
	}
	if err = h.Backend.CreateBucketMetadataConfiguration(ctx, bucket, string(body)); err != nil {
		WriteError(ctx, w, r, err)

		return
	}
	w.WriteHeader(http.StatusOK)
}

func (h *S3Handler) getBucketMetadataConfiguration(
	ctx context.Context,
	w http.ResponseWriter,
	r *http.Request,
	bucket string,
) {
	h.setOperation(ctx, "GetBucketMetadataConfiguration")
	configXML, err := h.Backend.GetBucketMetadataConfiguration(ctx, bucket)
	if err != nil {
		WriteError(ctx, w, r, err)

		return
	}
	w.Header().Set("Content-Type", "application/xml")
	w.WriteHeader(http.StatusOK)
	_, _ = w.Write([]byte(configXML))
}

func (h *S3Handler) deleteBucketMetadataConfiguration(
	ctx context.Context,
	w http.ResponseWriter,
	r *http.Request,
	bucket string,
) {
	h.setOperation(ctx, "DeleteBucketMetadataConfiguration")
	if err := h.Backend.DeleteBucketMetadataConfiguration(ctx, bucket); err != nil {
		WriteError(ctx, w, r, err)

		return
	}
	w.WriteHeader(http.StatusNoContent)
}

func (h *S3Handler) createBucketMetadataTableConfiguration(
	ctx context.Context,
	w http.ResponseWriter,
	r *http.Request,
	bucket string,
) {
	h.setOperation(ctx, "CreateBucketMetadataTableConfiguration")
	body, err := httputils.ReadBody(r)
	if err != nil {
		WriteError(ctx, w, r, err)

		return
	}
	if err = h.Backend.CreateBucketMetadataTableConfiguration(ctx, bucket, string(body)); err != nil {
		WriteError(ctx, w, r, err)

		return
	}
	w.WriteHeader(http.StatusOK)
}

// metadataTableConfigXML parses the raw request body CreateBucketMetadataTableConfiguration
// stored verbatim, matching the real request shape (api_op_CreateBucketMetadataTableConfiguration.go:
// MetadataTableConfiguration.S3TablesDestination{TableBucketArn,TableName}).
type metadataTableConfigXML struct {
	XMLName             xml.Name `xml:"MetadataTableConfiguration"`
	S3TablesDestination struct {
		TableBucketArn string `xml:"TableBucketArn"`
		TableName      string `xml:"TableName"`
	} `xml:"S3TablesDestination"`
}

// getBucketMetadataTableConfigurationResponse mirrors the real response root
// (types.GetBucketMetadataTableConfigurationResult, s3@v1.111.0 types/types.go) --
// nested under MetadataTableConfigurationResult.S3TablesDestinationResult, with
// a required Status sibling. TableNamespace is always "aws_s3_metadata" per
// S3TablesDestinationResult's own doc comment.
type getBucketMetadataTableConfigurationResponse struct {
	XMLName xml.Name `xml:"GetBucketMetadataTableConfigurationResult"`
	Xmlns   string   `xml:"xmlns,attr"`
	Result  struct {
		S3TablesDestinationResult struct {
			TableArn       string `xml:"TableArn"`
			TableBucketArn string `xml:"TableBucketArn"`
			TableName      string `xml:"TableName"`
			TableNamespace string `xml:"TableNamespace"`
		} `xml:"S3TablesDestinationResult"`
	} `xml:"MetadataTableConfigurationResult"`
	Status string `xml:"Status"`
}

// metadataTableConfiguration reads the configuration and its table ARN from one snapshot when the backend can.
func (h *S3Handler) metadataTableConfiguration(ctx context.Context, bucket string) (string, string, error) {
	if p, ok := h.Backend.(interface {
		MetadataTableConfiguration(ctx context.Context, bucket string) (string, string, error)
	}); ok {
		return p.MetadataTableConfiguration(ctx, bucket)
	}

	configXML, err := h.Backend.GetBucketMetadataTableConfiguration(ctx, bucket)

	return configXML, "", err
}

func (h *S3Handler) getBucketMetadataTableConfiguration(
	ctx context.Context,
	w http.ResponseWriter,
	r *http.Request,
	bucket string,
) {
	h.setOperation(ctx, "GetBucketMetadataTableConfiguration")
	configXML, tableARN, err := h.metadataTableConfiguration(ctx, bucket)
	if err != nil {
		WriteError(ctx, w, r, err)

		return
	}

	var stored metadataTableConfigXML
	if unmarshalErr := xml.Unmarshal([]byte(configXML), &stored); unmarshalErr != nil {
		WriteError(ctx, w, r, ErrMalformedXML)

		return
	}

	resp := getBucketMetadataTableConfigurationResponse{Xmlns: xmlNamespaceS3, Status: "ACTIVE"}
	resp.Result.S3TablesDestinationResult.TableBucketArn = stored.S3TablesDestination.TableBucketArn
	resp.Result.S3TablesDestinationResult.TableName = stored.S3TablesDestination.TableName
	resp.Result.S3TablesDestinationResult.TableNamespace = "aws_s3_metadata"
	resp.Result.S3TablesDestinationResult.TableArn = stored.S3TablesDestination.TableBucketArn +
		"/table/aws_s3_metadata/" + stored.S3TablesDestination.TableName

	if tableARN != "" {
		resp.Result.S3TablesDestinationResult.TableArn = tableARN
	}

	httputils.WriteXML(ctx, w, http.StatusOK, resp)
}

func (h *S3Handler) deleteBucketMetadataTableConfiguration(
	ctx context.Context,
	w http.ResponseWriter,
	r *http.Request,
	bucket string,
) {
	h.setOperation(ctx, "DeleteBucketMetadataTableConfiguration")
	if err := h.Backend.DeleteBucketMetadataTableConfiguration(ctx, bucket); err != nil {
		WriteError(ctx, w, r, err)

		return
	}
	w.WriteHeader(http.StatusNoContent)
}

// handleUpdateBucketMetadataInventoryTableConfig handles PUT /{bucket}?metadataInventoryTable
// (s3@v1.106.5 serializers.go: awsRestxml_serializeOpUpdateBucketMetadataInventoryTableConfiguration).
// Persists the inventory table configuration so it survives round-trips, matching real S3 behaviour.
func (h *S3Handler) handleUpdateBucketMetadataInventoryTableConfig(
	ctx context.Context,
	w http.ResponseWriter,
	r *http.Request,
) {
	h.setOperation(ctx, "UpdateBucketMetadataInventoryTableConfiguration")

	bucket, _, ok := h.resolveBucketAndKey(ctx, w, r)
	if !ok {
		return
	}
	if bucket == "" {
		WriteError(ctx, w, r, ErrNoSuchBucket)

		return
	}

	body, _ := httputils.ReadBody(r)

	if err := h.Backend.UpdateBucketMetadataInventoryTableConfig(ctx, bucket, string(body)); err != nil {
		WriteError(ctx, w, r, err)

		return
	}

	w.WriteHeader(http.StatusOK)
}

// handleUpdateBucketMetadataAnnotationTableConfig handles PUT /{bucket}?metadataAnnotationTable
// (s3@v1.106.5 serializers.go: awsRestxml_serializeOpUpdateBucketMetadataAnnotationTableConfiguration).
// Persists the annotation table configuration so it survives round-trips, matching real S3 behaviour.
func (h *S3Handler) handleUpdateBucketMetadataAnnotationTableConfig(
	ctx context.Context,
	w http.ResponseWriter,
	r *http.Request,
) {
	h.setOperation(ctx, "UpdateBucketMetadataAnnotationTableConfiguration")

	bucket, _, ok := h.resolveBucketAndKey(ctx, w, r)
	if !ok {
		return
	}
	if bucket == "" {
		WriteError(ctx, w, r, ErrNoSuchBucket)

		return
	}

	body, _ := httputils.ReadBody(r)

	if err := h.Backend.UpdateBucketMetadataAnnotationTableConfig(ctx, bucket, string(body)); err != nil {
		WriteError(ctx, w, r, err)

		return
	}

	w.WriteHeader(http.StatusOK)
}

// handleUpdateBucketMetadataJournalTableConfig handles PUT /{bucket}?metadataJournalTable
// (s3@v1.106.5 serializers.go: awsRestxml_serializeOpUpdateBucketMetadataJournalTableConfiguration).
// Persists the journal table configuration so it survives round-trips, matching real S3 behaviour.
func (h *S3Handler) handleUpdateBucketMetadataJournalTableConfig(
	ctx context.Context,
	w http.ResponseWriter,
	r *http.Request,
) {
	h.setOperation(ctx, "UpdateBucketMetadataJournalTableConfiguration")

	bucket, _, ok := h.resolveBucketAndKey(ctx, w, r)
	if !ok {
		return
	}
	if bucket == "" {
		WriteError(ctx, w, r, ErrNoSuchBucket)

		return
	}

	body, _ := httputils.ReadBody(r)

	if err := h.Backend.UpdateBucketMetadataJournalTableConfig(ctx, bucket, string(body)); err != nil {
		WriteError(ctx, w, r, err)

		return
	}

	w.WriteHeader(http.StatusOK)
}
