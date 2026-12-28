package wiringtest

import (
	"context"
	"io"

	"github.com/aws/aws-sdk-go-v2/aws"
	s3sdk "github.com/aws/aws-sdk-go-v2/service/s3"
)

// S3Storer implements firehose.S3Storer so the test can observe that a
// record delivered through the SNS→Firehose path actually reached S3.
type S3Storer struct {
	Calls []S3PutCall
}

// S3PutCall records one PutObject call.
type S3PutCall struct {
	Bucket string
	Key    string
	Body   []byte
}

// PutObject records the call.
func (m *S3Storer) PutObject(
	_ context.Context,
	input *s3sdk.PutObjectInput,
) (*s3sdk.PutObjectOutput, error) {
	body, _ := io.ReadAll(input.Body)
	m.Calls = append(m.Calls, S3PutCall{
		Bucket: aws.ToString(input.Bucket),
		Key:    aws.ToString(input.Key),
		Body:   body,
	})

	return &s3sdk.PutObjectOutput{}, nil
}
