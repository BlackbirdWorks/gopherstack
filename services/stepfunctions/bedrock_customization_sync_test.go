package stepfunctions_test

import (
	"net/http"
	"sync/atomic"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/gopherstack/services/stepfunctions"
	"github.com/blackbirdworks/gopherstack/services/stepfunctions/asl"
)

func TestSDKIntegration_BedrockCustomizationJobSync(t *testing.T) {
	t.Parallel()

	const jobARN = "arn:aws:bedrock:us-east-1:123456789012:model-customization-job/abc"

	tests := []struct {
		name     string
		final    string
		pattern  string
		wantErr  string
		wantPoll int32
	}{
		{name: "completes", final: "Completed", pattern: "sync", wantPoll: 2},
		{name: "fails", final: "Failed", pattern: "sync", wantPoll: 2, wantErr: "States.TaskFailed"},
		{name: "no wait", final: "Completed", pattern: "", wantPoll: 0},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			var polls atomic.Int32

			h := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				w.Header().Set("Content-Type", "application/json")

				if r.Method == http.MethodPost {
					_, _ = w.Write([]byte(`{"jobArn":"` + jobARN + `"}`))

					return
				}

				status := "InProgress"
				if polls.Add(1) >= 2 {
					status = tt.final
				}

				_, _ = w.Write([]byte(`{"jobArn":"` + jobARN + `","jobName":"j","status":"` + status + `"}`))
			})

			svc := stepfunctions.NewSDKIntegration(h, "us-east-1")

			out, err := svc.SFNCallSDK(t.Context(), asl.SDKCall{
				Service: "bedrock", Action: "createModelCustomizationJob", Pattern: tt.pattern, Optimized: true,
				Region: "us-east-1", AccountID: "123456789012",
				Params: map[string]any{
					"JobName": "j", "CustomModelName": "m", "RoleArn": "arn:aws:iam::123456789012:role/r",
					"BaseModelIdentifier": "amazon.titan-text-lite-v1",
					"TrainingDataConfig":  map[string]any{"S3Uri": "s3://b/t.jsonl"},
					"OutputDataConfig":    map[string]any{"S3Uri": "s3://b/o/"},
				},
			})

			assert.Equal(t, tt.wantPoll, polls.Load())

			if tt.wantErr != "" {
				var fe *asl.FailError

				require.ErrorAs(t, err, &fe)
				assert.Equal(t, tt.wantErr, fe.ErrCode)
				assert.Contains(t, fe.Cause, "Failed")

				return
			}

			require.NoError(t, err)

			m, ok := out.(map[string]any)
			require.True(t, ok)

			if tt.pattern == "" {
				assert.Equal(t, jobARN, m["JobArn"])

				return
			}

			assert.Equal(t, tt.final, m["Status"])
		})
	}
}
