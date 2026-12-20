package integration_test

import (
	"bytes"
	"encoding/json/v2"
	"net/http"
	"strings"
	"testing"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	entsdk "github.com/aws/aws-sdk-go-v2/service/marketplaceentitlementservice"
	enttypes "github.com/aws/aws-sdk-go-v2/service/marketplaceentitlementservice/types"
	mmsdk "github.com/aws/aws-sdk-go-v2/service/marketplacemetering"
	mmtypes "github.com/aws/aws-sdk-go-v2/service/marketplacemetering/types"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func marketplaceSeed(t *testing.T, resource, body string) []byte {
	t.Helper()

	req, err := http.NewRequestWithContext(t.Context(), http.MethodPost,
		endpoint+"/_gopherstack/marketplace/"+resource, bytes.NewBufferString(body))
	require.NoError(t, err)

	resp, err := noKeepAliveClient().Do(req)
	require.NoError(t, err)

	defer func() { _ = resp.Body.Close() }()

	require.Equal(t, http.StatusOK, resp.StatusCode)

	var buf bytes.Buffer

	_, err = buf.ReadFrom(resp.Body)
	require.NoError(t, err)

	return buf.Bytes()
}

func TestIntegration_Marketplace_MeterUsage(t *testing.T) {
	t.Parallel()
	dumpContainerLogsOnFailure(t)

	client := mmsdk.NewFromConfig(newSDKConfig(t), func(o *mmsdk.Options) { o.BaseEndpoint = aws.String(endpoint) })
	ctx := t.Context()

	ts := time.Now().Truncate(time.Hour)

	in := func() *mmsdk.MeterUsageInput {
		return &mmsdk.MeterUsageInput{
			ProductCode:            aws.String("it-meter-product"),
			Timestamp:              aws.Time(ts),
			UsageDimension:         aws.String("Users"),
			UsageQuantityAsDecimal: aws.String("3"),
			ClientToken:            aws.String("it-token"),
			DryRun:                 aws.Bool(false),
		}
	}

	out, err := client.MeterUsage(ctx, in())
	require.NoError(t, err)
	assert.NotEmpty(t, aws.ToString(out.MeteringRecordId))

	again, err := client.MeterUsage(ctx, in())
	require.NoError(t, err)
	assert.Equal(t, aws.ToString(out.MeteringRecordId), aws.ToString(again.MeteringRecordId))

	old := in()
	old.ClientToken = aws.String("it-token-2")
	old.Timestamp = aws.Time(time.Now().Add(-8 * time.Hour))
	_, err = client.MeterUsage(ctx, old)
	assert.Equal(t, "TimestampOutOfBoundsException", awsErrorCode(err))

	batch, err := client.BatchMeterUsage(ctx, &mmsdk.BatchMeterUsageInput{
		ProductCode: aws.String("it-meter-product"),
		UsageRecords: []mmtypes.UsageRecord{{
			CustomerIdentifier: aws.String("cust-it"), Dimension: aws.String("Users"),
			Timestamp: aws.Time(time.Now()), Quantity: aws.Int32(1),
		}},
	})
	require.NoError(t, err)
	assert.Len(t, batch.Results, 1)
}

func TestIntegration_Marketplace_ResolveCustomerEntitlements(t *testing.T) {
	t.Parallel()
	dumpContainerLogsOnFailure(t)

	cfg := newSDKConfig(t)
	meter := mmsdk.NewFromConfig(cfg, func(o *mmsdk.Options) { o.BaseEndpoint = aws.String(endpoint) })
	ents := entsdk.NewFromConfig(cfg, func(o *entsdk.Options) { o.BaseEndpoint = aws.String(endpoint) })
	ctx := t.Context()
	product := "it-saas-product"

	marketplaceSeed(t, "products", `{"code":"`+product+`","dimensions":[`+
		`{"name":"Seats","value":{"IntegerValue":10}},{"name":"Tier","value":{"StringValue":"gold"}}]}`)

	tok := marketplaceSeed(t, "registration-tokens", `{"productCode":"`+product+`","accountId":"123456789012"}`)

	var parsed struct {
		RegistrationToken string `json:"registrationToken"`
	}

	require.NoError(t, json.Unmarshal(tok, &parsed))

	got, err := meter.ResolveCustomer(
		ctx,
		&mmsdk.ResolveCustomerInput{RegistrationToken: aws.String(parsed.RegistrationToken)},
	)
	require.NoError(t, err)
	assert.Equal(t, product, aws.ToString(got.ProductCode))

	_, err = meter.ResolveCustomer(ctx, &mmsdk.ResolveCustomerInput{RegistrationToken: aws.String("bogus")})
	assert.NotEmpty(t, awsErrorCode(err))

	all, err := ents.GetEntitlements(ctx, &entsdk.GetEntitlementsInput{ProductCode: aws.String(product)})
	require.NoError(t, err)
	require.Len(t, all.Entitlements, 2)

	seats, err := ents.GetEntitlements(ctx, &entsdk.GetEntitlementsInput{
		ProductCode: aws.String(product),
		Filter:      map[string][]string{string(enttypes.GetEntitlementFilterNameDimension): {"Seats"}},
	})
	require.NoError(t, err)
	require.Len(t, seats.Entitlements, 1)
	assert.Equal(t, int32(10), aws.ToInt32(seats.Entitlements[0].Value.IntegerValue))

	none, err := ents.GetEntitlements(ctx, &entsdk.GetEntitlementsInput{ProductCode: aws.String("no-such-product")})
	require.NoError(t, err)
	assert.Empty(t, none.Entitlements)

	_, err = ents.GetEntitlements(ctx, &entsdk.GetEntitlementsInput{ProductCode: aws.String(strings.Repeat("p", 256))})
	assert.Equal(t, "InvalidParameterException", awsErrorCode(err))
}
