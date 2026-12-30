package kafka

import (
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"github.com/twmb/franz-go/pkg/kmsg"
)

func topicConfigAlterReq() kmsg.Request {
	r := kmsg.NewPtrAlterConfigsRequest()
	r.SetVersion(1)

	res := kmsg.NewAlterConfigsRequestResource()
	res.ResourceType, res.ResourceName = kmsg.ConfigResourceTypeTopic, "t1"
	r.Resources = append(r.Resources, res)

	return r
}

func topicConfigIncrementalReq() kmsg.Request {
	r := kmsg.NewPtrIncrementalAlterConfigsRequest()
	r.SetVersion(1)

	res := kmsg.NewIncrementalAlterConfigsRequestResource()
	res.ResourceType, res.ResourceName = kmsg.ConfigResourceTypeTopic, "t1"
	r.Resources = append(r.Resources, res)

	return r
}

func topicConfigDescribeReq() kmsg.Request {
	r := kmsg.NewPtrDescribeConfigsRequest()
	r.SetVersion(2)

	res := kmsg.NewDescribeConfigsRequestResource()
	res.ResourceType, res.ResourceName = kmsg.ConfigResourceTypeTopic, "t1"
	r.Resources = append(r.Resources, res)

	return r
}

func createPartitionsReq() kmsg.Request {
	r := kmsg.NewPtrCreatePartitionsRequest()
	r.SetVersion(1)

	t := kmsg.NewCreatePartitionsRequestTopic()
	t.Topic = "t1"
	r.Topics = append(r.Topics, t)

	return r
}

func describeGroupsReq() kmsg.Request {
	r := kmsg.NewPtrDescribeGroupsRequest()
	r.SetVersion(3)
	r.Groups = []string{"g1"}

	return r
}

func deleteGroupsReq() kmsg.Request {
	r := kmsg.NewPtrDeleteGroupsRequest()
	r.SetVersion(1)
	r.Groups = []string{"g1"}

	return r
}

func offsetFetchReq() kmsg.Request {
	r := kmsg.NewPtrOffsetFetchRequest()
	r.SetVersion(5)
	r.Group = "g1"

	return r
}

func endTxnReq() kmsg.Request {
	r := kmsg.NewPtrEndTxnRequest()
	r.SetVersion(1)
	r.TransactionalID = "tx1"

	return r
}

func describeClusterReq() kmsg.Request {
	r := kmsg.NewPtrDescribeClusterRequest()
	r.SetVersion(0)

	return r
}

func describeLogDirsReq() kmsg.Request {
	r := kmsg.NewPtrDescribeLogDirsRequest()
	r.SetVersion(3)

	return r
}

func TestGate_DeniedAdminRequestsGetProtocolErrors(t *testing.T) {
	t.Parallel()

	tests := []struct {
		req  kmsg.Request
		resp kmsg.Response
		name string
		code int16
	}{
		{name: "alter_configs", code: errCodeTopicAuth, req: topicConfigAlterReq(), resp: &kmsg.AlterConfigsResponse{}},
		{
			name: "incremental_alter_configs", code: errCodeTopicAuth, req: topicConfigIncrementalReq(),
			resp: &kmsg.IncrementalAlterConfigsResponse{},
		},
		{
			name: "describe_configs", code: errCodeTopicAuth, req: topicConfigDescribeReq(),
			resp: &kmsg.DescribeConfigsResponse{},
		},
		{
			name: "create_partitions", code: errCodeTopicAuth, req: createPartitionsReq(),
			resp: &kmsg.CreatePartitionsResponse{},
		},
		{
			name: "describe_groups",
			code: errCodeGroupAuth,
			req:  describeGroupsReq(),
			resp: &kmsg.DescribeGroupsResponse{},
		},
		{name: "delete_groups", code: errCodeGroupAuth, req: deleteGroupsReq(), resp: &kmsg.DeleteGroupsResponse{}},
		{name: "offset_fetch", code: errCodeGroupAuth, req: offsetFetchReq(), resp: &kmsg.OffsetFetchResponse{}},
		{name: "end_txn", code: errCodeTxnAuth, req: endTxnReq(), resp: &kmsg.EndTxnResponse{}},
		{
			name: "describe_cluster",
			code: errCodeClusterAuth,
			req:  describeClusterReq(),
			resp: &kmsg.DescribeClusterResponse{},
		},
		{
			name: "describe_log_dirs", code: errCodeClusterAuth, req: describeLogDirsReq(),
			resp: &kmsg.DescribeLogDirsResponse{},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			h := startGate(t, allowOnly())
			h.send(t, 7, tt.req)

			frame := h.recv(t)
			assert.Equal(t, uint32(7), corrOf(frame))

			resp := tt.resp
			resp.SetVersion(tt.req.GetVersion())

			off := 4
			if resp.IsFlexible() {
				off++
			}

			require.NoError(t, resp.ReadFrom(frame[off:]))
			assert.Equal(t, tt.code, adminErrorCode(resp))
		})
	}
}

func adminErrorCode(resp kmsg.Response) int16 {
	switch r := resp.(type) {
	case *kmsg.AlterConfigsResponse:
		return r.Resources[0].ErrorCode
	case *kmsg.IncrementalAlterConfigsResponse:
		return r.Resources[0].ErrorCode
	case *kmsg.DescribeConfigsResponse:
		return r.Resources[0].ErrorCode
	case *kmsg.CreatePartitionsResponse:
		return r.Topics[0].ErrorCode
	case *kmsg.DescribeGroupsResponse:
		return r.Groups[0].ErrorCode
	case *kmsg.DeleteGroupsResponse:
		return r.Groups[0].ErrorCode
	case *kmsg.OffsetFetchResponse:
		return r.ErrorCode
	case *kmsg.EndTxnResponse:
		return r.ErrorCode
	case *kmsg.DescribeClusterResponse:
		return r.ErrorCode
	case *kmsg.DescribeLogDirsResponse:
		return r.ErrorCode
	}

	return 0
}
