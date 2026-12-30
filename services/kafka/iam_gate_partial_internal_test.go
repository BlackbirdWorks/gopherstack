package kafka

import (
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"github.com/twmb/franz-go/pkg/kmsg"
)

type topicCode struct {
	topic string
	code  int16
}

// answerUpstream decodes each forwarded request and replies through answer, so a topic the gate wrongly
// forwards shows up in the client's response.
func (h *gateHarness) answerUpstream(answer func(kmsg.Request) kmsg.Response) {
	go func() {
		for {
			frame, err := readFrame(h.upstream)
			if err != nil {
				return
			}

			req := kmsg.RequestForKey(int16(frame[1]))
			req.SetVersion(int16(frame[3]))

			if readRequestBody(frame, req) != nil {
				return
			}

			resp := answer(req)
			resp.SetVersion(req.GetVersion())

			if writeFrame(h.upstream, responsePayload(corrOf(frame[4:]), resp)) != nil {
				return
			}
		}
	}()
}

func twoTopicProduce() kmsg.Request {
	r, _ := produceReq("a", 1).(*kmsg.ProduceRequest)
	b, _ := produceReq("b", 1).(*kmsg.ProduceRequest)
	r.Topics = append(r.Topics, b.Topics...)

	return r
}

func twoTopicFetch() kmsg.Request {
	r, _ := fetchReq("a").(*kmsg.FetchRequest)
	b, _ := fetchReq("b").(*kmsg.FetchRequest)
	r.Topics = append(r.Topics, b.Topics...)

	return r
}

func twoTopicCreate() kmsg.Request {
	r, _ := createTopicsReq("a").(*kmsg.CreateTopicsRequest)
	b, _ := createTopicsReq("b").(*kmsg.CreateTopicsRequest)
	r.Topics = append(r.Topics, b.Topics...)

	return r
}

func answerProduce(req kmsg.Request) kmsg.Response {
	r, _ := req.(*kmsg.ProduceRequest)
	resp, _ := r.ResponseKind().(*kmsg.ProduceResponse)

	for _, t := range r.Topics {
		rt := kmsg.NewProduceResponseTopic()
		rt.Topic = t.Topic
		rt.Partitions = append(rt.Partitions, kmsg.NewProduceResponseTopicPartition())
		resp.Topics = append(resp.Topics, rt)
	}

	return resp
}

func answerFetch(req kmsg.Request) kmsg.Response {
	r, _ := req.(*kmsg.FetchRequest)
	resp, _ := r.ResponseKind().(*kmsg.FetchResponse)

	for _, t := range r.Topics {
		rt := kmsg.NewFetchResponseTopic()
		rt.Topic = t.Topic
		rt.Partitions = append(rt.Partitions, kmsg.NewFetchResponseTopicPartition())
		resp.Topics = append(resp.Topics, rt)
	}

	return resp
}

func answerCreate(req kmsg.Request) kmsg.Response {
	r, _ := req.(*kmsg.CreateTopicsRequest)
	resp, _ := r.ResponseKind().(*kmsg.CreateTopicsResponse)

	for _, t := range r.Topics {
		rt := kmsg.NewCreateTopicsResponseTopic()
		rt.Topic = t.Topic
		resp.Topics = append(resp.Topics, rt)
	}

	return resp
}

func twoGroupDescribe() kmsg.Request {
	r := kmsg.NewPtrDescribeGroupsRequest()
	r.SetVersion(3)
	r.Groups = []string{"a", "b"}

	return r
}

func answerDescribeGroups(req kmsg.Request) kmsg.Response {
	r, _ := req.(*kmsg.DescribeGroupsRequest)
	resp, _ := r.ResponseKind().(*kmsg.DescribeGroupsResponse)

	for _, g := range r.Groups {
		rg := kmsg.NewDescribeGroupsResponseGroup()
		rg.Group = g
		resp.Groups = append(resp.Groups, rg)
	}

	return resp
}

func topicCodes(resp kmsg.Response) []topicCode {
	var out []topicCode

	switch r := resp.(type) {
	case *kmsg.ProduceResponse:
		for _, t := range r.Topics {
			out = append(out, topicCode{t.Topic, t.Partitions[0].ErrorCode})
		}
	case *kmsg.FetchResponse:
		for _, t := range r.Topics {
			out = append(out, topicCode{t.Topic, t.Partitions[0].ErrorCode})
		}
	case *kmsg.CreateTopicsResponse:
		for _, t := range r.Topics {
			out = append(out, topicCode{t.Topic, t.ErrorCode})
		}
	case *kmsg.DescribeGroupsResponse:
		for _, g := range r.Groups {
			out = append(out, topicCode{g.Group, g.ErrorCode})
		}
	}

	return out
}

func TestGate_PartiallyDeniedRequestsAreSplitPerTopic(t *testing.T) {
	t.Parallel()

	tests := []struct {
		req      kmsg.Request
		answer   func(kmsg.Request) kmsg.Response
		resp     kmsg.Response
		name     string
		grant    string
		denyCode int16
	}{
		{
			name: "produce", req: twoTopicProduce(), answer: answerProduce, resp: &kmsg.ProduceResponse{},
			grant: "kafka-cluster:WriteData|" + gateTopicARN("a"),
		},
		{
			name: "fetch", req: twoTopicFetch(), answer: answerFetch, resp: &kmsg.FetchResponse{},
			grant: "kafka-cluster:ReadData|" + gateTopicARN("a"),
		},
		{
			name: "create_topics", req: twoTopicCreate(), answer: answerCreate, resp: &kmsg.CreateTopicsResponse{},
			grant: "kafka-cluster:CreateTopic|" + gateTopicARN("a"),
		},
		{
			name: "describe_groups", req: twoGroupDescribe(), answer: answerDescribeGroups,
			resp: &kmsg.DescribeGroupsResponse{}, grant: "kafka-cluster:DescribeGroup|" + gateGroupARN("a"),
			denyCode: errCodeGroupAuth,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			wantDenied := tt.denyCode
			if wantDenied == 0 {
				wantDenied = errCodeTopicAuth
			}

			h := startGate(t, allowOnly(tt.grant))
			h.answerUpstream(tt.answer)
			h.send(t, 4, tt.req)

			frame := h.recv(t)
			assert.Equal(t, uint32(4), corrOf(frame))

			resp := tt.resp
			resp.SetVersion(tt.req.GetVersion())

			off := 4
			if resp.IsFlexible() {
				off++
			}

			require.NoError(t, resp.ReadFrom(frame[off:]))
			assert.ElementsMatch(t, []topicCode{{"a", 0}, {"b", wantDenied}}, topicCodes(resp))
		})
	}
}

func TestGate_ListGroupsDropsUndescribableGroups(t *testing.T) {
	t.Parallel()

	h := startGate(t, allowOnly("kafka-cluster:DescribeGroup|"+gateGroupARN("g1")))
	h.answerUpstream(func(req kmsg.Request) kmsg.Response {
		resp, _ := req.ResponseKind().(*kmsg.ListGroupsResponse)

		for _, name := range []string{"g1", "g2"} {
			g := kmsg.NewListGroupsResponseGroup()
			g.Group = name
			resp.Groups = append(resp.Groups, g)
		}

		return resp
	})

	req := kmsg.NewPtrListGroupsRequest()
	req.SetVersion(4)
	h.send(t, 3, req)

	frame := h.recv(t)
	resp := kmsg.NewPtrListGroupsResponse()
	resp.SetVersion(4)

	off := 4
	if resp.IsFlexible() {
		off++
	}

	require.NoError(t, resp.ReadFrom(frame[off:]))
	require.Len(t, resp.Groups, 1)
	assert.Equal(t, "g1", resp.Groups[0].Group)
}
