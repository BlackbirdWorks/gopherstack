package kafka

import "github.com/twmb/franz-go/pkg/kmsg"

// topicSplit answers a multi-topic request per topic: apply trims the denied topics from the request and builds
// their error reply; merge folds that reply into the upstream response for the topics that were forwarded.
type topicSplit struct {
	apply func(allow func(topic string) bool) (kept kmsg.Request, denied kmsg.Response, keptTopics int)
	merge func(resp, denied kmsg.Response)
	kind  string
}

func as[T kmsg.Response](r kmsg.Response) T {
	v, _ := r.(T)

	return v
}

func partition[E any](items []E, name func(E) string, allow func(string) bool) ([]E, []E) {
	var kept, dropped []E

	for _, it := range items {
		if n := name(it); n != "" && allow(n) {
			kept = append(kept, it)
		} else {
			dropped = append(dropped, it)
		}
	}

	return kept, dropped
}

// newSplit builds a topicSplit for a request whose topics live in one slice and whose response holds a topic slice.
func newSplit[Q, E, T any](
	r *Q, topics func(*Q) *[]E, name func(E) string,
	deny func(*Q, int16) kmsg.Response, respTopics func(kmsg.Response) *[]T,
) *topicSplit {
	return newKindSplit(kindTopic, errCodeTopicAuth, r, topics, name, deny, respTopics)
}

func newKindSplit[Q, E, T any](
	kind string, code int16, r *Q, topics func(*Q) *[]E, name func(E) string,
	deny func(*Q, int16) kmsg.Response, respTopics func(kmsg.Response) *[]T,
) *topicSplit {
	return &topicSplit{
		kind: kind,
		apply: func(allow func(string) bool) (kmsg.Request, kmsg.Response, int) {
			keptItems, droppedItems := partition(*topics(r), name, allow)
			kept, dropped := *r, *r
			*topics(&kept), *topics(&dropped) = keptItems, droppedItems

			req, _ := any(&kept).(kmsg.Request)

			return req, deny(&dropped, code), len(keptItems)
		},
		merge: func(resp, denied kmsg.Response) {
			dst := respTopics(resp)
			*dst = append(*dst, *respTopics(denied)...)
		},
	}
}

func produceSplit(r *kmsg.ProduceRequest) *topicSplit {
	return newSplit(r,
		func(q *kmsg.ProduceRequest) *[]kmsg.ProduceRequestTopic { return &q.Topics },
		func(t kmsg.ProduceRequestTopic) string { return t.Topic }, produceDeny,
		func(p kmsg.Response) *[]kmsg.ProduceResponseTopic { return &as[*kmsg.ProduceResponse](p).Topics })
}

func fetchSplit(r *kmsg.FetchRequest) *topicSplit {
	return newSplit(r,
		func(q *kmsg.FetchRequest) *[]kmsg.FetchRequestTopic { return &q.Topics },
		func(t kmsg.FetchRequestTopic) string { return t.Topic }, fetchDeny,
		func(p kmsg.Response) *[]kmsg.FetchResponseTopic { return &as[*kmsg.FetchResponse](p).Topics })
}

func metadataSplit(r *kmsg.MetadataRequest) *topicSplit {
	return newSplit(r,
		func(q *kmsg.MetadataRequest) *[]kmsg.MetadataRequestTopic { return &q.Topics },
		func(t kmsg.MetadataRequestTopic) string { return ptrOrEmpty(t.Topic) }, metadataDeny,
		func(p kmsg.Response) *[]kmsg.MetadataResponseTopic { return &as[*kmsg.MetadataResponse](p).Topics })
}

func listOffsetsSplit(r *kmsg.ListOffsetsRequest) *topicSplit {
	return newSplit(r,
		func(q *kmsg.ListOffsetsRequest) *[]kmsg.ListOffsetsRequestTopic { return &q.Topics },
		func(t kmsg.ListOffsetsRequestTopic) string { return t.Topic }, listOffsetsDeny,
		func(p kmsg.Response) *[]kmsg.ListOffsetsResponseTopic {
			return &as[*kmsg.ListOffsetsResponse](p).Topics
		})
}

func createTopicsSplit(r *kmsg.CreateTopicsRequest) *topicSplit {
	return newSplit(r,
		func(q *kmsg.CreateTopicsRequest) *[]kmsg.CreateTopicsRequestTopic { return &q.Topics },
		func(t kmsg.CreateTopicsRequestTopic) string { return t.Topic }, createTopicsDeny,
		func(p kmsg.Response) *[]kmsg.CreateTopicsResponseTopic {
			return &as[*kmsg.CreateTopicsResponse](p).Topics
		})
}

func createPartitionsSplit(r *kmsg.CreatePartitionsRequest) *topicSplit {
	return newSplit(r,
		func(q *kmsg.CreatePartitionsRequest) *[]kmsg.CreatePartitionsRequestTopic { return &q.Topics },
		func(t kmsg.CreatePartitionsRequestTopic) string { return t.Topic }, createPartitionsDeny,
		func(p kmsg.Response) *[]kmsg.CreatePartitionsResponseTopic {
			return &as[*kmsg.CreatePartitionsResponse](p).Topics
		})
}

func deleteRecordsSplit(r *kmsg.DeleteRecordsRequest) *topicSplit {
	return newSplit(r,
		func(q *kmsg.DeleteRecordsRequest) *[]kmsg.DeleteRecordsRequestTopic { return &q.Topics },
		func(t kmsg.DeleteRecordsRequestTopic) string { return t.Topic }, deleteRecordsDeny,
		func(p kmsg.Response) *[]kmsg.DeleteRecordsResponseTopic {
			return &as[*kmsg.DeleteRecordsResponse](p).Topics
		})
}

func offsetCommitSplit(r *kmsg.OffsetCommitRequest) *topicSplit {
	return newSplit(r,
		func(q *kmsg.OffsetCommitRequest) *[]kmsg.OffsetCommitRequestTopic { return &q.Topics },
		func(t kmsg.OffsetCommitRequestTopic) string { return t.Topic }, offsetCommitDeny,
		func(p kmsg.Response) *[]kmsg.OffsetCommitResponseTopic {
			return &as[*kmsg.OffsetCommitResponse](p).Topics
		})
}

func addPartitionsToTxnSplit(r *kmsg.AddPartitionsToTxnRequest) *topicSplit {
	return newSplit(r,
		func(q *kmsg.AddPartitionsToTxnRequest) *[]kmsg.AddPartitionsToTxnRequestTopic { return &q.Topics },
		func(t kmsg.AddPartitionsToTxnRequestTopic) string { return t.Topic }, addPartitionsToTxnDeny,
		func(p kmsg.Response) *[]kmsg.AddPartitionsToTxnResponseTopic {
			return &as[*kmsg.AddPartitionsToTxnResponse](p).Topics
		})
}

func describeGroupsSplit(r *kmsg.DescribeGroupsRequest) *topicSplit {
	return newKindSplit(kindGroup, errCodeGroupAuth, r,
		func(q *kmsg.DescribeGroupsRequest) *[]string { return &q.Groups },
		func(g string) string { return g }, describeGroupsDeny,
		func(p kmsg.Response) *[]kmsg.DescribeGroupsResponseGroup {
			return &as[*kmsg.DescribeGroupsResponse](p).Groups
		})
}

func deleteGroupsSplit(r *kmsg.DeleteGroupsRequest) *topicSplit {
	return newKindSplit(kindGroup, errCodeGroupAuth, r,
		func(q *kmsg.DeleteGroupsRequest) *[]string { return &q.Groups },
		func(g string) string { return g }, deleteGroupsDeny,
		func(p kmsg.Response) *[]kmsg.DeleteGroupsResponseGroup {
			return &as[*kmsg.DeleteGroupsResponse](p).Groups
		})
}

func deleteTopicsSplit(r *kmsg.DeleteTopicsRequest) *topicSplit {
	return &topicSplit{
		kind: kindTopic,
		apply: func(allow func(string) bool) (kmsg.Request, kmsg.Response, int) {
			keptNames, droppedNames := partition(r.TopicNames, func(n string) string { return n }, allow)
			keptTopics, droppedTopics := partition(r.Topics,
				func(t kmsg.DeleteTopicsRequestTopic) string { return ptrOrEmpty(t.Topic) }, allow)

			kept, dropped := *r, *r
			kept.TopicNames, kept.Topics = keptNames, keptTopics
			dropped.TopicNames, dropped.Topics = droppedNames, droppedTopics

			return &kept, deleteTopicsDeny(&dropped, errCodeTopicAuth), len(keptNames) + len(keptTopics)
		},
		merge: func(resp, denied kmsg.Response) {
			dst, _ := resp.(*kmsg.DeleteTopicsResponse)
			src, _ := denied.(*kmsg.DeleteTopicsResponse)
			dst.Topics = append(dst.Topics, src.Topics...)
		},
	}
}
