package kafka

import "github.com/twmb/franz-go/pkg/kmsg"

func produceDeny(r *kmsg.ProduceRequest, code int16) kmsg.Response {
	resp, _ := r.ResponseKind().(*kmsg.ProduceResponse)

	for _, t := range r.Topics {
		rt := kmsg.NewProduceResponseTopic()
		rt.Topic = t.Topic

		for _, p := range t.Partitions {
			rp := kmsg.NewProduceResponseTopicPartition()
			rp.Partition, rp.ErrorCode = p.Partition, code
			rt.Partitions = append(rt.Partitions, rp)
		}

		resp.Topics = append(resp.Topics, rt)
	}

	return resp
}

func fetchDeny(r *kmsg.FetchRequest, code int16) kmsg.Response {
	resp, _ := r.ResponseKind().(*kmsg.FetchResponse)

	for _, t := range r.Topics {
		rt := kmsg.NewFetchResponseTopic()
		rt.Topic = t.Topic

		for _, p := range t.Partitions {
			rp := kmsg.NewFetchResponseTopicPartition()
			rp.Partition, rp.ErrorCode = p.Partition, code
			rt.Partitions = append(rt.Partitions, rp)
		}

		resp.Topics = append(resp.Topics, rt)
	}

	return resp
}

func metadataDeny(r *kmsg.MetadataRequest, code int16) kmsg.Response {
	resp, _ := r.ResponseKind().(*kmsg.MetadataResponse)

	for _, t := range r.Topics {
		rt := kmsg.NewMetadataResponseTopic()
		rt.Topic, rt.ErrorCode = t.Topic, code
		resp.Topics = append(resp.Topics, rt)
	}

	return resp
}

func listOffsetsDeny(r *kmsg.ListOffsetsRequest, code int16) kmsg.Response {
	resp, _ := r.ResponseKind().(*kmsg.ListOffsetsResponse)

	for _, t := range r.Topics {
		rt := kmsg.NewListOffsetsResponseTopic()
		rt.Topic = t.Topic

		for _, p := range t.Partitions {
			rp := kmsg.NewListOffsetsResponseTopicPartition()
			rp.Partition, rp.ErrorCode = p.Partition, code
			rt.Partitions = append(rt.Partitions, rp)
		}

		resp.Topics = append(resp.Topics, rt)
	}

	return resp
}

func createTopicsDeny(r *kmsg.CreateTopicsRequest, code int16) kmsg.Response {
	resp, _ := r.ResponseKind().(*kmsg.CreateTopicsResponse)

	for _, t := range r.Topics {
		rt := kmsg.NewCreateTopicsResponseTopic()
		rt.Topic, rt.ErrorCode = t.Topic, code
		resp.Topics = append(resp.Topics, rt)
	}

	return resp
}

func deleteTopicsDeny(r *kmsg.DeleteTopicsRequest, code int16) kmsg.Response {
	resp, _ := r.ResponseKind().(*kmsg.DeleteTopicsResponse)

	for _, name := range deleteTopicsNames(r) {
		rt := kmsg.NewDeleteTopicsResponseTopic()
		rt.Topic, rt.ErrorCode = &name, code
		resp.Topics = append(resp.Topics, rt)
	}

	return resp
}

func initProducerDeny(r *kmsg.InitProducerIDRequest, code int16) kmsg.Response {
	resp, _ := r.ResponseKind().(*kmsg.InitProducerIDResponse)
	resp.ErrorCode = code

	return resp
}

func joinDeny(r *kmsg.JoinGroupRequest) kmsg.Response {
	resp, _ := r.ResponseKind().(*kmsg.JoinGroupResponse)
	resp.ErrorCode = errCodeGroupAuth

	return resp
}

func syncDeny(r *kmsg.SyncGroupRequest) kmsg.Response {
	resp, _ := r.ResponseKind().(*kmsg.SyncGroupResponse)
	resp.ErrorCode = errCodeGroupAuth

	return resp
}

func heartbeatDeny(r *kmsg.HeartbeatRequest) kmsg.Response {
	resp, _ := r.ResponseKind().(*kmsg.HeartbeatResponse)
	resp.ErrorCode = errCodeGroupAuth

	return resp
}

func leaveDeny(r *kmsg.LeaveGroupRequest) kmsg.Response {
	resp, _ := r.ResponseKind().(*kmsg.LeaveGroupResponse)
	resp.ErrorCode = errCodeGroupAuth

	return resp
}

func offsetCommitDeny(r *kmsg.OffsetCommitRequest, code int16) kmsg.Response {
	resp, _ := r.ResponseKind().(*kmsg.OffsetCommitResponse)

	for _, t := range r.Topics {
		rt := kmsg.NewOffsetCommitResponseTopic()
		rt.Topic = t.Topic

		for _, p := range t.Partitions {
			rp := kmsg.NewOffsetCommitResponseTopicPartition()
			rp.Partition, rp.ErrorCode = p.Partition, code
			rt.Partitions = append(rt.Partitions, rp)
		}

		resp.Topics = append(resp.Topics, rt)
	}

	return resp
}

func configDenyCode(typ kmsg.ConfigResourceType) int16 {
	if int8(typ) == configResourceTopic {
		return errCodeTopicAuth
	}

	return errCodeClusterAuth
}

func describeConfigsDeny(r *kmsg.DescribeConfigsRequest) kmsg.Response {
	resp, _ := r.ResponseKind().(*kmsg.DescribeConfigsResponse)

	for _, res := range r.Resources {
		rr := kmsg.NewDescribeConfigsResponseResource()
		rr.ResourceType, rr.ResourceName = res.ResourceType, res.ResourceName
		rr.ErrorCode = configDenyCode(res.ResourceType)
		resp.Resources = append(resp.Resources, rr)
	}

	return resp
}

func alterConfigsDeny(r *kmsg.AlterConfigsRequest) kmsg.Response {
	resp, _ := r.ResponseKind().(*kmsg.AlterConfigsResponse)

	for _, res := range r.Resources {
		rr := kmsg.NewAlterConfigsResponseResource()
		rr.ResourceType, rr.ResourceName = res.ResourceType, res.ResourceName
		rr.ErrorCode = configDenyCode(res.ResourceType)
		resp.Resources = append(resp.Resources, rr)
	}

	return resp
}

func incrementalAlterConfigsDeny(r *kmsg.IncrementalAlterConfigsRequest) kmsg.Response {
	resp, _ := r.ResponseKind().(*kmsg.IncrementalAlterConfigsResponse)

	for _, res := range r.Resources {
		rr := kmsg.NewIncrementalAlterConfigsResponseResource()
		rr.ResourceType, rr.ResourceName = res.ResourceType, res.ResourceName
		rr.ErrorCode = configDenyCode(res.ResourceType)
		resp.Resources = append(resp.Resources, rr)
	}

	return resp
}

func createPartitionsDeny(r *kmsg.CreatePartitionsRequest, code int16) kmsg.Response {
	resp, _ := r.ResponseKind().(*kmsg.CreatePartitionsResponse)

	for _, t := range r.Topics {
		rt := kmsg.NewCreatePartitionsResponseTopic()
		rt.Topic, rt.ErrorCode = t.Topic, code
		resp.Topics = append(resp.Topics, rt)
	}

	return resp
}

func describeGroupsDeny(r *kmsg.DescribeGroupsRequest, code int16) kmsg.Response {
	resp, _ := r.ResponseKind().(*kmsg.DescribeGroupsResponse)

	for _, g := range r.Groups {
		rg := kmsg.NewDescribeGroupsResponseGroup()
		rg.Group, rg.ErrorCode = g, code
		resp.Groups = append(resp.Groups, rg)
	}

	return resp
}

func deleteGroupsDeny(r *kmsg.DeleteGroupsRequest, code int16) kmsg.Response {
	resp, _ := r.ResponseKind().(*kmsg.DeleteGroupsResponse)

	for _, g := range r.Groups {
		rg := kmsg.NewDeleteGroupsResponseGroup()
		rg.Group, rg.ErrorCode = g, code
		resp.Groups = append(resp.Groups, rg)
	}

	return resp
}

func offsetFetchDeny(r *kmsg.OffsetFetchRequest) kmsg.Response {
	resp, _ := r.ResponseKind().(*kmsg.OffsetFetchResponse)
	resp.ErrorCode = errCodeGroupAuth

	for _, g := range r.Groups {
		rg := kmsg.NewOffsetFetchResponseGroup()
		rg.Group, rg.ErrorCode = g.Group, errCodeGroupAuth
		resp.Groups = append(resp.Groups, rg)
	}

	return resp
}

func describeClusterDeny(r *kmsg.DescribeClusterRequest) kmsg.Response {
	resp, _ := r.ResponseKind().(*kmsg.DescribeClusterResponse)
	resp.ErrorCode = errCodeClusterAuth

	return resp
}

func describeLogDirsDeny(r *kmsg.DescribeLogDirsRequest) kmsg.Response {
	resp, _ := r.ResponseKind().(*kmsg.DescribeLogDirsResponse)
	resp.ErrorCode = errCodeClusterAuth

	return resp
}

func describeACLsDeny(r *kmsg.DescribeACLsRequest) kmsg.Response {
	resp, _ := r.ResponseKind().(*kmsg.DescribeACLsResponse)
	resp.ErrorCode = errCodeClusterAuth

	return resp
}

func endTxnDeny(r *kmsg.EndTxnRequest) kmsg.Response {
	resp, _ := r.ResponseKind().(*kmsg.EndTxnResponse)
	resp.ErrorCode = errCodeTxnAuth

	return resp
}

func addOffsetsToTxnDeny(r *kmsg.AddOffsetsToTxnRequest) kmsg.Response {
	resp, _ := r.ResponseKind().(*kmsg.AddOffsetsToTxnResponse)
	resp.ErrorCode = errCodeTxnAuth

	return resp
}
