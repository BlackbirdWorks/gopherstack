package kafka

import "github.com/twmb/franz-go/pkg/kmsg"

func deleteRecordsDeny(r *kmsg.DeleteRecordsRequest, code int16) kmsg.Response {
	resp, _ := r.ResponseKind().(*kmsg.DeleteRecordsResponse)

	for _, t := range r.Topics {
		rt := kmsg.NewDeleteRecordsResponseTopic()
		rt.Topic = t.Topic

		for _, p := range t.Partitions {
			rp := kmsg.NewDeleteRecordsResponseTopicPartition()
			rp.Partition, rp.ErrorCode, rp.LowWatermark = p.Partition, code, -1
			rt.Partitions = append(rt.Partitions, rp)
		}

		resp.Topics = append(resp.Topics, rt)
	}

	return resp
}

func txnOffsetCommitDeny(r *kmsg.TxnOffsetCommitRequest) kmsg.Response {
	resp, _ := r.ResponseKind().(*kmsg.TxnOffsetCommitResponse)

	for _, t := range r.Topics {
		rt := kmsg.NewTxnOffsetCommitResponseTopic()
		rt.Topic, rt.TopicID = t.Topic, t.TopicID

		for _, p := range t.Partitions {
			rp := kmsg.NewTxnOffsetCommitResponseTopicPartition()
			rp.Partition, rp.ErrorCode = p.Partition, errCodeGroupAuth
			rt.Partitions = append(rt.Partitions, rp)
		}

		resp.Topics = append(resp.Topics, rt)
	}

	return resp
}

func addPartitionsToTxnDeny(r *kmsg.AddPartitionsToTxnRequest, code int16) kmsg.Response {
	resp, _ := r.ResponseKind().(*kmsg.AddPartitionsToTxnResponse)

	for _, t := range r.Topics {
		rt := kmsg.NewAddPartitionsToTxnResponseTopic()
		rt.Topic = t.Topic

		for _, p := range t.Partitions {
			rp := kmsg.NewAddPartitionsToTxnResponseTopicPartition()
			rp.Partition, rp.ErrorCode = p, code
			rt.Partitions = append(rt.Partitions, rp)
		}

		resp.Topics = append(resp.Topics, rt)
	}

	return resp
}

func createACLsDeny(r *kmsg.CreateACLsRequest) kmsg.Response {
	resp, _ := r.ResponseKind().(*kmsg.CreateACLsResponse)

	for range r.Creations {
		res := kmsg.NewCreateACLsResponseResult()
		res.ErrorCode = errCodeClusterAuth
		resp.Results = append(resp.Results, res)
	}

	return resp
}

func deleteACLsDeny(r *kmsg.DeleteACLsRequest) kmsg.Response {
	resp, _ := r.ResponseKind().(*kmsg.DeleteACLsResponse)

	for range r.Filters {
		res := kmsg.NewDeleteACLsResponseResult()
		res.ErrorCode = errCodeClusterAuth
		resp.Results = append(resp.Results, res)
	}

	return resp
}

func alterPartitionAssignmentsDeny(r *kmsg.AlterPartitionAssignmentsRequest) kmsg.Response {
	resp, _ := r.ResponseKind().(*kmsg.AlterPartitionAssignmentsResponse)
	resp.ErrorCode = errCodeClusterAuth

	return resp
}

func electLeadersDeny(r *kmsg.ElectLeadersRequest) kmsg.Response {
	resp, _ := r.ResponseKind().(*kmsg.ElectLeadersResponse)
	resp.ErrorCode = errCodeClusterAuth

	for _, t := range r.Topics {
		rt := kmsg.NewElectLeadersResponseTopic()
		rt.Topic = t.Topic

		for _, p := range t.Partitions {
			rp := kmsg.NewElectLeadersResponseTopicPartition()
			rp.Partition, rp.ErrorCode = p, errCodeClusterAuth
			rt.Partitions = append(rt.Partitions, rp)
		}

		resp.Topics = append(resp.Topics, rt)
	}

	return resp
}

func alterSCRAMDeny(r *kmsg.AlterUserSCRAMCredentialsRequest) kmsg.Response {
	resp, _ := r.ResponseKind().(*kmsg.AlterUserSCRAMCredentialsResponse)

	users := make([]string, 0, len(r.Deletions)+len(r.Upsertions))
	for _, d := range r.Deletions {
		users = append(users, d.Name)
	}

	for _, u := range r.Upsertions {
		users = append(users, u.Name)
	}

	for _, user := range users {
		res := kmsg.NewAlterUserSCRAMCredentialsResponseResult()
		res.User, res.ErrorCode = user, errCodeClusterAuth
		resp.Results = append(resp.Results, res)
	}

	return resp
}

func alterReplicaLogDirsDeny(r *kmsg.AlterReplicaLogDirsRequest) kmsg.Response {
	resp, _ := r.ResponseKind().(*kmsg.AlterReplicaLogDirsResponse)
	index := map[string]int{}

	for _, d := range r.Dirs {
		for _, t := range d.Topics {
			i, ok := index[t.Topic]
			if !ok {
				rt := kmsg.NewAlterReplicaLogDirsResponseTopic()
				rt.Topic = t.Topic
				resp.Topics = append(resp.Topics, rt)
				i = len(resp.Topics) - 1
				index[t.Topic] = i
			}

			for _, p := range t.Partitions {
				rp := kmsg.NewAlterReplicaLogDirsResponseTopicPartition()
				rp.Partition, rp.ErrorCode = p, errCodeClusterAuth
				resp.Topics[i].Partitions = append(resp.Topics[i].Partitions, rp)
			}
		}
	}

	return resp
}

func alterClientQuotasDeny(r *kmsg.AlterClientQuotasRequest) kmsg.Response {
	resp, _ := r.ResponseKind().(*kmsg.AlterClientQuotasResponse)

	for _, e := range r.Entries {
		re := kmsg.NewAlterClientQuotasResponseEntry()
		re.ErrorCode = errCodeClusterAuth

		for _, ent := range e.Entity {
			rent := kmsg.NewAlterClientQuotasResponseEntryEntity()
			rent.Type, rent.Name = ent.Type, ent.Name
			re.Entity = append(re.Entity, rent)
		}

		resp.Entries = append(resp.Entries, re)
	}

	return resp
}
