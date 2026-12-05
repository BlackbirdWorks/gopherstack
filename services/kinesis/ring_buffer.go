package kinesis

import (
	"encoding/json/v2"
	"sort"
	"time"

	"github.com/blackbirdworks/gopherstack/pkgs/jsonx"
)

// shardRecords holds a shard's records in arrival order. Retention is
// time-based (trimBefore); there is no record-count cap.
//
// The zero value is ready to use and serialises as `[]` (not `null`).
type shardRecords struct {
	buf  []*Record
	head int // logical index 0 maps to buf[head]
}

func (r *shardRecords) push(rec *Record) { r.buf = append(r.buf, rec) }

func (r *shardRecords) len() int { return len(r.buf) - r.head }

// at returns the ith logical record (0 = oldest).
func (r *shardRecords) at(i int) *Record { return r.buf[r.head+i] }

// last returns the most recently pushed record, or nil if empty.
func (r *shardRecords) last() *Record {
	if r.len() == 0 {
		return nil
	}

	return r.buf[len(r.buf)-1]
}

// trimBefore drops records arrived before cutoff; they are appended in
// chronological order so this is a prefix removal.
func (r *shardRecords) trimBefore(cutoff time.Time) int {
	trimmed := 0

	for r.len() > 0 && r.at(0).ApproximateArrivalTimestamp.Before(cutoff) {
		r.buf[r.head] = nil
		r.head++
		trimmed++
	}

	if r.head > 0 && r.head >= r.len() {
		r.buf = append([]*Record(nil), r.buf[r.head:]...)
		r.head = 0
	}

	return trimmed
}

// MarshalJSON serialises the ring buffer as an ordered JSON array.
// Always emits [] (not null) when empty to keep the persistence format stable.
func (r *shardRecords) MarshalJSON() ([]byte, error) {
	if r.len() == 0 {
		return []byte("[]"), nil
	}

	return json.Marshal(r.buf[r.head:], jsonx.V1())
}

// UnmarshalJSON restores the records from a JSON array.
func (r *shardRecords) UnmarshalJSON(data []byte) error {
	var records []*Record
	if err := json.Unmarshal(data, &records, jsonx.V1()); err != nil {
		return err
	}

	r.buf = records
	r.head = 0

	return nil
}

// findSequencePosition returns the record index for the given sequence number
// using binary search (O(log n)).
// Records within a shard are always appended in ascending sequence-number
// order, making them safe for binary search.
//
// If after is false the index of the first record whose sequence number is
// ≥ seqNum is returned.  If after is true and an exact match exists, the
// index after the match is returned; otherwise the same index as after=false.
func findSequencePosition(records *shardRecords, seqNum string, after bool) int {
	n := records.len()

	// sort.Search returns the smallest i in [0, n) for which f(i) is true.
	pos := sort.Search(n, func(i int) bool {
		return records.at(i).SequenceNumber >= seqNum
	})

	if !after {
		return pos
	}

	// after=true: if there is an exact match, step one past it.
	if pos < n && records.at(pos).SequenceNumber == seqNum {
		return pos + 1
	}

	return pos
}

// findTimestampPosition returns the index of the first record whose
// ApproximateArrivalTimestamp is not before ts (binary search, O(log n)).
// Returns records.len() if all records precede ts.
func findTimestampPosition(records *shardRecords, ts time.Time) int {
	n := records.len()

	return sort.Search(n, func(i int) bool {
		return !records.at(i).ApproximateArrivalTimestamp.Before(ts)
	})
}
