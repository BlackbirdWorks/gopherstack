package dataplane

import (
	"context"
	"slices"
	"strconv"
	"strings"
	"time"

	"bytes"
	"maps"
	"sort"

	"github.com/aws/aws-sdk-go-v2/aws"
	awsddb "github.com/aws/aws-sdk-go-v2/service/dynamodb"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb/types"
)

// putUnreadItems is the key and non-key attribute blob PutItem sends before its params.
const putUnreadItems = 2

func newByteReader(b []byte) *bytes.Reader { return bytes.NewReader(b) }

func newByteBuffer() *bytes.Buffer { return &bytes.Buffer{} }

// Request optional-parameter ordinals (subset), matching the DAX client.
const (
	reqParamConsistentRead = 2
	reqParamReturnValues   = 7
)

// Response body ordinals (subset), matching the DAX client.
const (
	respParamItem       = 0
	respParamAttributes = 2
)

// DAX returnValue ordinals.
const (
	rvNone = 1 + iota
	rvAllOld
	rvUpdatedOld
	rvAllNew
	rvUpdatedNew
)

// itemOpParams holds the optional parameters decoded from an item operation.
type itemOpParams struct {
	proj           *projection
	condition      string
	consistentRead bool
	returnValues   int
}

// readItemOptionalParams decodes the indefinite-length optional-params map sent
// after the key for item operations, extracting the fields gopherstack acts on
// and safely skipping the rest (including pre-parsed expression blobs).
func readItemOptionalParams(r *Reader, dec *decodedExpression) (itemOpParams, error) {
	p := itemOpParams{returnValues: rvNone}

	err := forEachOptionalParam(r, func(key int) error {
		return decodeOneItemParam(r, &p, key, dec)
	})

	return p, err
}

func decodeOneItemParam(r *Reader, p *itemOpParams, key int, dec *decodedExpression) error {
	switch key {
	case reqParamConsistentRead:
		b, e := r.readBoolOrInt()
		if e != nil {
			return e
		}

		p.consistentRead = b
	case reqParamReturnValues:
		v, e := r.ReadInt()
		if e != nil {
			return e
		}

		p.returnValues = v
	case reqParamProjectionExpression:
		blob, e := r.ReadBytes()
		if e != nil {
			return e
		}
		if dec != nil {
			proj, decErr := dec.decodeProjectionBlob(blob)
			if decErr != nil {
				return decErr
			}
			p.proj = proj
		}
	case reqParamConditionExpression:
		if dec == nil {
			return r.skip()
		}

		expr, e := dec.readExpressionBlob(r, kindCondition)
		if e != nil {
			return e
		}

		p.condition = expr
	default:
		return r.skip()
	}

	return nil
}

// forEachOptionalParam iterates the optional-params map sent after the key (or
// table) for an operation, invoking fn with each integer key. fn is responsible
// for reading the corresponding value. The map is encoded indefinite-length by
// the client, but a definite-length map is also accepted.
func forEachOptionalParam(r *Reader, fn func(key int) error) error {
	hdr, err := r.PeekHeader()
	if err != nil {
		return err
	}

	if hdr != majorMap+minorTypeMask {
		return forEachDefiniteParam(r, fn)
	}

	if _, err = r.r.ReadByte(); err != nil { // consume map-stream header
		return err
	}

	for {
		next, e := r.PeekHeader()
		if e != nil {
			return e
		}

		if next == streamBreak {
			_, e = r.r.ReadByte()

			return e
		}

		key, e := r.ReadInt()
		if e != nil {
			return e
		}

		if e = fn(key); e != nil {
			return e
		}
	}
}

func forEachDefiniteParam(r *Reader, fn func(key int) error) error {
	n, err := r.ReadMapLength()
	if err != nil {
		return err
	}

	for range n {
		key, e := r.ReadInt()
		if e != nil {
			return e
		}

		if e = fn(key); e != nil {
			return e
		}
	}

	return nil
}

// readBoolOrInt accepts either a CBOR bool or an int (the client has used both
// encodings for consistentRead across versions).
func (r *Reader) readBoolOrInt() (bool, error) {
	hdr, err := r.PeekHeader()
	if err != nil {
		return false, err
	}

	if hdr == simpleTrue || hdr == simpleFalse {
		_, e := r.r.ReadByte()

		return hdr == simpleTrue, e
	}

	v, e := r.ReadInt()

	return v != 0, e
}

// handleGetItem decodes a GetItem request, delegates to the backend, and writes
// the DAX-shaped response.

func (s *Server) invalidateItemCache(table string, key map[string]types.AttributeValue) {
	if s.ttl != nil {
		s.itemCache.Delete(s.cacheKey(table, key))
	}
}

// cacheKey length-prefixes every component so no key value can forge a boundary.
func (s *Server) cacheKey(table string, key map[string]types.AttributeValue) string {
	names := make([]string, 0, len(key))
	for k := range key {
		names = append(names, k)
	}

	slices.Sort(names)

	var b strings.Builder

	writeLenPrefixed(&b, table)

	for _, k := range names {
		tag, val := formatCacheValue(key[k])
		writeLenPrefixed(&b, k)
		b.WriteString(tag)
		writeLenPrefixed(&b, val)
	}

	return b.String()
}

func writeLenPrefixed(b *strings.Builder, s string) {
	b.WriteString(strconv.Itoa(len(s)))
	b.WriteByte(':')
	b.WriteString(s)
}

// drainRequest consumes the rest of a request whose key schema could not be resolved
// (fixed CBOR items, then the optional-params map) so the connection stays in sync.
func drainRequest(r *Reader, fixed int) error {
	for range fixed {
		if err := r.skip(); err != nil {
			return err
		}
	}

	return forEachOptionalParam(r, func(int) error { return r.skip() })
}

func formatCacheValue(v types.AttributeValue) (string, string) {
	switch v := v.(type) {
	case *types.AttributeValueMemberS:
		return "S", v.Value
	case *types.AttributeValueMemberN:
		return "N", v.Value
	case *types.AttributeValueMemberB:
		return "B", string(v.Value)
	}

	return "?", ""
}

func (s *Server) handleGetItem(r *Reader, w *Writer) error {
	dec := newDecodedExpression()
	table, key, params, err := s.readKeyedRequest(r, dec)
	if err != nil {
		return s.writeDecodeError(w, err)
	}

	ctx, cancel := s.requestContext(r)
	defer cancel()

	ks, tableID, err := s.describe(ctx, table)
	if err != nil {
		return s.writeBackendError(w, err)
	}

	ckey := s.cacheKey(table, key)
	if !params.consistentRead && s.ttl != nil {
		found, cErr := s.handleCachedGetItem(ctx, w, ckey, tableID, params.proj, ks)
		if cErr != nil {
			return cErr
		}
		if found {
			return nil
		}
	}

	out, err := s.backend.GetItem(ctx, &awsddb.GetItemInput{
		TableName:      &table,
		Key:            key,
		ConsistentRead: aws.Bool(params.consistentRead),
	})
	if err != nil {
		return s.writeBackendError(w, err)
	}

	if err = writeOK(w); err != nil {
		return err
	}

	if len(out.Item) == 0 {
		return w.WriteNull()
	}

	// Update cache
	if s.ttl != nil {
		ttl, _ := s.ttl.GetDefaultTTL()
		s.itemCache.Store(ckey, cacheEntry{item: out.Item, expiresAt: time.Now().Add(ttl), tableID: tableID})
	}

	if params.proj != nil && params.proj.hasProjection() {
		if wErr := w.WriteMapHeader(1); wErr != nil {
			return wErr
		}
		if wErr := w.WriteInt(respParamItem); wErr != nil {
			return wErr
		}

		return writeProjectionMap(w, projectedEntries(out.Item, params.proj.ordinals))
	}

	return s.writeItemMap(w, respParamItem, out.Item, ks)
}

func (s *Server) handleCachedGetItem(
	ctx context.Context, w *Writer, ckey, tableID string, proj *projection, ks keySchema,
) (bool, error) {
	entry, ok := s.itemCache.Load(ckey)
	if !ok {
		return false, nil
	}

	// a cache hit never reaches the gated backend
	if err := authorizeAction(ctx, s.authorizer() != nil, actionGetItem); err != nil {
		return true, s.writeBackendError(w, err)
	}

	ce, _ := entry.(cacheEntry)
	if ce.tableID != tableID {
		s.itemCache.Delete(ckey)

		return false, nil
	}

	if time.Now().After(ce.expiresAt) {
		return false, nil
	}

	if err := writeOK(w); err != nil {
		return true, err
	}
	if proj != nil && proj.hasProjection() {
		if wErr := w.WriteMapHeader(1); wErr != nil {
			return true, wErr
		}
		if wErr := w.WriteInt(respParamItem); wErr != nil {
			return true, wErr
		}

		return true, writeProjectionMap(w, projectedEntries(ce.item, proj.ordinals))
	}

	return true, s.writeItemMap(w, respParamItem, ce.item, ks)
}

func (s *Server) handlePutItem(r *Reader, w *Writer) error {
	table, err := readTable(r)
	if err != nil {
		return s.writeError(w, statusBadRequest, errCodeValidation, err.Error())
	}

	ctx, cancel := s.requestContext(r)
	defer cancel()

	ks, err := s.schemaFor(ctx, table)
	if err != nil {
		if dErr := drainRequest(r, putUnreadItems); dErr != nil {
			return dErr
		}

		return s.writeBackendError(w, err)
	}

	key, err := decodeItemKey(r, ks)
	if err != nil {
		return s.writeError(w, statusBadRequest, errCodeValidation, err.Error())
	}

	nonKey, err := s.readNonKeyAttributes(r)
	if err != nil {
		return s.writeError(w, statusBadRequest, errCodeValidation, err.Error())
	}

	item := mergeItem(key, nonKey)

	dec := newDecodedExpression()

	params, err := readItemOptionalParams(r, dec)
	if err != nil {
		return err
	}

	in := &awsddb.PutItemInput{TableName: &table, Item: item}
	if params.condition != "" {
		in.ConditionExpression = &params.condition
		in.ExpressionAttributeNames = dec.namesMap()
		in.ExpressionAttributeValues = dec.valuesMap()
	}

	if params.returnValues == rvAllOld {
		in.ReturnValues = types.ReturnValueAllOld
	}

	out, err := s.backend.PutItem(ctx, in)
	if err != nil {
		return s.writeBackendError(w, err)
	}

	s.invalidateItemCache(table, item)

	if err = writeOK(w); err != nil {
		return err
	}

	if len(out.Attributes) == 0 {
		return w.WriteNull()
	}

	return s.writeAttributesResponse(w, out.Attributes, ks)
}

// handleDeleteItem decodes a DeleteItem request and delegates to the backend.
func (s *Server) handleDeleteItem(r *Reader, w *Writer) error {
	dec := newDecodedExpression()

	table, key, params, err := s.readKeyedRequest(r, dec)
	if err != nil {
		return s.writeDecodeError(w, err)
	}

	ctx, cancel := s.requestContext(r)
	defer cancel()

	in := &awsddb.DeleteItemInput{TableName: &table, Key: key}
	if params.condition != "" {
		in.ConditionExpression = &params.condition
		in.ExpressionAttributeNames = dec.namesMap()
		in.ExpressionAttributeValues = dec.valuesMap()
	}

	if params.returnValues == rvAllOld {
		in.ReturnValues = types.ReturnValueAllOld
	}

	out, err := s.backend.DeleteItem(ctx, in)
	if err != nil {
		return s.writeBackendError(w, err)
	}

	s.invalidateItemCache(table, key)

	ks, err := s.schemaFor(ctx, table)
	if err != nil {
		return s.writeBackendError(w, err)
	}

	if err = writeOK(w); err != nil {
		return err
	}

	if len(out.Attributes) == 0 {
		return w.WriteNull()
	}

	return s.writeAttributesResponse(w, out.Attributes, ks)
}

// readKeyedRequest reads the common [table, key, optionalParams] prefix shared
// by GetItem and DeleteItem.
func (s *Server) readKeyedRequest(
	r *Reader,
	dec *decodedExpression,
) (string, map[string]types.AttributeValue, itemOpParams, error) {
	table, err := readTable(r)
	if err != nil {
		return "", nil, itemOpParams{}, err
	}

	ctx, cancel := s.requestContext(r)
	defer cancel()

	ks, err := s.schemaFor(ctx, table)
	if err != nil {
		if dErr := drainRequest(r, 1); dErr != nil {
			return "", nil, itemOpParams{}, dErr
		}

		return "", nil, itemOpParams{}, err
	}

	key, err := decodeItemKey(r, ks)
	if err != nil {
		return "", nil, itemOpParams{}, err
	}

	params, err := readItemOptionalParams(r, dec)
	if err != nil {
		return "", nil, itemOpParams{}, err
	}

	return table, key, params, nil
}

// readNonKeyAttributes decodes the byte-wrapped [attrListId, values...] payload
// that PutItem sends for an item's non-key attributes.
func (s *Server) readNonKeyAttributes(r *Reader) (map[string]types.AttributeValue, error) {
	blob, err := r.ReadBytes()
	if err != nil {
		return nil, err
	}

	inner := NewReader(newByteReader(blob))

	id, err := inner.ReadInt64()
	if err != nil {
		return nil, err
	}

	names := s.attrListNames(id)

	attrs := make(map[string]types.AttributeValue, len(names))

	for _, name := range names {
		av, e := decodeAttributeValue(inner)
		if e != nil {
			return nil, e
		}

		attrs[name] = av
	}

	return attrs, nil
}

// writeItemMap writes a single-entry response map {ordinal: nonKeyAttrsBlob}.
func (s *Server) writeItemMap(
	w *Writer, ordinal int, item map[string]types.AttributeValue, ks keySchema,
) error {
	if err := w.WriteMapHeader(1); err != nil {
		return err
	}

	if err := w.WriteInt(ordinal); err != nil {
		return err
	}

	return s.writeNonKeyAttributes(w, item, ks)
}

// writeAttributesResponse writes the {responseParamAttributes: blob} map used by
// Put/Delete/Update responses that return prior item attributes.
func (s *Server) writeAttributesResponse(
	w *Writer, attrs map[string]types.AttributeValue, ks keySchema,
) error {
	return s.writeItemMap(w, respParamAttributes, attrs, ks)
}

// writeNonKeyAttributes encodes the non-key attributes of an item as the DAX
// byte-wrapped [attrListId, values...] payload. Key attributes are excluded
// because the client reconstructs them from the request key.
func (s *Server) writeNonKeyAttributes(w *Writer, item map[string]types.AttributeValue, ks keySchema) error {
	keyNames := ks.keyNames()

	names := make([]string, 0, len(item))

	for name := range item {
		if _, isKey := keyNames[name]; !isKey {
			names = append(names, name)
		}
	}

	sort.Strings(names)

	id, sorted := s.idForAttrNames(names)

	buf := newByteBuffer()
	inner := NewWriter(buf)

	if err := inner.WriteInt64(id); err != nil {
		return err
	}

	for _, name := range sorted {
		if err := encodeAttributeValue(inner, item[name]); err != nil {
			return err
		}
	}

	if err := inner.Flush(); err != nil {
		return err
	}

	return w.WriteBytes(buf.Bytes())
}

func mergeItem(key, nonKey map[string]types.AttributeValue) map[string]types.AttributeValue {
	item := make(map[string]types.AttributeValue, len(key)+len(nonKey))
	maps.Copy(item, nonKey)
	maps.Copy(item, key)

	return item
}

func readTable(r *Reader) (string, error) {
	b, err := r.ReadBytes()
	if err != nil {
		return "", err
	}

	return string(b), nil
}
