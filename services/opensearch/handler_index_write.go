package opensearch

import (
	"encoding/json/v2"
	"net/http"

	"github.com/blackbirdworks/gopherstack/pkgs/httputils"
	"github.com/blackbirdworks/gopherstack/pkgs/jsonx"
)

const (
	indexOpCreate = "_create"
	indexOpUpdate = "_update"
)

func (h *Handler) writeDocWrite(
	w http.ResponseWriter, r *http.Request, sp indexSubPath, id, result string, meta DocumentMeta,
) {
	h.writeJSON(r, w, map[string]any{
		jsonKeyDocIndex:    sp.index,
		jsonKeyDocID:       id,
		jsonKeyDocVersion:  meta.Version,
		jsonKeyDocSeqNo:    meta.SeqNo,
		jsonKeyDocPrimTerm: docPrimaryTerm,
		jsonKeyDocResult:   result,
		jsonKeyDocShards:   writeOpShards(),
	})
}

// handleCreateDocument serves POST|PUT {index}/_create/{id}: it indexes the document only when the id is free.
func (h *Handler) handleCreateDocument(w http.ResponseWriter, r *http.Request, sp indexSubPath) {
	if sp.docID == "" {
		h.writeError(r, w, http.StatusBadRequest, "ValidationException", "_create requires a document id")

		return
	}

	body, _ := httputils.ReadBody(r)

	var doc map[string]any
	if len(body) > 0 {
		if err := json.Unmarshal(body, &doc, jsonx.V1()); err != nil {
			h.writeError(r, w, http.StatusBadRequest, "ValidationException", "invalid document body")

			return
		}
	}

	id, meta, err := h.Backend.CreateDocument(sp.domain, sp.index, sp.docID, doc)
	if err != nil {
		h.writeIndexError(r, w, err)

		return
	}

	h.writeDocWrite(w, r, sp, id, docResultCreated, meta)
}

// handleUpdateDocument serves POST {index}/_update/{id} for "doc" merges and doc_as_upsert; scripts are not supported.
func (h *Handler) handleUpdateDocument(w http.ResponseWriter, r *http.Request, sp indexSubPath) {
	if sp.docID == "" {
		h.writeError(r, w, http.StatusBadRequest, "ValidationException", "_update requires a document id")

		return
	}

	body, _ := httputils.ReadBody(r)

	var req bulkUpdateBody
	if len(body) > 0 {
		if err := json.Unmarshal(body, &req, jsonx.V1()); err != nil {
			h.writeError(r, w, http.StatusBadRequest, "ValidationException", "invalid update body")

			return
		}
	}

	if len(req.Script) > 0 {
		h.writeError(r, w, http.StatusBadRequest, "ValidationException",
			"scripted updates are not supported by this emulator")

		return
	}

	if _, err := h.Backend.CountDocuments(sp.domain, sp.index); err != nil {
		h.writeIndexError(r, w, err)

		return
	}

	created, meta, err := h.Backend.UpdateDocument(sp.domain, sp.index, sp.docID, req.Doc, req.DocAsUpsert)
	if err != nil {
		h.writeIndexError(r, w, err)

		return
	}

	result := docResultUpdated
	if created {
		result = docResultCreated
	}

	h.writeDocWrite(w, r, sp, sp.docID, result, meta)
}
