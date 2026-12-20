package rum

import (
	"cmp"
	"encoding/json/v2"
	"net/http"
	"strings"

	"github.com/blackbirdworks/gopherstack/pkgs/arn"
	"github.com/blackbirdworks/gopherstack/pkgs/httputils"
	"github.com/blackbirdworks/gopherstack/pkgs/jsonx"
)

const arnFields = 6

// IAMResourceARN returns the app monitor ARN a request addresses, or "" when it names none.
func (h *Handler) IAMResourceARN(r *http.Request, account, region string) string {
	_, params := h.server.Operation(r)
	if a := params[paramResourceARN]; a != "" {
		return a
	}

	name := cmp.Or(params[paramName], params[paramAppMonitorName])
	if name == "" && params[paramID] != "" {
		name = h.Backend.monitorNameByID(params[paramID])
	}

	if name == "" {
		return ""
	}

	return arn.Build(serviceName, region, account, monitorResourcePrefix+name)
}

// IAMConditionKeys supplies the rum:alias condition key of a PutRumEvents request.
func (h *Handler) IAMConditionKeys(r *http.Request) map[string]string {
	if op, _ := h.server.Operation(r); op != "PutRumEvents" {
		return nil
	}

	body, err := httputils.ReadBody(r)
	if err != nil {
		return nil
	}

	var in struct {
		Alias string `json:"Alias"`
	}

	if err = json.Unmarshal(body, &in, jsonx.V1()); err != nil || in.Alias == "" {
		return nil
	}

	return map[string]string{"rum:alias": in.Alias}
}

func (b *InMemoryBackend) monitorNameByID(id string) string {
	b.mu.RLock("monitorNameByID")
	defer b.mu.RUnlock()

	if m, ok := b.monitors.Get(id); ok {
		return m.Name
	}

	return ""
}

// ResourcePolicy returns the resource policy of the app monitor an ARN names, or "" when there is none.
func (b *InMemoryBackend) ResourcePolicy(resourceARN string) string {
	parts := strings.SplitN(resourceARN, ":", arnFields)
	if len(parts) != arnFields || parts[2] != serviceName {
		return ""
	}

	name, found := strings.CutPrefix(parts[5], monitorResourcePrefix)
	if !found {
		return ""
	}

	b.mu.RLock("ResourcePolicy")
	defer b.mu.RUnlock()

	m, err := b.monitorByNameLocked(scope{account: parts[4], region: parts[3]}, name)
	if err != nil {
		return ""
	}

	return m.Policy
}
