package leasemgmt

import (
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"strings"
	"time"

	"github.com/verdantflarehub/verdantflare-station-runtime/internal/scheduler"
)

const (
	holdsPath  = "/internal/v1/gpu-scheduler/holds"
	leasesPath = "/internal/v1/gpu-scheduler/leases/"
)

// Handler plugs into scheduler.Handler.Ext.
type Handler struct {
	Service *Service
}

var _ scheduler.ExtensionHandler = Handler{}

func writeErr(w http.ResponseWriter, err error) {
	status, code := http.StatusInternalServerError, "INTERNAL"
	switch {
	case errors.Is(err, ErrInvalid):
		status, code = http.StatusBadRequest, "INVALID_REQUEST"
	case errors.Is(err, ErrForbidden):
		status, code = http.StatusForbidden, "FORBIDDEN"
	case errors.Is(err, ErrNotFound):
		status, code = http.StatusNotFound, "NOT_FOUND"
	case errors.Is(err, ErrCapacity):
		status, code = http.StatusConflict, "INSUFFICIENT_CARD_CAPACITY"
	case errors.Is(err, ErrVersion):
		status, code = http.StatusConflict, "VERSION_CONFLICT"
	case errors.Is(err, ErrConflict):
		status, code = http.StatusConflict, "CONFLICT"
	}
	msg := code
	if status == http.StatusInternalServerError {
		msg = "lease management failed"
	}
	scheduler.WriteJSON(w, status, map[string]any{"error": map[string]string{"code": code, "message": msg}})
}

func decode(r *http.Request, v any) error {
	body, err := io.ReadAll(io.LimitReader(r.Body, 64<<10))
	if err != nil {
		return ErrInvalid
	}
	if len(strings.TrimSpace(string(body))) == 0 {
		return nil
	}
	dec := json.NewDecoder(strings.NewReader(string(body)))
	dec.DisallowUnknownFields()
	if err := dec.Decode(v); err != nil {
		return ErrInvalid
	}
	return nil
}

func parseTimeParam(raw string) (*time.Time, error) {
	if strings.TrimSpace(raw) == "" {
		return nil, nil
	}
	t, err := time.Parse(time.RFC3339, raw)
	if err != nil {
		return nil, ErrInvalid
	}
	return &t, nil
}

// ServeScheduler handles hold routes and the two lease administration routes.
func (h Handler) ServeScheduler(w http.ResponseWriter, r *http.Request, caller scheduler.CallerIdentity) bool {
	if h.Service == nil {
		return false
	}
	path := r.URL.Path
	ctx := r.Context()
	switch {
	case path == holdsPath && r.Method == http.MethodPost:
		var req CreateRequest
		if err := decode(r, &req); err != nil {
			writeErr(w, err)
			return true
		}
		hold, err := h.Service.Create(ctx, caller, req)
		if err != nil {
			writeErr(w, err)
			return true
		}
		scheduler.WriteJSON(w, http.StatusOK, hold)
		return true

	case path == holdsPath && r.Method == http.MethodGet:
		q := r.URL.Query()
		from, err := parseTimeParam(q.Get("from"))
		if err != nil {
			writeErr(w, err)
			return true
		}
		to, err := parseTimeParam(q.Get("to"))
		if err != nil {
			writeErr(w, err)
			return true
		}
		f := ListFilter{HolderAppID: strings.TrimSpace(q.Get("holder_app_id")), GPUUUID: strings.TrimSpace(q.Get("gpu_uuid")), From: from, To: to}
		if st := strings.TrimSpace(q.Get("state")); st != "" {
			f.States = strings.Split(st, ",")
		}
		holds, err := h.Service.List(ctx, caller, f)
		if err != nil {
			writeErr(w, err)
			return true
		}
		scheduler.WriteJSON(w, http.StatusOK, map[string]any{"holds": holds})
		return true

	case path == holdsPath+"/suggest" && r.Method == http.MethodGet:
		app := strings.TrimSpace(r.URL.Query().Get("holder_app_id"))
		if app == "" {
			app = caller.AppID
		}
		if !scheduler.IsAdminCaller(caller) && app != caller.AppID {
			writeErr(w, ErrForbidden)
			return true
		}
		sug, err := h.Service.Suggest(ctx, app, strings.TrimSpace(r.URL.Query().Get("config_key")))
		if err != nil {
			writeErr(w, err)
			return true
		}
		scheduler.WriteJSON(w, http.StatusOK, sug)
		return true

	case strings.HasPrefix(path, holdsPath+"/"):
		parts := strings.Split(strings.TrimPrefix(path, holdsPath+"/"), "/")
		id := parts[0]
		switch {
		case len(parts) == 1 && r.Method == http.MethodGet:
			hold, err := h.Service.Get(ctx, caller, id, r.URL.Query().Get("series") != "false")
			if err != nil {
				writeErr(w, err)
				return true
			}
			scheduler.WriteJSON(w, http.StatusOK, hold)
		case len(parts) == 1 && r.Method == http.MethodPatch:
			var req PatchRequest
			if err := decode(r, &req); err != nil {
				writeErr(w, err)
				return true
			}
			hold, err := h.Service.Patch(ctx, caller, id, req)
			if err != nil {
				writeErr(w, err)
				return true
			}
			scheduler.WriteJSON(w, http.StatusOK, hold)
		case len(parts) == 2 && parts[1] == "release" && r.Method == http.MethodPost:
			var req ActionRequest
			if err := decode(r, &req); err != nil {
				writeErr(w, err)
				return true
			}
			hold, err := h.Service.Release(ctx, caller, id, req)
			if err != nil {
				writeErr(w, err)
				return true
			}
			scheduler.WriteJSON(w, http.StatusOK, hold)
		case len(parts) == 2 && parts[1] == "force-clear" && r.Method == http.MethodPost:
			var req ActionRequest
			if err := decode(r, &req); err != nil {
				writeErr(w, err)
				return true
			}
			res, err := h.Service.ForceClear(ctx, caller, id, req)
			if err != nil {
				writeErr(w, err)
				return true
			}
			scheduler.WriteJSON(w, http.StatusOK, res)
		default:
			writeErr(w, ErrNotFound)
		}
		return true

	case strings.HasPrefix(path, leasesPath):
		parts := strings.Split(strings.TrimPrefix(path, leasesPath), "/")
		switch {
		case len(parts) == 1 && r.Method == http.MethodPatch:
			var req LeasePatchRequest
			if err := decode(r, &req); err != nil {
				writeErr(w, err)
				return true
			}
			if err := h.Service.PatchLease(ctx, caller, parts[0], req); err != nil {
				writeErr(w, err)
				return true
			}
			scheduler.WriteJSON(w, http.StatusOK, map[string]any{"lease_id": parts[0], "patched": true})
			return true
		case len(parts) == 2 && parts[1] == "terminate" && r.Method == http.MethodPost:
			var req ActionRequest
			if err := decode(r, &req); err != nil {
				writeErr(w, err)
				return true
			}
			if err := h.Service.TerminateLease(ctx, caller, parts[0], req); err != nil {
				writeErr(w, err)
				return true
			}
			scheduler.WriteJSON(w, http.StatusOK, map[string]any{"lease_id": parts[0], "terminated": true})
			return true
		}
		return false
	}
	return false
}
