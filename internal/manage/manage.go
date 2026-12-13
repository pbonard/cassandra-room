// Package manage is a node's management API (Cassandra's Management API
// for Apache Cassandra, and the nodetool commands an operator needs), over
// HTTP with JSON bodies:
//
//	GET    /api/v1/health          liveness: the process answers
//	GET    /api/v1/ready           readiness: in the ring and serving clients
//	GET    /api/v1/node            this node (db.NodeInfo)
//	GET    /api/v1/nodes           every node of the cluster
//	GET    /api/v1/ring?keyspace=  ranges with their replicas (describering)
//	GET    /api/v1/keyspaces       the user keyspaces
//	POST   /api/v1/flush           flush every memtable
//	POST   /api/v1/decommission    leave the ring (asynchronous: see /node)
//	POST   /api/v1/cleanup?keyspace=
//	POST   /api/v1/removenode?node=<address or host id>
//	POST   /api/v1/cancel?node=<address or host id>  give up the join of a
//	                               node gone for good
//	POST   /api/v1/cms?members=a,b reconfigure the metadata service
//	POST   /api/v1/repair          {"keyspace","table","start","end","incremental"}:
//	                               a range (start, end] when given, else
//	                               everything; incremental: only unrepaired data
//	GET    /api/v1/repair?keyspace= repaired, unrepaired and pending bytes
//	POST   /api/v1/snapshots       {"name","keyspaces"}: the snapshot's files
//	DELETE /api/v1/snapshots/{name}
//	POST   /api/v1/import          {"keyspace","table","files"}
//	POST   /api/v1/load            {"keyspace","table","files","consistency"}:
//	                               writes sstables' rows through the
//	                               coordinator, to their replicas here
//	                               (sstableloader); the default is ALL
//	POST   /api/v1/commitlog/archive  closes the commit log segment; the
//	                               archived segments {"files"}
//	POST   /api/v1/commitlog/replay   {"files","tables","until"}: replays
//	                               archived segments (point in time)
//	GET    /metrics                Prometheus metrics
//	GET    /debug/pprof/           Go's runtime profiles (net/http/pprof), only
//	                               with Profiles: goroutine?debug=2 (every
//	                               goroutine's stack), heap, profile, mutex,
//	                               block, trace
//
// Errors are {"error": "..."} with a 4xx or 5xx status.
package manage

import (
	"encoding/json"
	"errors"
	"fmt"
	"log"
	"net/http"
	"net/http/pprof"
	"strconv"
	"strings"
	"sync"

	"github.com/prometheus/client_golang/prometheus/promhttp"

	"github.com/pbonard/cassandra-room/internal/db"
)

// Handler serves the management API of a node; serving reports whether the
// node accepts client connections (for readiness).
func Handler(d *db.DB, serving func() bool) http.Handler {
	h := &handler{d: d, serving: serving}
	mux := http.NewServeMux()
	mux.HandleFunc("GET /api/v1/health", func(w http.ResponseWriter, _ *http.Request) { writeJSON(w, map[string]string{"status": "ok"}) })
	mux.HandleFunc("GET /api/v1/ready", h.ready)
	mux.HandleFunc("GET /api/v1/node", func(w http.ResponseWriter, _ *http.Request) { writeJSON(w, d.LocalNode()) })
	mux.HandleFunc("GET /api/v1/nodes", func(w http.ResponseWriter, _ *http.Request) { writeJSON(w, d.Nodes()) })
	mux.HandleFunc("GET /api/v1/ring", h.ring)
	mux.HandleFunc("GET /api/v1/keyspaces", func(w http.ResponseWriter, _ *http.Request) { writeJSON(w, d.Keyspaces()) })
	mux.HandleFunc("POST /api/v1/flush", func(w http.ResponseWriter, _ *http.Request) { h.done(w, d.Flush()) })
	mux.HandleFunc("POST /api/v1/decommission", h.decommission)
	mux.HandleFunc("POST /api/v1/cleanup", func(w http.ResponseWriter, r *http.Request) {
		n, err := d.Cleanup(r.URL.Query().Get("keyspace"))
		h.result(w, map[string]int{"tables": n}, err)
	})
	mux.HandleFunc("POST /api/v1/removenode", func(w http.ResponseWriter, r *http.Request) {
		h.done(w, d.RemoveNode(r.URL.Query().Get("node")))
	})
	mux.HandleFunc("POST /api/v1/cancel", func(w http.ResponseWriter, r *http.Request) {
		h.done(w, d.CancelMovement(r.URL.Query().Get("node")))
	})
	mux.HandleFunc("POST /api/v1/cms", func(w http.ResponseWriter, r *http.Request) {
		q := r.URL.Query()
		switch {
		case q.Has("resume"):
			h.done(w, d.ResumeCMSReconfiguration())
		case q.Has("cancel"):
			h.done(w, d.CancelCMSReconfiguration())
		default:
			h.done(w, d.ReconfigureCMS(splitList(q.Get("members"))))
		}
	})
	mux.HandleFunc("GET /api/v1/cms", func(w http.ResponseWriter, _ *http.Request) { writeJSON(w, d.CMSState()) })
	mux.HandleFunc("POST /api/v1/repair", h.repair)
	mux.HandleFunc("GET /api/v1/repair", func(w http.ResponseWriter, r *http.Request) {
		writeJSON(w, d.RepairStatus(r.URL.Query().Get("keyspace")))
	})
	mux.HandleFunc("POST /api/v1/snapshots", h.snapshot)
	mux.HandleFunc("DELETE /api/v1/snapshots/{name}", func(w http.ResponseWriter, r *http.Request) {
		h.done(w, d.ClearSnapshot(r.PathValue("name")))
	})
	mux.HandleFunc("POST /api/v1/import", h.importFiles)
	mux.HandleFunc("POST /api/v1/load", h.load)
	mux.HandleFunc("POST /api/v1/commitlog/archive", func(w http.ResponseWriter, r *http.Request) {
		files, err := d.ArchiveCommitLog()
		h.result(w, map[string][]string{"files": files}, err)
	})
	mux.HandleFunc("POST /api/v1/commitlog/replay", func(w http.ResponseWriter, r *http.Request) {
		var req db.ReplayRequest
		if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
			writeError(w, http.StatusBadRequest, err)
			return
		}
		res, err := d.Replay(req)
		h.result(w, res, err)
	})
	mux.Handle("GET /metrics", promhttp.HandlerFor(d.Registry(), promhttp.HandlerOpts{}))
	return mux
}

type handler struct {
	d       *db.DB
	serving func() bool

	mu             sync.Mutex
	decommissioned error // the result of a finished decommission
	decommissionOn bool
}

func (h *handler) ready(w http.ResponseWriter, _ *http.Request) {
	if !h.d.Ready() || h.serving != nil && !h.serving() {
		writeError(w, http.StatusServiceUnavailable, errors.New("not ready"))
		return
	}
	writeJSON(w, map[string]string{"status": "ready"})
}

func (h *handler) ring(w http.ResponseWriter, r *http.Request) {
	ranges, err := h.d.Ring(r.URL.Query().Get("keyspace"))
	if err != nil {
		writeError(w, http.StatusBadRequest, err)
		return
	}
	writeJSON(w, ranges)
}

// decommission starts leaving the ring and answers at once (it streams the
// node's data away first, which takes long); a second call reports the
// outcome of the first.
func (h *handler) decommission(w http.ResponseWriter, _ *http.Request) {
	h.mu.Lock()
	defer h.mu.Unlock()
	if h.decommissionOn {
		w.WriteHeader(http.StatusAccepted)
		writeJSON(w, map[string]string{"status": "decommissioning"})
		return
	}
	if h.decommissioned != nil {
		err := h.decommissioned
		h.decommissioned = nil
		writeError(w, http.StatusInternalServerError, err)
		return
	}
	h.decommissionOn = true
	go func() {
		err := h.d.Decommission()
		if err != nil {
			log.Printf("decommission: %v", err)
		}
		h.mu.Lock()
		h.decommissionOn, h.decommissioned = false, err
		h.mu.Unlock()
	}()
	w.WriteHeader(http.StatusAccepted)
	writeJSON(w, map[string]string{"status": "decommissioning"})
}

// RepairRequest asks for a repair of a keyspace (or of one of its tables),
// over the range (Start, End] when both are given.
type RepairRequest struct {
	Keyspace string `json:"keyspace"`
	Table    string `json:"table,omitempty"`
	Start    string `json:"start,omitempty"`
	End      string `json:"end,omitempty"`
	// Incremental repairs only the data no repair has covered yet.
	Incremental bool `json:"incremental,omitempty"`
	// Force runs an incremental repair with the replicas that are up; the
	// data is then not marked repaired if one is down.
	Force bool `json:"force,omitempty"`
	// Preview compares the replicas' trees and streams nothing:
	// "unrepaired", "repaired" or "all".
	Preview string `json:"preview,omitempty"`
}

func (h *handler) repair(w http.ResponseWriter, r *http.Request) {
	var req RepairRequest
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		writeError(w, http.StatusBadRequest, err)
		return
	}
	var st db.RepairStats
	var err error
	if req.Force || req.Preview != "" {
		o := db.RepairOptions{Keyspace: req.Keyspace, Table: req.Table, Force: req.Force, Preview: req.Preview}
		if req.Start != "" || req.End != "" {
			start, err1 := strconv.ParseInt(req.Start, 10, 64)
			end, err2 := strconv.ParseInt(req.End, 10, 64)
			if err := errors.Join(err1, err2); err != nil {
				writeError(w, http.StatusBadRequest, fmt.Errorf("bad range: %w", err))
				return
			}
			o.Ranged, o.Start, o.End = true, start, end
		} else if req.Table != "" {
			writeError(w, http.StatusBadRequest, errors.New("a table repair needs a range"))
			return
		}
		if req.Force && req.Preview == "" && !req.Incremental {
			writeError(w, http.StatusBadRequest, errors.New("force applies to incremental repairs and previews"))
			return
		}
		st, err = h.d.RepairIncrementalWith(o)
		h.result(w, st, err)
		return
	}
	if req.Start == "" && req.End == "" {
		if req.Table != "" {
			writeError(w, http.StatusBadRequest, errors.New("a table repair needs a range"))
			return
		}
		if req.Incremental {
			st, err = h.d.RepairIncremental(req.Keyspace)
		} else {
			st, err = h.d.Repair(req.Keyspace)
		}
	} else {
		start, err1 := strconv.ParseInt(req.Start, 10, 64)
		end, err2 := strconv.ParseInt(req.End, 10, 64)
		if err := errors.Join(err1, err2); err != nil {
			writeError(w, http.StatusBadRequest, fmt.Errorf("bad range: %w", err))
			return
		}
		if req.Incremental {
			st, err = h.d.RepairRangeIncremental(req.Keyspace, req.Table, start, end)
		} else {
			st, err = h.d.RepairRange(req.Keyspace, req.Table, start, end)
		}
	}
	h.result(w, st, err)
}

// SnapshotRequest asks for a snapshot of the keyspaces (all user ones if
// none).
type SnapshotRequest struct {
	Name      string   `json:"name"`
	Keyspaces []string `json:"keyspaces,omitempty"`
}

func (h *handler) snapshot(w http.ResponseWriter, r *http.Request) {
	var req SnapshotRequest
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		writeError(w, http.StatusBadRequest, err)
		return
	}
	tables, err := h.d.Snapshot(req.Name, req.Keyspaces)
	if err != nil {
		_ = h.d.ClearSnapshot(req.Name)
	}
	if tables == nil {
		tables = []db.SnapshotTable{}
	}
	h.result(w, tables, err)
}

// ImportRequest asks to load sstables into a table.
type ImportRequest struct {
	Keyspace string   `json:"keyspace"`
	Table    string   `json:"table"`
	Files    []string `json:"files"`
}

func (h *handler) importFiles(w http.ResponseWriter, r *http.Request) {
	var req ImportRequest
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		writeError(w, http.StatusBadRequest, err)
		return
	}
	h.done(w, h.d.Import(req.Keyspace, req.Table, req.Files))
}

// LoadRequest is the body of POST /api/v1/load.
type LoadRequest struct {
	Keyspace    string   `json:"keyspace"`
	Table       string   `json:"table"`
	Files       []string `json:"files"`
	Consistency string   `json:"consistency,omitempty"` // ALL if empty
}

func (h *handler) load(w http.ResponseWriter, r *http.Request) {
	var req LoadRequest
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		writeError(w, http.StatusBadRequest, err)
		return
	}
	if req.Consistency == "" {
		req.Consistency = "ALL"
	}
	cl, err := db.ParseConsistency(req.Consistency)
	if err != nil {
		writeError(w, http.StatusBadRequest, err)
		return
	}
	res, err := h.d.Load(req.Keyspace, req.Table, req.Files, cl)
	h.result(w, res, err)
}

func (h *handler) done(w http.ResponseWriter, err error) {
	h.result(w, map[string]string{"status": "done"}, err)
}

func (h *handler) result(w http.ResponseWriter, v any, err error) {
	if err != nil {
		writeError(w, http.StatusInternalServerError, err)
		return
	}
	writeJSON(w, v)
}

func writeJSON(w http.ResponseWriter, v any) {
	w.Header().Set("Content-Type", "application/json")
	_ = json.NewEncoder(w).Encode(v)
}

func writeError(w http.ResponseWriter, code int, err error) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(code)
	_ = json.NewEncoder(w).Encode(map[string]string{"error": err.Error()})
}

func splitList(s string) []string {
	var out []string
	for _, m := range strings.Split(s, ",") {
		if m = strings.TrimSpace(m); m != "" {
			out = append(out, m)
		}
	}
	return out
}

// Profiles serves Go's runtime profiles at /debug/pprof/ besides h: the
// stacks of every goroutine, the heap, CPU, mutex and block profiles and
// execution traces of the running process. Wrap it in RequireClientCert like
// the rest of the API: the profiles show the process's internals.
func Profiles(h http.Handler) http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("GET /debug/pprof/", pprof.Index)
	mux.HandleFunc("GET /debug/pprof/cmdline", pprof.Cmdline)
	mux.HandleFunc("GET /debug/pprof/profile", pprof.Profile)
	mux.HandleFunc("GET /debug/pprof/symbol", pprof.Symbol)
	mux.HandleFunc("GET /debug/pprof/trace", pprof.Trace)
	mux.Handle("/", h)
	return mux
}

// RequireClientCert answers 401 to requests without a verified client
// certificate, except the probes and metrics (GET /api/v1/health,
// /api/v1/ready, /metrics): kubelets and scrapers cannot present one. The
// TLS configuration verifies a certificate if given
// (tls.VerifyClientCertIfGiven); this requires it.
func RequireClientCert(h http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		open := r.Method == http.MethodGet && (r.URL.Path == "/api/v1/health" || r.URL.Path == "/api/v1/ready" || r.URL.Path == "/metrics")
		if !open && (r.TLS == nil || len(r.TLS.VerifiedChains) == 0) {
			writeError(w, http.StatusUnauthorized, errors.New("a client certificate is required"))
			return
		}
		h.ServeHTTP(w, r)
	})
}
