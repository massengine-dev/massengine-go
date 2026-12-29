package massengine

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

func TestClientSDKLifecycle(t *testing.T) {
	var seenUserAgent atomic.Value

	mux := http.NewServeMux()
	mux.HandleFunc("GET /v1/health", func(w http.ResponseWriter, _ *http.Request) {
		_ = json.NewEncoder(w).Encode(map[string]string{"status": "ok"})
	})
	mux.HandleFunc("PUT /v1/tenants/{tenant}/quota", func(w http.ResponseWriter, r *http.Request) {
		seenUserAgent.Store(r.Header.Get("User-Agent"))
		var q TenantQuota
		_ = json.NewDecoder(r.Body).Decode(&q)
		_ = json.NewEncoder(w).Encode(map[string]any{"tenant": r.PathValue("tenant"), "quota": q})
	})
	mux.HandleFunc("POST /v1/tenants/{tenant}/keys", func(w http.ResponseWriter, r *http.Request) {
		_ = json.NewEncoder(w).Encode(map[string]any{"tenant": r.PathValue("tenant"), "key": "mk_go_test_key"})
	})
	mux.HandleFunc("POST /v1/tenants/{tenant}/ingest", func(w http.ResponseWriter, r *http.Request) {
		var body struct {
			Docs []Doc `json:"docs"`
		}
		_ = json.NewDecoder(r.Body).Decode(&body)
		_ = json.NewEncoder(w).Encode(IngestResponse{Ingested: len(body.Docs)})
	})
	mux.HandleFunc("POST /v1/search", func(w http.ResponseWriter, _ *http.Request) {
		_ = json.NewEncoder(w).Encode(SearchResponse{
			Hits:   []Hit{{ID: "go-1", DocID: 1, Score: 0.98}},
			TookMs: 1.25,
		})
	})
	mux.HandleFunc("GET /v1/tenants/{tenant}", func(w http.ResponseWriter, r *http.Request) {
		_ = json.NewEncoder(w).Encode(TenantSummary{
			Tenant:    r.PathValue("tenant"),
			DocCount:  2,
			ByteCount: 4096,
		})
	})
	mux.HandleFunc("GET /v1/tenants/{tenant}/usage", func(w http.ResponseWriter, r *http.Request) {
		_ = json.NewEncoder(w).Encode(TenantUsage{
			Tenant:         r.PathValue("tenant"),
			Plan:           "pro",
			PartitionCount: 2,
			LiveDocs:       2,
			LiveBytes:      8192,
			MaxDocs:        100,
			MaxBytes:       1073741824,
			ReadUnits:      1,
			WriteUnits:     2,
			SearchLatency: LatencyStats{
				Count: 5,
				AvgMs: 0.85,
				P50Ms: 0.70,
				P95Ms: 1.40,
				P99Ms: 1.90,
				Buckets: []LatencyBucket{
					{LeMs: "1", Count: 4},
					{LeMs: "2.5", Count: 5},
				},
			},
		})
	})
	mux.HandleFunc("GET /v1/usage", func(w http.ResponseWriter, _ *http.Request) {
		_ = json.NewEncoder(w).Encode(UsageReport{
			Tenants: []TenantUsage{
				{Tenant: "acme", LiveDocs: 2, LiveBytes: 8192},
			},
			TotalLiveDocs:   2,
			TotalLiveBytes:  8192,
			TotalReadUnits:  1,
			TotalWriteUnits: 2,
		})
	})
	mux.HandleFunc("GET /v1/tenants/{tenant}/docs/{id...}", func(w http.ResponseWriter, r *http.Request) {
		if strings.HasSuffix(r.Header.Get("Authorization"), "revoked") {
			w.WriteHeader(http.StatusUnauthorized)
			_ = json.NewEncoder(w).Encode(map[string]string{"error": "unauthorized"})
			return
		}
		_ = json.NewEncoder(w).Encode(DocResponse{ID: r.PathValue("id"), Tenant: r.PathValue("tenant")})
	})

	ts := httptest.NewServer(mux)
	defer ts.Close()

	ctx := context.Background()
	admin := New(Options{BaseURL: ts.URL, APIKey: "  admin-key  "})

	healthy, err := admin.Health(ctx)
	if err != nil || !healthy {
		t.Fatalf("Health: healthy=%v err=%v", healthy, err)
	}

	q, err := admin.SetTenantQuota(ctx, "acme", TenantQuota{
		Plan:     "pro",
		MaxDocs:  100,
		MaxBytes: 1073741824,
	})
	if err != nil || q.Plan != "pro" || q.MaxDocs != 100 || q.MaxBytes != 1073741824 {
		t.Fatalf("SetTenantQuota: %+v, err=%v", q, err)
	}
	if gotUA, _ := seenUserAgent.Load().(string); gotUA != "massengine-go/2.0.0" {
		t.Fatalf("expected User-Agent massengine-go/2.0.0, got %q", gotUA)
	}

	tKey, err := admin.CreateTenantKey(ctx, "acme", "")
	if err != nil || !strings.HasPrefix(tKey, "mk_") {
		t.Fatalf("CreateTenantKey: %q, err=%v", tKey, err)
	}

	cli := New(Options{BaseURL: ts.URL, APIKey: tKey})
	ing, err := cli.Ingest(ctx, "acme", []Doc{
		{ID: "go-1", Vector: []float32{1, 0}},
		{ID: "go-2", Vector: []float32{0, 1}},
	})
	if err != nil || ing.Ingested != 2 {
		t.Fatalf("Ingest: %+v, err=%v", ing, err)
	}

	sr, err := cli.Search(ctx, SearchRequest{Tenant: "acme", Vector: []float32{1, 0}, K: 5})
	if err != nil || len(sr.Hits) != 1 || sr.Hits[0].ID != "go-1" || sr.TookMs != 1.25 {
		t.Fatalf("Search: %+v, err=%v", sr, err)
	}

	tsum, err := cli.GetTenant(ctx, "acme")
	if err != nil || tsum.Tenant != "acme" || tsum.DocCount != 2 || tsum.ByteCount != 4096 {
		t.Fatalf("GetTenant: %+v, err=%v", tsum, err)
	}

	u, err := cli.GetTenantUsage(ctx, "acme")
	if err != nil || u.Plan != "pro" || u.LiveDocs != 2 || u.LiveBytes != 8192 || u.MaxBytes != 1073741824 || u.PartitionCount != 2 || u.SearchLatency.P95Ms != 1.40 {
		t.Fatalf("GetTenantUsage: %+v, err=%v", u, err)
	}

	rep, err := admin.ListUsage(ctx)
	if err != nil || rep.TotalLiveBytes != 8192 || rep.TotalLiveDocs != 2 {
		t.Fatalf("ListUsage: %+v, err=%v", rep, err)
	}

	revoked := New(Options{BaseURL: ts.URL, APIKey: "revoked"})
	_, err = revoked.GetDoc(ctx, "acme", "go-1")
	var apiErr *APIError
	if !errors.As(err, &apiErr) || apiErr.StatusCode != http.StatusUnauthorized {
		t.Fatalf("expected 401 APIError, got: %v", err)
	}
}

func TestHybridLexicalAndSparseSearch(t *testing.T) {
	var mu sync.Mutex
	var searchBodies []map[string]any
	var ingestDocs []Doc

	mux := http.NewServeMux()
	mux.HandleFunc("POST /v1/tenants/{tenant}/ingest", func(w http.ResponseWriter, r *http.Request) {
		var req struct {
			Docs []Doc `json:"docs"`
		}
		_ = json.NewDecoder(r.Body).Decode(&req)
		mu.Lock()
		ingestDocs = append(ingestDocs, req.Docs...)
		mu.Unlock()
		_ = json.NewEncoder(w).Encode(IngestResponse{Ingested: len(req.Docs)})
	})
	mux.HandleFunc("GET /v1/tenants/{tenant}/docs/{id...}", func(w http.ResponseWriter, r *http.Request) {
		_ = json.NewEncoder(w).Encode(DocResponse{
			ID:            r.PathValue("id"),
			Tenant:        r.PathValue("tenant"),
			SparseIndices: []uint32{10, 42},
			SparseValues:  []float32{1.5, 0.75},
			Metadata:      json.RawMessage(`{"title":"consensus raft"}`),
		})
	})
	mux.HandleFunc("GET /v1/tenants/{tenant}/export", func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "application/x-ndjson")
		_, _ = w.Write([]byte("{\"id\":\"h-1\",\"vector\":[1,0],\"sparse_indices\":[10,42],\"sparse_values\":[1.5,0.75]}\n"))
	})
	mux.HandleFunc("POST /v1/search", func(w http.ResponseWriter, r *http.Request) {
		var raw map[string]any
		_ = json.NewDecoder(r.Body).Decode(&raw)
		mu.Lock()
		searchBodies = append(searchBodies, raw)
		mu.Unlock()
		_ = json.NewEncoder(w).Encode(SearchResponse{
			Hits:   []Hit{{ID: "h-1", DocID: 1, Score: 0.0328}},
			TookMs: 0.45,
		})
	})
	mux.HandleFunc("POST /v1/search/batch", func(w http.ResponseWriter, r *http.Request) {
		var raw struct {
			Queries []map[string]any `json:"queries"`
		}
		_ = json.NewDecoder(r.Body).Decode(&raw)
		mu.Lock()
		searchBodies = append(searchBodies, raw.Queries...)
		mu.Unlock()
		res := make([]SearchResponse, len(raw.Queries))
		for i := range res {
			res[i] = SearchResponse{Hits: []Hit{{ID: "h-1", DocID: 1, Score: 1.2}}}
		}
		_ = json.NewEncoder(w).Encode(BatchSearchResponse{Results: res})
	})

	ts := httptest.NewServer(mux)
	defer ts.Close()

	cli := New(Options{BaseURL: ts.URL, APIKey: "mk_hybrid"})
	ctx := context.Background()

	// 1. Ingest with sparse_indices + sparse_values
	if _, err := cli.Ingest(ctx, "acme", []Doc{{
		ID:            "h-1",
		Vector:        []float32{1, 0},
		SparseIndices: []uint32{10, 42},
		SparseValues:  []float32{1.5, 0.75},
		Metadata:      json.RawMessage(`{"title":"consensus raft"}`),
	}}); err != nil {
		t.Fatalf("Ingest sparse doc: %v", err)
	}

	gotDoc, err := cli.GetDoc(ctx, "acme", "h-1")
	if err != nil || len(gotDoc.SparseIndices) != 2 || gotDoc.SparseIndices[1] != 42 || gotDoc.SparseValues[0] != 1.5 {
		t.Fatalf("GetDoc sparse: %+v err=%v", gotDoc, err)
	}
	exported, err := cli.ExportTenant(ctx, "acme")
	if err != nil || len(exported) != 1 || len(exported[0].SparseIndices) != 2 {
		t.Fatalf("ExportTenant sparse: %+v err=%v", exported, err)
	}

	// 2. Pure BM25 lexical search (Vector omitted)
	if _, err := cli.Search(ctx, SearchRequest{
		Tenant:    "acme",
		QueryText: "consensus raft",
		K:         5,
	}); err != nil {
		t.Fatalf("Pure BM25 Search: %v", err)
	}

	// 3. Pure sparse vector search (Vector omitted)
	if _, err := cli.Search(ctx, SearchRequest{
		Tenant:        "acme",
		SparseIndices: []uint32{10, 42},
		SparseValues:  []float32{1.0, 0.5},
		K:             5,
	}); err != nil {
		t.Fatalf("Pure Sparse Search: %v", err)
	}

	// 4. Hybrid dense + BM25 + sparse RRF with HybridAlpha & SkipMeta
	alpha := float32(0.65)
	if _, err := cli.Search(ctx, SearchRequest{
		Tenant:        "acme",
		Vector:        []float32{1, 0},
		QueryText:     "consensus",
		HybridAlpha:   &alpha,
		SparseIndices: []uint32{10},
		SparseValues:  []float32{0.8},
		SkipMeta:      true,
		K:             10,
	}); err != nil {
		t.Fatalf("Hybrid RRF Search: %v", err)
	}

	// 5. BatchSearch mixing pure BM25 and pure sparse
	if _, err := cli.BatchSearch(ctx, []SearchRequest{
		{Tenant: "acme", QueryText: "raft", K: 3},
		{Tenant: "acme", SparseIndices: []uint32{42}, SparseValues: []float32{1.2}, K: 3},
	}); err != nil {
		t.Fatalf("Hybrid BatchSearch: %v", err)
	}

	mu.Lock()
	if len(ingestDocs) != 1 || len(ingestDocs[0].SparseIndices) != 2 {
		t.Fatalf("expected sparse fields in ingested doc, got %+v", ingestDocs)
	}
	if _, hasVec := searchBodies[0]["vector"]; hasVec {
		t.Fatalf("pure BM25 search JSON should omit empty vector: %+v", searchBodies[0])
	}
	if _, hasVec := searchBodies[1]["vector"]; hasVec {
		t.Fatalf("pure sparse search JSON should omit empty vector: %+v", searchBodies[1])
	}
	if searchBodies[2]["skip_meta"] != true || searchBodies[2]["query_text"] != "consensus" {
		t.Fatalf("unexpected hybrid search body: %+v", searchBodies[2])
	}
	beforeCount := len(searchBodies)
	mu.Unlock()

	// 6. Client-side validation rejects invalid sparse/hybrid inputs without contacting server
	badAlphaLow := float32(-0.1)
	badAlphaHigh := float32(1.2)
	badAlphaNaN := float32(math.NaN())
	for _, badReq := range []SearchRequest{
		{Tenant: "acme", QueryText: "   ", K: 5},
		{Tenant: "acme", Vector: []float32{1, 0}, HybridAlpha: &badAlphaLow, K: 5},
		{Tenant: "acme", Vector: []float32{1, 0}, HybridAlpha: &badAlphaHigh, K: 5},
		{Tenant: "acme", Vector: []float32{1, 0}, HybridAlpha: &badAlphaNaN, K: 5},
		{Tenant: "acme", SparseIndices: []uint32{1, 2}, SparseValues: []float32{0.5}, K: 5},
		{Tenant: "acme", SparseIndices: []uint32{1}, SparseValues: []float32{float32(math.NaN())}, K: 5},
		{Tenant: "acme", Vector: []float32{float32(math.Inf(1)), 0}, K: 5},
	} {
		if _, err := cli.Search(ctx, badReq); err == nil {
			t.Fatalf("expected client-side error for invalid SearchRequest %+v", badReq)
		}
	}
	if _, err := cli.Ingest(ctx, "acme", []Doc{{
		ID:            "bad-sparse",
		Vector:        []float32{1, 0},
		SparseIndices: []uint32{1},
		SparseValues:  []float32{0.5, 0.9},
	}}); err == nil {
		t.Fatal("expected client-side error for mismatched Doc sparse lengths")
	}

	mu.Lock()
	afterCount := len(searchBodies)
	mu.Unlock()
	if afterCount != beforeCount {
		t.Fatal("server should not be contacted when hybrid/sparse validation fails")
	}
}

func TestPathSegmentValidation(t *testing.T) {
	var hitServer atomic.Bool
	ts := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		hitServer.Store(true)
		w.WriteHeader(http.StatusOK)
	}))
	defer ts.Close()

	cli := New(Options{BaseURL: ts.URL, APIKey: "mk_valid"})
	ctx := context.Background()

	badAdminTenants := []string{"", ".", "..", "acme/evil", "acme\\evil", "acme\x00", "acme\n", "acme\x7f"}
	for _, bt := range badAdminTenants {
		if _, err := cli.GetTenant(ctx, bt); err == nil {
			t.Fatalf("expected error for bad tenant %q", bt)
		}
		if _, err := cli.DeleteTenant(ctx, bt); err == nil {
			t.Fatalf("expected error for bad tenant %q in DeleteTenant", bt)
		}
	}

	badScopedTenants := []string{".", "..", "acme/evil", "acme\\evil", "acme\x00", "acme\n", "acme\x7f"}
	for _, bt := range badScopedTenants {
		if _, err := cli.GetDoc(ctx, bt, "doc-1"); err == nil {
			t.Fatalf("expected error for bad tenant %q in GetDoc", bt)
		}
	}

	badDocIDs := []string{"", ".", "..", "batch-get", "doc\x00", "doc\r\n", "doc\x7f", "a/../b", "a/./b", "/lead", "trail/", "a//b"}
	for _, bid := range badDocIDs {
		if _, err := cli.Ingest(ctx, "acme", []Doc{{ID: bid, Vector: []float32{1, 0}}}); err == nil {
			t.Fatalf("expected error for bad doc ID %q in Ingest", bid)
		}
		if _, err := cli.ImportTenant(ctx, "acme", []Doc{{ID: bid, Vector: []float32{1, 0}}}); err == nil {
			t.Fatalf("expected error for bad doc ID %q in ImportTenant", bid)
		}
		if _, err := cli.GetDoc(ctx, "acme", bid); err == nil {
			t.Fatalf("expected error for bad doc ID %q in GetDoc", bid)
		}
		if _, err := cli.PatchDoc(ctx, "acme", bid, PatchRequest{ReplaceMeta: true}); err == nil {
			t.Fatalf("expected error for bad doc ID %q in PatchDoc", bid)
		}
		if _, err := cli.BatchGetDocs(ctx, "acme", []string{bid}); err == nil {
			t.Fatalf("expected error for bad doc ID %q in BatchGetDocs", bid)
		}
		if err := cli.DeleteDoc(ctx, "acme", bid); err == nil {
			t.Fatalf("expected error for bad doc ID %q in DeleteDoc", bid)
		}
	}

	badDatabases := []string{".", "..", "db/evil", "db\\evil", "db\x00", "db\n"}
	for _, bdb := range badDatabases {
		if _, err := cli.GetDoc(ctx, "acme", "doc-1", bdb); err == nil {
			t.Fatalf("expected error for bad database %q in GetDoc", bdb)
		}
		if _, err := cli.GetDatabase(ctx, "acme", bdb); err == nil {
			t.Fatalf("expected error for bad database %q in GetDatabase", bdb)
		}
	}

	if hitServer.Load() {
		t.Fatal("server should never be contacted when path validation fails")
	}
}

func TestRedirectBlockedNoAuthLeak(t *testing.T) {
	var targetHit atomic.Bool
	var leakedAuth atomic.Value

	target := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		targetHit.Store(true)
		leakedAuth.Store(r.Header.Get("Authorization"))
		w.WriteHeader(http.StatusOK)
	}))
	defer target.Close()

	origin := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		http.Redirect(w, r, target.URL+"/steal", http.StatusFound)
	}))
	defer origin.Close()

	cli := New(Options{BaseURL: origin.URL, APIKey: "mk_super_secret_token"})
	_, err := cli.Ready(context.Background())
	var apiErr *APIError
	if !errors.As(err, &apiErr) || apiErr.StatusCode != http.StatusFound {
		t.Fatalf("expected 302 APIError, got: %v", err)
	}
	if targetHit.Load() {
		t.Fatalf("redirect target was contacted! leaked Authorization=%v", leakedAuth.Load())
	}
}

func TestInvalidBaseURLAndAPIKeyNoKeyLeak(t *testing.T) {
	for _, badURL := range []string{"ftp://example.com", "file:///etc/passwd", "javascript:alert(1)", "http://user:pass@example.com"} {
		if _, err := NewClient(Options{BaseURL: badURL}); err == nil {
			t.Fatalf("expected error for invalid BaseURL %q", badURL)
		}
	}

	secret := "mk_ultra_sensitive_secret_value"
	badKeys := []string{
		secret + "\r\nX-Injected: 1",
		secret + "\n",
		secret + "\x00",
		secret + " trailing-space-inside",
		"   ",
	}
	for _, bk := range badKeys {
		_, err := NewClient(Options{BaseURL: "https://massengine.com", APIKey: bk})
		if err == nil {
			t.Fatalf("expected error for invalid APIKey")
		}
		if strings.Contains(err.Error(), secret) {
			t.Fatalf("API key leaked in constructor error: %v", err)
		}

		deferred := New(Options{BaseURL: "https://massengine.com", APIKey: bk})
		if strings.Contains(fmt.Sprintf("%v %#v", deferred, deferred), secret) {
			t.Fatalf("API key leaked in Client formatting")
		}
		_, reqErr := deferred.Ready(context.Background())
		if reqErr == nil || strings.Contains(reqErr.Error(), secret) {
			t.Fatalf("expected redacted deferred error, got: %v", reqErr)
		}
	}
}

func TestTimeoutAndMaxResponseBytes(t *testing.T) {
	mux := http.NewServeMux()
	mux.HandleFunc("GET /v1/ready", func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{"ready":true,"padding":"` + strings.Repeat("a", 2048) + `"}`))
	})
	mux.HandleFunc("GET /v1/tenants/acme/export", func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "application/x-ndjson")
		for i := 0; i < 20; i++ {
			_, _ = fmt.Fprintf(w, "{\"id\":\"d-%d\",\"vector\":[1,2,3,4]}\n", i)
		}
	})
	mux.HandleFunc("POST /v1/flush", func(w http.ResponseWriter, _ *http.Request) {
		time.Sleep(150 * time.Millisecond)
		w.WriteHeader(http.StatusOK)
	})

	ts := httptest.NewServer(mux)
	defer ts.Close()

	smallCli := New(Options{BaseURL: ts.URL, MaxResponseBytes: 256})
	if _, err := smallCli.Ready(context.Background()); err == nil || !strings.Contains(err.Error(), "exceeds maximum size") {
		t.Fatalf("expected max response bytes error on Ready, got: %v", err)
	}
	if _, err := smallCli.ExportTenant(context.Background(), "acme"); err == nil || !strings.Contains(err.Error(), "exceeds maximum size") {
		t.Fatalf("expected max response bytes error on ExportTenant, got: %v", err)
	}

	fastTimeoutCli := New(Options{BaseURL: ts.URL, Timeout: 30 * time.Millisecond})
	if err := fastTimeoutCli.Flush(context.Background()); err == nil {
		t.Fatal("expected timeout error on slow Flush")
	}
}

func TestReady503ReturnsStatusWithoutAPIError(t *testing.T) {
	mode := atomic.Int32{}
	ts := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		switch mode.Load() {
		case 0:
			w.Header().Set("Content-Type", "application/json")
			w.WriteHeader(http.StatusServiceUnavailable)
			_, _ = w.Write([]byte(`{"ready":false,"unavailable_shards":[1,3]}`))
		case 1:
			w.Header().Set("Content-Type", "text/plain")
			w.WriteHeader(http.StatusServiceUnavailable)
			_, _ = w.Write([]byte("503 Bad Gateway"))
		case 2:
			w.Header().Set("Content-Type", "application/json")
			w.WriteHeader(http.StatusServiceUnavailable)
			_, _ = w.Write([]byte(`{"error":"cluster upstream not configured"}`))
		default:
			w.Header().Set("Content-Type", "application/json")
			w.WriteHeader(http.StatusInternalServerError)
			_, _ = w.Write([]byte(`{"error":"internal failure"}`))
		}
	}))
	defer ts.Close()

	cli := New(Options{BaseURL: ts.URL, APIKey: "mk_test"})
	st, err := cli.Ready(context.Background())
	if err != nil {
		t.Fatalf("expected nil error on 503 JSON ready status, got: %v", err)
	}
	if st.Ready || len(st.UnavailableShards) != 2 || st.UnavailableShards[0] != 1 || st.UnavailableShards[1] != 3 {
		t.Fatalf("unexpected ReadyStatus on 503: %+v", st)
	}

	for _, errMode := range []int32{1, 2, 3} {
		mode.Store(errMode)
		_, err = cli.Ready(context.Background())
		var apiErr *APIError
		if !errors.As(err, &apiErr) {
			t.Fatalf("mode %d: expected APIError, got: %v", errMode, err)
		}
	}
}

func TestEmptySearchVectorRejectedClientSide(t *testing.T) {
	var contacted atomic.Bool
	ts := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		contacted.Store(true)
		w.WriteHeader(http.StatusOK)
	}))
	defer ts.Close()

	cli := New(Options{BaseURL: ts.URL, APIKey: "mk_test"})
	ctx := context.Background()

	if _, err := cli.Search(ctx, SearchRequest{Tenant: "acme", K: 5}); err == nil {
		t.Fatal("expected validation error when Search vector is empty")
	}
	if _, err := cli.BatchSearch(ctx, nil); err == nil {
		t.Fatal("expected validation error when BatchSearch queries slice is empty")
	}
	if _, err := cli.BatchSearch(ctx, []SearchRequest{{Tenant: "acme", Vector: []float32{1, 0}, K: 5}, {Tenant: "acme", K: 5}}); err == nil {
		t.Fatal("expected validation error when BatchSearch contains empty vector")
	}
	if contacted.Load() {
		t.Fatal("server must not be contacted when search vector is empty")
	}
}

func TestSlashDocIDsAndServeMuxCompatibility(t *testing.T) {
	var seenRawPath atomic.Value
	mux := http.NewServeMux()
	mux.HandleFunc("POST /v1/tenants/{tenant}/docs/batch-get", func(w http.ResponseWriter, r *http.Request) {
		var req struct {
			IDs []string `json:"ids"`
		}
		_ = json.NewDecoder(r.Body).Decode(&req)
		docs := make([]DocResponse, len(req.IDs))
		for i, id := range req.IDs {
			docs[i] = DocResponse{ID: id, Tenant: r.PathValue("tenant")}
		}
		_ = json.NewEncoder(w).Encode(map[string]any{"docs": docs})
	})
	mux.HandleFunc("GET /v1/tenants/{tenant}/docs/{id...}", func(w http.ResponseWriter, r *http.Request) {
		seenRawPath.Store(r.URL.EscapedPath())
		_ = json.NewEncoder(w).Encode(DocResponse{ID: r.PathValue("id"), Tenant: r.PathValue("tenant")})
	})
	mux.HandleFunc("PATCH /v1/tenants/{tenant}/docs/{id...}", func(w http.ResponseWriter, r *http.Request) {
		_ = json.NewEncoder(w).Encode(DocResponse{ID: r.PathValue("id"), Tenant: r.PathValue("tenant"), Degraded: false})
	})
	mux.HandleFunc("DELETE /v1/tenants/{tenant}/docs/{id...}", func(w http.ResponseWriter, r *http.Request) {
		_ = json.NewEncoder(w).Encode(map[string]any{"deleted": true, "id": r.PathValue("id")})
	})

	ts := httptest.NewServer(mux)
	defer ts.Close()

	cli := New(Options{BaseURL: ts.URL, APIKey: "mk_test"})
	ctx := context.Background()

	slashID := "docs/2026/q1 report.pdf#0"
	doc, err := cli.GetDoc(ctx, "acme", slashID)
	if err != nil || doc.ID != slashID {
		t.Fatalf("GetDoc with slash ID failed: doc=%+v err=%v", doc, err)
	}
	if gotPath, _ := seenRawPath.Load().(string); gotPath != "/v1/tenants/acme/docs/docs/2026/q1%20report.pdf%230" {
		t.Fatalf("unexpected escaped path: %q", gotPath)
	}
	if _, err := cli.PatchDoc(ctx, "acme", slashID, PatchRequest{ReplaceMeta: true}); err != nil {
		t.Fatalf("PatchDoc with slash ID failed: %v", err)
	}
	batchDocs, err := cli.BatchGetDocs(ctx, "acme", []string{slashID})
	if err != nil || len(batchDocs) != 1 || batchDocs[0].ID != slashID {
		t.Fatalf("BatchGetDocs with slash ID failed: %+v err=%v", batchDocs, err)
	}
	if err := cli.DeleteDoc(ctx, "acme", slashID); err != nil {
		t.Fatalf("DeleteDoc with slash ID failed: %v", err)
	}
}

func TestMultiDatabaseCRUDAndScopedDataPlane(t *testing.T) {
	var mu sync.Mutex
	var requests []string
	var bodies []string
	recordReq := func(r *http.Request, body []byte) {
		mu.Lock()
		defer mu.Unlock()
		u := r.URL.Path
		if r.URL.RawQuery != "" {
			u += "?" + r.URL.RawQuery
		}
		requests = append(requests, r.Method+" "+u)
		bodies = append(bodies, strings.TrimSpace(string(body)))
	}

	var return405OnGetDB atomic.Bool

	mux := http.NewServeMux()
	handleDBList := func(w http.ResponseWriter, r *http.Request) {
		recordReq(r, nil)
		_ = json.NewEncoder(w).Encode(map[string]any{
			"tenant": "acme",
			"databases": []DatabaseInfo{
				{Tenant: "acme/analytics", Database: "analytics", NumShards: 2, RF: 2, DataType: "int8", Mode: "multi", DocCount: 10},
			},
		})
	}
	handleDBCreate := func(w http.ResponseWriter, r *http.Request) {
		b, _ := io.ReadAll(r.Body)
		recordReq(r, b)
		var cfg DatabaseConfig
		_ = json.Unmarshal(b, &cfg)
		_ = json.NewEncoder(w).Encode(map[string]any{
			"ok": true,
			"database": DatabaseInfo{
				Tenant:    "acme/" + cfg.Database,
				Database:  cfg.Database,
				NumShards: cfg.NumShards,
				RF:        cfg.RF,
				DataType:  cfg.DataType,
				Mode:      cfg.Mode,
			},
			"partition": cfg.Database,
		})
	}
	handleDBGet := func(w http.ResponseWriter, r *http.Request) {
		recordReq(r, nil)
		if return405OnGetDB.Load() {
			w.WriteHeader(http.StatusMethodNotAllowed)
			_, _ = w.Write([]byte("Method Not Allowed"))
			return
		}
		db := r.PathValue("database")
		_ = json.NewEncoder(w).Encode(DatabaseInfo{
			Tenant:    "acme/" + db,
			Database:  db,
			NumShards: 2,
			RF:        2,
			DataType:  "int8",
			DocCount:  10,
		})
	}
	handleDBDelete := func(w http.ResponseWriter, r *http.Request) {
		recordReq(r, nil)
		_ = json.NewEncoder(w).Encode(map[string]any{"deleted": true, "docs_deleted": 7})
	}

	mux.HandleFunc("GET /v1/tenants/{tenant}/databases", handleDBList)
	mux.HandleFunc("POST /v1/tenants/{tenant}/databases", handleDBCreate)
	mux.HandleFunc("GET /v1/tenants/{tenant}/databases/{database}", handleDBGet)
	mux.HandleFunc("DELETE /v1/tenants/{tenant}/databases/{database}", handleDBDelete)

	mux.HandleFunc("GET /v1/databases", handleDBList)
	mux.HandleFunc("POST /v1/databases", handleDBCreate)
	mux.HandleFunc("GET /v1/databases/{database}", handleDBGet)
	mux.HandleFunc("DELETE /v1/databases/{database}", handleDBDelete)

	handleIngest := func(w http.ResponseWriter, r *http.Request) {
		b, _ := io.ReadAll(r.Body)
		recordReq(r, b)
		_ = json.NewEncoder(w).Encode(IngestResponse{Ingested: 1, Database: "analytics"})
	}
	mux.HandleFunc("POST /v1/tenants/{tenant}/ingest", handleIngest)
	mux.HandleFunc("POST /v1/ingest", handleIngest)

	mux.HandleFunc("POST /v1/search", func(w http.ResponseWriter, r *http.Request) {
		b, _ := io.ReadAll(r.Body)
		recordReq(r, b)
		_ = json.NewEncoder(w).Encode(SearchResponse{Hits: []Hit{{ID: "d1", Score: 0.9}}})
	})
	mux.HandleFunc("POST /v1/search/batch", func(w http.ResponseWriter, r *http.Request) {
		b, _ := io.ReadAll(r.Body)
		recordReq(r, b)
		_ = json.NewEncoder(w).Encode(BatchSearchResponse{Results: []SearchResponse{{Hits: []Hit{{ID: "d1"}}}}})
	})

	handleDoc := func(w http.ResponseWriter, r *http.Request) {
		b, _ := io.ReadAll(r.Body)
		recordReq(r, b)
		_ = json.NewEncoder(w).Encode(DocResponse{ID: r.PathValue("id"), Database: r.URL.Query().Get("database")})
	}
	mux.HandleFunc("GET /v1/tenants/{tenant}/docs/{id...}", handleDoc)
	mux.HandleFunc("PATCH /v1/tenants/{tenant}/docs/{id...}", handleDoc)
	mux.HandleFunc("DELETE /v1/tenants/{tenant}/docs/{id...}", handleDoc)
	mux.HandleFunc("GET /v1/docs/{id...}", handleDoc)
	mux.HandleFunc("PATCH /v1/docs/{id...}", handleDoc)
	mux.HandleFunc("DELETE /v1/docs/{id...}", handleDoc)

	handleBatchGet := func(w http.ResponseWriter, r *http.Request) {
		b, _ := io.ReadAll(r.Body)
		recordReq(r, b)
		_ = json.NewEncoder(w).Encode(map[string]any{"docs": []DocResponse{{ID: "d1", Database: "analytics"}}})
	}
	mux.HandleFunc("POST /v1/tenants/{tenant}/docs/batch-get", handleBatchGet)
	mux.HandleFunc("POST /v1/docs/batch-get", handleBatchGet)

	handleImport := func(w http.ResponseWriter, r *http.Request) {
		b, _ := io.ReadAll(r.Body)
		recordReq(r, b)
		_ = json.NewEncoder(w).Encode(map[string]any{"imported": 1})
	}
	mux.HandleFunc("POST /v1/tenants/{tenant}/import", handleImport)
	mux.HandleFunc("POST /v1/import", handleImport)

	handleExport := func(w http.ResponseWriter, r *http.Request) {
		recordReq(r, nil)
		w.Header().Set("Content-Type", "application/x-ndjson")
		_, _ = w.Write([]byte("{\"id\":\"d1\",\"database\":\"analytics\",\"vector\":[1,0]}\n"))
	}
	mux.HandleFunc("GET /v1/tenants/{tenant}/export", handleExport)
	mux.HandleFunc("GET /v1/export", handleExport)

	ts := httptest.NewServer(mux)
	defer ts.Close()

	ctx := context.Background()
	cli := New(Options{BaseURL: ts.URL, APIKey: "mk_scoped"})

	// 1. Database CRUD (both explicit tenant and tenant == "")
	for _, tenant := range []string{"acme", ""} {
		created, err := cli.CreateDatabase(ctx, tenant, DatabaseConfig{
			Database:  "analytics",
			NumShards: 2,
			RF:        2,
			Mode:      "multi",
			DataType:  "int8",
		})
		if err != nil || created.Database != "analytics" || created.NumShards != 2 {
			t.Fatalf("CreateDatabase(%q): %+v err=%v", tenant, created, err)
		}

		dbs, err := cli.ListDatabases(ctx, tenant)
		if err != nil || len(dbs) != 1 || dbs[0].Database != "analytics" {
			t.Fatalf("ListDatabases(%q): %+v err=%v", tenant, dbs, err)
		}

		return405OnGetDB.Store(false)
		mu.Lock()
		beforeDirect := len(requests)
		mu.Unlock()
		gotDB, err := cli.GetDatabase(ctx, tenant, "analytics")
		mu.Lock()
		directCount := len(requests) - beforeDirect
		mu.Unlock()
		if err != nil || gotDB.Database != "analytics" || gotDB.DocCount != 10 || directCount != 1 {
			t.Fatalf("GetDatabase(%q) direct: %+v count=%d err=%v", tenant, gotDB, directCount, err)
		}

		return405OnGetDB.Store(true)
		mu.Lock()
		beforeFB := len(requests)
		mu.Unlock()
		gotFallback, err := cli.GetDatabase(ctx, tenant, "analytics")
		mu.Lock()
		fbCount := len(requests) - beforeFB
		mu.Unlock()
		if err != nil || gotFallback.Database != "analytics" || fbCount != 2 {
			t.Fatalf("GetDatabase(%q) 405 fallback: %+v count=%d err=%v", tenant, gotFallback, fbCount, err)
		}
		_, missErr := cli.GetDatabase(ctx, tenant, "nonexistent")
		var apiMiss *APIError
		if !errors.As(missErr, &apiMiss) || apiMiss.StatusCode != http.StatusNotFound {
			t.Fatalf("expected 404 APIError for missing database on 405 fallback, got: %v", missErr)
		}

		deletedCount, err := cli.DeleteDatabase(ctx, tenant, "analytics")
		if err != nil || deletedCount != 7 {
			t.Fatalf("DeleteDatabase(%q): %d err=%v", tenant, deletedCount, err)
		}
	}

	// 2. Data-plane database scoping with both explicit tenant and tenant == ""
	for _, tenant := range []string{"acme", ""} {
		if _, err := cli.IngestDatabase(ctx, tenant, "analytics", []Doc{{ID: "d1", Vector: []float32{1, 0}}}); err != nil {
			t.Fatalf("IngestDatabase(%q): %v", tenant, err)
		}
		if _, err := cli.Ingest(ctx, tenant, []Doc{{ID: "d1", Vector: []float32{1, 0}}}, "analytics"); err != nil {
			t.Fatalf("Ingest(%q, ..., database): %v", tenant, err)
		}
		if _, err := cli.Search(ctx, SearchRequest{Tenant: tenant, Database: "analytics", Vector: []float32{1, 0}, K: 5}); err != nil {
			t.Fatalf("Search(%q): %v", tenant, err)
		}
		if _, err := cli.BatchSearch(ctx, []SearchRequest{{Tenant: tenant, Vector: []float32{1, 0}, K: 5}}, "analytics"); err != nil {
			t.Fatalf("BatchSearch(%q): %v", tenant, err)
		}
		if _, err := cli.GetDoc(ctx, tenant, "d1", "analytics"); err != nil {
			t.Fatalf("GetDoc(%q): %v", tenant, err)
		}
		if _, err := cli.PatchDoc(ctx, tenant, "d1", PatchRequest{Database: "analytics", ReplaceMeta: true}); err != nil {
			t.Fatalf("PatchDoc(%q): %v", tenant, err)
		}
		if _, err := cli.BatchGetDocs(ctx, tenant, []string{"d1"}, "analytics"); err != nil {
			t.Fatalf("BatchGetDocs(%q): %v", tenant, err)
		}
		if err := cli.DeleteDoc(ctx, tenant, "d1", "analytics"); err != nil {
			t.Fatalf("DeleteDoc(%q): %v", tenant, err)
		}
		if n, err := cli.ImportTenant(ctx, tenant, []Doc{{ID: "d1", Vector: []float32{1, 0}}}, "analytics"); err != nil || n != 1 {
			t.Fatalf("ImportTenant(%q): n=%d err=%v", tenant, n, err)
		}
		if exported, err := cli.ExportTenant(ctx, tenant, "analytics"); err != nil || len(exported) != 1 || exported[0].Database != "analytics" {
			t.Fatalf("ExportTenant(%q): %+v err=%v", tenant, exported, err)
		}
	}

	// Ensure zero double-slash URLs were ever generated
	mu.Lock()
	defer mu.Unlock()
	for _, r := range requests {
		if strings.Contains(r, "//") {
			t.Fatalf("double-slash URL generated: %q", r)
		}
	}
	// Verify ?database=analytics was sent on ImportTenant & ExportTenant
	hasImportDB := false
	hasExportDB := false
	for _, r := range requests {
		if r == "POST /v1/import?database=analytics" {
			hasImportDB = true
		}
		if r == "GET /v1/export?database=analytics" {
			hasExportDB = true
		}
	}
	if !hasImportDB || !hasExportDB {
		t.Fatalf("expected ?database=analytics on /v1/import and /v1/export, got requests: %v", requests)
	}
	_ = bodies
}

func TestMinScoreNaNAndInfRejectedClientSide(t *testing.T) {
	var hitServer atomic.Bool
	var seenMinScore atomic.Value
	ts := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var body map[string]any
		_ = json.NewDecoder(r.Body).Decode(&body)
		if _, ok := body["min_score"]; ok {
			seenMinScore.Store(body["min_score"])
		}
		if r.URL.Path == "/v1/search/batch" {
			_ = json.NewEncoder(w).Encode(BatchSearchResponse{Results: []SearchResponse{{Hits: []Hit{}}}})
			return
		}
		_ = json.NewEncoder(w).Encode(SearchResponse{Hits: []Hit{}})
	}))
	defer ts.Close()

	// Wrap handler check before assigning final test handler
	ts.Close()
	ts = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		bodyBytes, _ := io.ReadAll(r.Body)
		var body map[string]any
		_ = json.Unmarshal(bodyBytes, &body)
		if _, ok := body["queries"]; ok {
			_ = json.NewEncoder(w).Encode(BatchSearchResponse{Results: []SearchResponse{{Hits: []Hit{}}}})
			return
		}
		hitServer.Store(true)
		seenMinScore.Store(body["min_score"])
		_ = json.NewEncoder(w).Encode(SearchResponse{Hits: []Hit{}})
	}))
	defer ts.Close()

	cli := New(Options{BaseURL: ts.URL, APIKey: "mk_test"})
	ctx := context.Background()

	// Valid finite MinScore (0 and negative) succeeds
	zero := float32(0)
	if _, err := cli.Search(ctx, SearchRequest{Tenant: "acme", Vector: []float32{1, 0}, K: 5, MinScore: &zero}); err != nil {
		t.Fatalf("finite MinScore=0 failed: %v", err)
	}
	neg := float32(-0.25)
	if _, err := cli.Search(ctx, SearchRequest{Tenant: "acme", Vector: []float32{1, 0}, K: 5, MinScore: &neg}); err != nil {
		t.Fatalf("finite MinScore=-0.25 failed: %v", err)
	}
	if _, err := cli.BatchSearch(ctx, []SearchRequest{{Tenant: "acme", Vector: []float32{1, 0}, K: 5, MinScore: &neg}}); err != nil {
		t.Fatalf("BatchSearch finite MinScore=-0.25 failed: %v", err)
	}

	hitServer.Store(false)
	for _, badVal := range []float32{float32(math.NaN()), float32(math.Inf(1)), float32(math.Inf(-1))} {
		ms := badVal
		_, err := cli.Search(ctx, SearchRequest{Tenant: "acme", Vector: []float32{1, 0}, K: 5, MinScore: &ms})
		if err == nil || !strings.Contains(err.Error(), "min_score") {
			t.Fatalf("expected min_score validation error for %v, got: %v", badVal, err)
		}
		_, bErr := cli.BatchSearch(ctx, []SearchRequest{{Tenant: "acme", Vector: []float32{1, 0}, K: 5, MinScore: &ms}})
		if bErr == nil || !strings.Contains(bErr.Error(), "min_score") {
			t.Fatalf("expected min_score validation error in BatchSearch for %v, got: %v", badVal, bErr)
		}
	}
	if hitServer.Load() {
		t.Fatal("server must not be contacted when MinScore is NaN/Inf")
	}
}

func TestAdminLifecycleAndCustomHTTPClient(t *testing.T) {
	mux := http.NewServeMux()
	mux.HandleFunc("GET /v1/tenants", func(w http.ResponseWriter, _ *http.Request) {
		_ = json.NewEncoder(w).Encode(map[string]any{
			"tenants": []TenantSummary{{Tenant: "acme", DocCount: 5, ByteCount: 2048}},
		})
	})
	mux.HandleFunc("DELETE /v1/tenants/{tenant}", func(w http.ResponseWriter, _ *http.Request) {
		_ = json.NewEncoder(w).Encode(map[string]any{"docs_deleted": 5})
	})
	mux.HandleFunc("GET /v1/tenants/{tenant}/quota", func(w http.ResponseWriter, _ *http.Request) {
		_ = json.NewEncoder(w).Encode(map[string]any{
			"quota": TenantQuota{Plan: "pro", MaxDocs: 500, MaxBytes: 4096, MaxQPS: 100},
		})
	})
	mux.HandleFunc("DELETE /v1/tenants/{tenant}/keys", func(w http.ResponseWriter, _ *http.Request) {
		_ = json.NewEncoder(w).Encode(map[string]any{"revoked": true})
	})
	mux.HandleFunc("POST /v1/flush", func(w http.ResponseWriter, _ *http.Request) {
		_ = json.NewEncoder(w).Encode(map[string]any{"flushed": true})
	})
	mux.HandleFunc("POST /v1/compact", func(w http.ResponseWriter, _ *http.Request) {
		_ = json.NewEncoder(w).Encode(map[string]any{"compacted": true})
	})

	ts := httptest.NewServer(mux)
	defer ts.Close()

	callerHC := &http.Client{Timeout: 5 * time.Second}
	cli, err := NewClient(Options{
		BaseURL:    ts.URL,
		APIKey:     "meadm_admin",
		HTTPClient: callerHC,
		Timeout:    15 * time.Second,
	})
	if err != nil {
		t.Fatalf("NewClient custom HTTPClient: %v", err)
	}
	if callerHC.Timeout != 5*time.Second || callerHC.CheckRedirect != nil {
		t.Fatal("NewClient mutated caller's HTTPClient")
	}

	var nilCli *Client
	if nilCli.String() != "<nil>" || nilCli.GoString() != "<nil>" {
		t.Fatalf("unexpected nil Client formatting: %q", nilCli.String())
	}
	if !strings.Contains(cli.GoString(), ts.URL) || strings.Contains(cli.GoString(), "meadm_admin") {
		t.Fatalf("unexpected Client GoString: %q", cli.GoString())
	}

	ctx := context.Background()
	tenants, err := cli.ListTenants(ctx)
	if err != nil || len(tenants) != 1 || tenants[0].Tenant != "acme" {
		t.Fatalf("ListTenants: %+v err=%v", tenants, err)
	}
	q, err := cli.GetTenantQuota(ctx, "acme")
	if err != nil || q.Plan != "pro" || q.MaxDocs != 500 {
		t.Fatalf("GetTenantQuota: %+v err=%v", q, err)
	}
	if err := cli.RevokeTenantKey(ctx, "acme", "mk_old"); err != nil {
		t.Fatalf("RevokeTenantKey: %v", err)
	}
	if err := cli.Flush(ctx); err != nil {
		t.Fatalf("Flush: %v", err)
	}
	if err := cli.Compact(ctx); err != nil {
		t.Fatalf("Compact: %v", err)
	}
	deleted, err := cli.DeleteTenant(ctx, "acme")
	if err != nil || deleted != 5 {
		t.Fatalf("DeleteTenant: %d err=%v", deleted, err)
	}
}

func TestAPIParityV121(t *testing.T) {
	defaultCli := New(Options{APIKey: "mk_test"})
	if !strings.Contains(defaultCli.String(), "http://localhost:8080") {
		t.Fatalf("expected default BaseURL http://localhost:8080, got %q", defaultCli.String())
	}

	var gotImportQuery string
	var gotImportDocs []Doc
	var gotDBConfig DatabaseConfig
	var gotSearchEffort int

	mux := http.NewServeMux()
	mux.HandleFunc("POST /v1/databases", func(w http.ResponseWriter, r *http.Request) {
		_ = json.NewDecoder(r.Body).Decode(&gotDBConfig)
		_ = json.NewEncoder(w).Encode(map[string]any{
			"database": DatabaseInfo{
				Tenant:         "default",
				Database:       gotDBConfig.Database,
				DataType:       gotDBConfig.DataType,
				TTLDays:        gotDBConfig.TTLDays,
				TimeBucketDays: gotDBConfig.TimeBucketDays,
				AppendOnly:     gotDBConfig.AppendOnly,
				IntIDs:         true,
			},
		})
	})
	mux.HandleFunc("POST /v1/import", func(w http.ResponseWriter, r *http.Request) {
		gotImportQuery = r.URL.RawQuery
		dec := json.NewDecoder(r.Body)
		for {
			var d Doc
			if err := dec.Decode(&d); err != nil {
				if errors.Is(err, io.EOF) {
					break
				}
				http.Error(w, err.Error(), http.StatusBadRequest)
				return
			}
			gotImportDocs = append(gotImportDocs, d)
		}
		_ = json.NewEncoder(w).Encode(map[string]int{"imported": len(gotImportDocs)})
	})
	mux.HandleFunc("POST /v1/search", func(w http.ResponseWriter, r *http.Request) {
		var sr SearchRequest
		_ = json.NewDecoder(r.Body).Decode(&sr)
		gotSearchEffort = sr.Effort
		_ = json.NewEncoder(w).Encode(SearchResponse{Hits: []Hit{{ID: "1", DocID: 42, Score: 0.99}}})
	})
	mux.HandleFunc("POST /v1/search/batch", func(w http.ResponseWriter, _ *http.Request) {
		_ = json.NewEncoder(w).Encode(BatchSearchResponse{Results: []SearchResponse{{Hits: []Hit{{ID: "1", DocID: 42, Score: 0.99}}}}})
	})

	ts := httptest.NewServer(mux)
	defer ts.Close()

	cli := New(Options{BaseURL: ts.URL, APIKey: "mk_test"})
	ctx := context.Background()

	dbInfo, err := cli.CreateDatabase(ctx, "", DatabaseConfig{
		Database:       "events",
		DataType:       "int8",
		TTLDays:        30,
		TimeBucketDays: 1,
		AppendOnly:     true,
	})
	if err != nil {
		t.Fatalf("CreateDatabase: %v", err)
	}
	if !dbInfo.IntIDs || dbInfo.TTLDays != 30 || dbInfo.TimeBucketDays != 1 || !dbInfo.AppendOnly {
		t.Fatalf("unexpected DatabaseInfo: %+v", dbInfo)
	}

	docID := uint64(42)
	imported, err := cli.ImportTenantWithOptions(ctx, "", []Doc{
		{DocID: &docID, Vector: []float32{1, 0}, NoTTL: true},
		{ID: "pinned-str", Vector: []float32{0, 1}, NoTTL: true},
	}, ImportOptions{Database: "events", BatchSize: 500})
	if err != nil || imported != 2 {
		t.Fatalf("ImportTenantWithOptions: imported=%d err=%v", imported, err)
	}
	if !strings.Contains(gotImportQuery, "database=events") || !strings.Contains(gotImportQuery, "batch_size=500") {
		t.Fatalf("unexpected import query: %q", gotImportQuery)
	}
	if len(gotImportDocs) != 2 || gotImportDocs[0].DocID == nil || *gotImportDocs[0].DocID != 42 || !gotImportDocs[0].NoTTL {
		t.Fatalf("unexpected imported docs: %+v", gotImportDocs)
	}

	if _, err := cli.ImportTenantWithOptions(ctx, "", []Doc{{ID: "x", Vector: []float32{1, 0}}}, ImportOptions{BatchSize: 5000}); err == nil {
		t.Fatal("expected error for invalid BatchSize=5000")
	}

	if _, err := cli.Search(ctx, SearchRequest{Vector: []float32{1, 0}, K: 5, Effort: 50}); err != nil {
		t.Fatalf("Search Effort=50 failed: %v", err)
	}
	if gotSearchEffort != 50 {
		t.Fatalf("expected effort=50, got %d", gotSearchEffort)
	}
	if _, err := cli.Search(ctx, SearchRequest{Vector: []float32{1, 0}, K: 5, Effort: 101}); err == nil {
		t.Fatal("expected validation error for Effort=101")
	}

	// Security & parity audit v1.2.2 checks
	for _, badBase := range []string{
		"http://localhost:8080?",
		"http://localhost:8080#",
		"http://localhost:8080\\foo",
		"http://:8080",
		"http://localhost:8080/v1/../admin",
	} {
		if _, err := NewClient(Options{BaseURL: badBase}); err == nil {
			t.Fatalf("expected validateBaseURL to reject %q", badBase)
		}
	}
	if _, err := cli.CreateDatabase(ctx, "acme", DatabaseConfig{Database: "d", TTLDays: 70000}); err == nil {
		t.Fatal("expected TTLDays > 65535 error")
	}
	if _, err := cli.CreateDatabase(ctx, "acme", DatabaseConfig{Database: "d", TimeBucketDays: 3651}); err == nil {
		t.Fatal("expected TimeBucketDays > 3650 error")
	}
	if _, err := cli.Ingest(ctx, "acme", []Doc{}); err == nil {
		t.Fatal("expected empty docs error")
	}
	if _, err := cli.Ingest(ctx, "acme", []Doc{{ID: "x"}}); err == nil {
		t.Fatal("expected empty vector error")
	}
	tooLargeID := uint64(1 << 44)
	if _, err := cli.Ingest(ctx, "acme", []Doc{{DocID: &tooLargeID, Vector: []float32{1, 0}}}); err == nil {
		t.Fatal("expected DocID > MaxDocID error")
	}
	if _, err := cli.Ingest(ctx, "acme", []Doc{{ID: "x", Vector: []float32{1e20, 0}}}); err == nil {
		t.Fatal("expected out-of-range coordinate error")
	}
	if _, err := cli.Search(ctx, SearchRequest{Vector: []float32{1, 0}, K: 0}); err == nil {
		t.Fatal("expected K=0 validation error")
	}
	if _, err := cli.Search(ctx, SearchRequest{Vector: []float32{1, 0}, K: 1001}); err == nil {
		t.Fatal("expected K=1001 validation error")
	}
	if _, err := cli.Search(ctx, SearchRequest{Vector: []float32{1, 0}, K: 5, Offset: 10001}); err == nil {
		t.Fatal("expected Offset=10001 validation error")
	}
	if _, err := cli.CreateTenantKey(ctx, "acme", " mk_bad"); err == nil {
		t.Fatal("expected leading-space custom key error")
	}
	if err := cli.RevokeTenantKey(ctx, "acme", ""); err == nil {
		t.Fatal("expected empty revoke key error")
	}
	if _, err := cli.BatchSearchTenant(ctx, "acme", "events", []SearchRequest{{Vector: []float32{1, 0}, K: 5}}); err != nil {
		t.Fatalf("BatchSearchTenant: %v", err)
	}
}

type failingReader struct{}

func (failingReader) Read([]byte) (int, error) {
	return 0, errors.New("unexpected read")
}

func TestDefaultTransportIdlePoolAndBoundedReadHint(t *testing.T) {
	cli := New(Options{})
	tr, ok := cli.hc.Transport.(*http.Transport)
	if !ok || tr == nil {
		t.Fatalf("expected cloned *http.Transport, got %T", cli.hc.Transport)
	}
	if tr.MaxIdleConns < 256 {
		t.Fatalf("expected MaxIdleConns >= 256, got %d", tr.MaxIdleConns)
	}
	if tr.MaxIdleConnsPerHost < 128 {
		t.Fatalf("expected MaxIdleConnsPerHost >= 128, got %d", tr.MaxIdleConnsPerHost)
	}

	// Known-length 512 KiB body
	payload := bytes.Repeat([]byte("a"), 512<<10)
	got, err := readBoundedHint(bytes.NewReader(payload), 1<<20, int64(len(payload)))
	if err != nil {
		t.Fatalf("known-length read failed: %v", err)
	}
	if !bytes.Equal(got, payload) {
		t.Fatalf("known-length payload mismatch: got %d bytes, want %d", len(got), len(payload))
	}

	// Unknown-length chunked body
	gotChunked, err := readBoundedHint(bytes.NewReader(payload[:4096]), 1<<20, -1)
	if err != nil {
		t.Fatalf("chunked read failed: %v", err)
	}
	if !bytes.Equal(gotChunked, payload[:4096]) {
		t.Fatalf("chunked payload mismatch")
	}

	// Upfront rejection when contentLen > maxBytes without touching reader
	if _, err := readBoundedHint(failingReader{}, 1024, 2048); err == nil || !strings.Contains(err.Error(), "exceeds maximum size") {
		t.Fatalf("expected upfront size limit error, got %v", err)
	}

	// Understated Content-Length still enforces maxBytes
	if _, err := readBoundedHint(bytes.NewReader(bytes.Repeat([]byte("x"), 2048)), 1024, 512); err == nil || !strings.Contains(err.Error(), "exceeds maximum size") {
		t.Fatalf("expected limit error on understated Content-Length, got %v", err)
	}
}

func TestPerRecordTTLAndHotDaysValidationV130(t *testing.T) {
	var gotDBBody, gotIngestBody, gotPatchBody map[string]any
	ts := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch {
		case r.Method == http.MethodPost && strings.HasSuffix(r.URL.Path, "/databases"):
			_ = json.NewDecoder(r.Body).Decode(&gotDBBody)
			_ = json.NewEncoder(w).Encode(map[string]any{
				"database": map[string]any{
					"tenant":   "acme/events",
					"database": "events",
					"ttl_days": 30,
					"hot_days": 2,
				},
			})
		case r.Method == http.MethodPost && strings.HasSuffix(r.URL.Path, "/ingest"):
			_ = json.NewDecoder(r.Body).Decode(&gotIngestBody)
			_ = json.NewEncoder(w).Encode(map[string]any{"ingested": 1})
		case r.Method == http.MethodPatch:
			_ = json.NewDecoder(r.Body).Decode(&gotPatchBody)
			_ = json.NewEncoder(w).Encode(map[string]any{"id": "d1", "ttl_days": 90})
		default:
			w.WriteHeader(http.StatusNotFound)
		}
	}))
	defer ts.Close()

	cli := New(Options{BaseURL: ts.URL, APIKey: "mk_test"})
	ctx := context.Background()

	db, err := cli.CreateDatabase(ctx, "acme", DatabaseConfig{
		Database:       "events",
		TTLDays:        30,
		TimeBucketDays: 1,
		HotDays:        2,
		AppendOnly:     true,
	})
	if err != nil || db.HotDays != 2 || gotDBBody["hot_days"] != float64(2) {
		t.Fatalf("CreateDatabase hot_days: db=%+v body=%+v err=%v", db, gotDBBody, err)
	}
	if _, err := cli.CreateDatabase(ctx, "acme", DatabaseConfig{Database: "events", HotDays: 70000}); err == nil {
		t.Fatal("expected error for hot_days > 65535")
	}

	if _, err := cli.Ingest(ctx, "acme", []Doc{{ID: "d1", Vector: []float32{1, 0}, TTLDays: 365}}, "events"); err != nil {
		t.Fatalf("Ingest with TTLDays=365: %v", err)
	}
	docsArr, _ := gotIngestBody["docs"].([]any)
	if len(docsArr) != 1 || docsArr[0].(map[string]any)["ttl_days"] != float64(365) {
		t.Fatalf("expected ttl_days=365 in ingest payload, got %+v", gotIngestBody)
	}
	if _, err := cli.Ingest(ctx, "acme", []Doc{{ID: "bad", Vector: []float32{1, 0}, NoTTL: true, TTLDays: 30}}, "events"); err == nil {
		t.Fatal("expected error for conflicting NoTTL + TTLDays > 0")
	}

	ttl90 := uint16(90)
	patched, err := cli.PatchDoc(ctx, "acme", "d1", PatchRequest{TTLDays: &ttl90}, "events")
	if err != nil || patched.TTLDays != 90 || gotPatchBody["ttl_days"] != float64(90) {
		t.Fatalf("PatchDoc TTLDays=90: resp=%+v body=%+v err=%v", patched, gotPatchBody, err)
	}
	noTTLTrue := true
	if _, err := cli.PatchDoc(ctx, "acme", "d1", PatchRequest{NoTTL: &noTTLTrue, TTLDays: &ttl90}, "events"); err == nil {
		t.Fatal("expected error for conflicting PatchDoc NoTTL + TTLDays > 0")
	}
}

func TestV140PerDatabaseDimNoTTLPrecisionTextAndStreamExport(t *testing.T) {
	var (
		gotDBBody     map[string]any
		gotIngestBody map[string]any
		gotSearchBody map[string]any
		gotPatchBody  map[string]any
	)

	ts := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch {
		case r.Method == http.MethodPost && strings.HasSuffix(r.URL.Path, "/databases"):
			_ = json.NewDecoder(r.Body).Decode(&gotDBBody)
			_ = json.NewEncoder(w).Encode(map[string]any{
				"database": map[string]any{
					"tenant":   "acme",
					"database": "archive",
					"dim":      1024,
					"metric":   "cosine",
					"no_ttl":   true,
					"ttl_days": 0,
				},
			})
		case r.Method == http.MethodPost && strings.HasSuffix(r.URL.Path, "/ingest"):
			_ = json.NewDecoder(r.Body).Decode(&gotIngestBody)
			_ = json.NewEncoder(w).Encode(map[string]any{"ingested": 1})
		case r.Method == http.MethodPost && r.URL.Path == "/v1/search":
			_ = json.NewDecoder(r.Body).Decode(&gotSearchBody)
			_ = json.NewEncoder(w).Encode(SearchResponse{Hits: []Hit{{ID: "p1", Score: 0.9}}})
		case r.Method == http.MethodPatch:
			_ = json.NewDecoder(r.Body).Decode(&gotPatchBody)
			_ = json.NewEncoder(w).Encode(DocResponse{ID: "p1", Found: true})
		case r.Method == http.MethodGet && strings.HasSuffix(r.URL.Path, "/export"):
			w.Header().Set("Content-Type", "application/x-ndjson")
			_, _ = io.WriteString(w, "{\"id\":\"s1\",\"vector\":[1,0],\"text\":\"alpha\"}\n{\"id\":\"s2\",\"vector\":[0,1],\"no_ttl\":true}\n")
		default:
			w.WriteHeader(http.StatusNotFound)
		}
	}))
	defer ts.Close()

	// Use tiny MaxResponseBytes (48 bytes) for ExportTenantStream check to prove streaming is not capped by MaxResponseBytes
	cli := New(Options{BaseURL: ts.URL, APIKey: "mk_test", MaxResponseBytes: 4096})
	ctx := context.Background()

	db, err := cli.CreateDatabase(ctx, "acme", DatabaseConfig{
		Database: "archive",
		Dim:      1024,
		Metric:   "cosine",
		NoTTL:    true,
	})
	if err != nil || db.Dim != 1024 || db.Metric != "cosine" || !db.NoTTL || gotDBBody["no_ttl"] != true {
		t.Fatalf("CreateDatabase v1.4.0 fields: db=%+v body=%+v err=%v", db, gotDBBody, err)
	}
	if _, err := cli.CreateDatabase(ctx, "acme", DatabaseConfig{Database: "bad", NoTTL: true, TTLDays: 30}); err == nil {
		t.Fatal("expected error for conflicting DatabaseConfig NoTTL + TTLDays > 0")
	}
	if _, err := cli.CreateDatabase(ctx, "acme", DatabaseConfig{Database: "bad", Dim: 99999}); err == nil {
		t.Fatal("expected error for Dim > 65536")
	}
	if _, err := cli.CreateDatabase(ctx, "acme", DatabaseConfig{Database: "bad", Metric: "manhattan"}); err == nil {
		t.Fatal("expected error for unsupported Metric")
	}

	if _, err := cli.Ingest(ctx, "acme", []Doc{{ID: "p1", Vector: []float32{1, 0}, Text: "searchable body"}}, "archive"); err != nil {
		t.Fatalf("Ingest Text: %v", err)
	}
	docsArr, _ := gotIngestBody["docs"].([]any)
	if len(docsArr) != 1 || docsArr[0].(map[string]any)["text"] != "searchable body" {
		t.Fatalf("expected text in ingest payload, got %+v", gotIngestBody)
	}

	if _, err := cli.Search(ctx, SearchRequest{Database: "archive", Vector: []float32{1, 0}, K: 5, Precision: "exact"}); err != nil {
		t.Fatalf("Search Precision=exact: %v", err)
	}
	if gotSearchBody["precision"] != "exact" {
		t.Fatalf("expected precision=exact, got %+v", gotSearchBody)
	}
	if _, err := cli.Search(ctx, SearchRequest{Vector: []float32{1, 0}, K: 5, Precision: "invalid"}); err == nil {
		t.Fatal("expected error for invalid precision")
	}

	txt := "updated text"
	if _, err := cli.PatchDoc(ctx, "acme", "p1", PatchRequest{Text: &txt, ClearText: true}, "archive"); err == nil {
		t.Fatal("expected error for conflicting PatchDoc Text + ClearText")
	}
	if _, err := cli.PatchDoc(ctx, "acme", "p1", PatchRequest{
		ClearText:     true,
		SparseIndices: []uint32{7},
		SparseValues:  []float32{1.25},
	}, "archive"); err != nil {
		t.Fatalf("PatchDoc ClearText + Sparse: %v", err)
	}
	if val, exists := gotPatchBody["text"]; !exists || val != nil {
		t.Fatalf("expected explicit text:null in PatchDoc payload, got %+v", gotPatchBody)
	}

	streamCli := New(Options{BaseURL: ts.URL, APIKey: "mk_test", MaxResponseBytes: 48})
	var streamed []Doc
	if err := streamCli.ExportTenantStream(ctx, "acme", func(d Doc) error {
		streamed = append(streamed, d)
		return nil
	}, "archive"); err != nil {
		t.Fatalf("ExportTenantStream: %v", err)
	}
	if len(streamed) != 2 || streamed[0].Text != "alpha" || !streamed[1].NoTTL {
		t.Fatalf("unexpected streamed docs: %+v", streamed)
	}
}
