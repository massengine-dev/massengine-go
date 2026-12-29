# MassEngine Go SDK (`massengine-go`)

Official zero-dependency Go client for [MassEngine](https://massengine.com) — the sub-5ms filtered vector and hybrid search database.

## Installation

```bash
go get github.com/massengine-dev/massengine-go/v2@latest
```

## Quickstart

```go
package main

import (
	"context"
	"encoding/json"
	"fmt"

	massengine "github.com/massengine-dev/massengine-go/v2"
)

func main() {
	ctx := context.Background()
	cli := massengine.New(massengine.Options{
		BaseURL: "http://localhost:8080",
		APIKey:  "mk_your_tenant_or_meadm_admin_key",
	})

	// 1. Ingest dense vectors + structured metadata
	_, _ = cli.Ingest(ctx, "acme-prod", []massengine.Doc{
		{
			ID:       "docs/2026/policy-1",
			Vector:   []float32{0.12, -0.44, 0.88, 0.05},
			Category: 1,
			Metadata: json.RawMessage(`{"department":"security","clearance":3,"tags":["soc2","policy"]}`),
		},
	})

	// 2. Dense vector search with rich metadata pre-filters ($eq/$ne/$in/$nin/$gt/$gte/$lt/$lte/$contains + $and/$or/$nor)
	res, _ := cli.Search(ctx, massengine.SearchRequest{
		Tenant: "acme-prod",
		Vector: []float32{0.12, -0.44, 0.88, 0.05},
		K:      10,
		MetadataFilter: map[string]any{
			"department": map[string]any{"$in": []string{"security", "legal"}},
			"clearance":  map[string]any{"$gte": 2},
			"tags":       map[string]any{"$contains": "soc2"},
			"$nor": []map[string]any{
				{"status": "archived"},
			},
		},
	})
	fmt.Printf("Hits: %+v\n", res.Hits)

	// 3. Hybrid search (dense + BM25 lexical + sparse vectors with weighted RRF)
	alpha := float32(0.6)
	hybridRes, _ := cli.Search(ctx, massengine.SearchRequest{
		Tenant:      "acme-prod",
		Vector:      []float32{0.12, -0.44, 0.88, 0.05},
		QueryText:   "soc2 security policy",
		HybridAlpha: &alpha,
		K:           10,
	})
	fmt.Printf("Hybrid hits: %+v\n", hybridRes.Hits)
}
```

## Multi-Database Scoping

Create isolated databases within a tenant and scope reads/writes to a specific database (pass `tenant = ""` when authenticating with a tenant-scoped `mk_...` key):

```go
_, _ = cli.CreateDatabase(ctx, "", massengine.DatabaseConfig{
	Database:  "analytics",
	Dim:       1024,
	Metric:    "cosine",
	NumShards: 4,
	RF:        2,
	TTLDays:   30,
	HotDays:   7,
})

// Permanent archival database (never expires regardless of cluster default TTL):
_, _ = cli.CreateDatabase(ctx, "", massengine.DatabaseConfig{
	Database: "archive",
	Dim:      1024,
	NoTTL:    true,
})

_, _ = cli.IngestDatabase(ctx, "", "analytics", []massengine.Doc{
	{ID: "event-1", Vector: []float32{0.1, 0.2, 0.3, 0.4}},
})

res, _ := cli.Search(ctx, massengine.SearchRequest{
	Database: "analytics",
	Vector:   []float32{0.1, 0.2, 0.3, 0.4},
	K:        5,
})
```

## License

Apache License 2.0
