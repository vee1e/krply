package replay

import (
	"context"
	"encoding/json"
	"strings"
	"testing"
	"time"

	"github.com/krply/krply/internal/event"
	"github.com/krply/krply/internal/materialize"
	"github.com/krply/krply/internal/storage"
)

func rawObj(m map[string]any) json.RawMessage {
	b, _ := json.Marshal(m)
	return b
}

func TestPlanSanitizeExcludeAndMap(t *testing.T) {
	store := storage.NewInMemory()
	mat := materialize.NewMaterializer(store)
	ctx := context.Background()
	base := time.Date(2026, 8, 1, 0, 0, 0, 0, time.UTC)

	sDep := event.Stream{ClusterID: "c1", Group: "apps", Version: "v1", Resource: "deployments"}.ID()
	sSec := event.Stream{ClusterID: "c1", Version: "v1", Resource: "secrets"}.ID()
	sSvc := event.Stream{ClusterID: "c1", Version: "v1", Resource: "services"}.ID()

	dep := map[string]any{
		"apiVersion": "apps/v1", "kind": "Deployment",
		"metadata": map[string]any{
			"name": "web", "namespace": "default", "uid": "u1", "resourceVersion": "42",
			"annotations": map[string]any{"owner": "team", "kubectl.kubernetes.io/last-applied-configuration": "{}"},
		},
		"spec":   map[string]any{"replicas": 3},
		"status": map[string]any{"readyReplicas": 1},
	}
	sec := map[string]any{"apiVersion": "v1", "kind": "Secret", "metadata": map[string]any{"name": "s", "namespace": "default"}}
	lb := map[string]any{"apiVersion": "v1", "kind": "Service", "metadata": map[string]any{"name": "lb", "namespace": "default"}, "spec": map[string]any{"type": "LoadBalancer"}}

	recs := []*event.Record{
		{ClusterID: "c1", StreamID: sDep, Type: event.TypeBaseline, ObservedAt: base},
		{ClusterID: "c1", StreamID: sDep, Type: event.TypeEvent, WatchType: event.WatchAdded, Resource: event.ResourceRef{Namespace: "default", Name: "web", Kind: "Deployment"}, Object: rawObj(dep), ObservedAt: base.Add(time.Minute)},
		{ClusterID: "c1", StreamID: sSec, Type: event.TypeBaseline, ObservedAt: base},
		{ClusterID: "c1", StreamID: sSec, Type: event.TypeEvent, WatchType: event.WatchAdded, Resource: event.ResourceRef{Namespace: "default", Name: "s", Kind: "Secret"}, Object: rawObj(sec), ObservedAt: base.Add(time.Minute)},
		{ClusterID: "c1", StreamID: sSvc, Type: event.TypeBaseline, ObservedAt: base},
		{ClusterID: "c1", StreamID: sSvc, Type: event.TypeEvent, WatchType: event.WatchAdded, Resource: event.ResourceRef{Namespace: "default", Name: "lb", Kind: "Service"}, Object: rawObj(lb), ObservedAt: base.Add(time.Minute)},
	}
	if _, err := store.Appends(ctx, recs); err != nil {
		t.Fatalf("Appends: %v", err)
	}
	if err := store.SaveSnapshot(ctx, &storage.SnapshotRef{ID: "snap-1", ClusterID: "c1", Name: "s", At: base.Add(10 * time.Minute)}); err != nil {
		t.Fatalf("SaveSnapshot: %v", err)
	}

	plan, err := NewPlanner(store, mat, DefaultPolicy()).Plan(ctx, "c1", "snap-1", "default", "sandbox")
	if err != nil {
		t.Fatalf("Plan: %v", err)
	}
	if !plan.CoverageComplete || len(plan.Objects) != 1 || len(plan.Excluded) != 2 {
		t.Fatalf("plan objects=%d excluded=%d complete=%v", len(plan.Objects), len(plan.Excluded), plan.CoverageComplete)
	}
	po := plan.Objects[0]
	meta := po.Object["metadata"].(map[string]any)
	if po.Namespace != "sandbox" || meta["namespace"] != "sandbox" || meta["uid"] != nil || po.Object["status"] != nil {
		t.Fatalf("sanitization/mapping failed: %+v", po)
	}
	if anns := meta["annotations"].(map[string]any); anns["owner"] != "team" || anns["kubectl.kubernetes.io/last-applied-configuration"] != nil {
		t.Fatalf("annotations not sanitized: %+v", anns)
	}

	// Apply refuses without dry run.
	if _, err := plan.Apply(ctx, "", "", true); err == nil {
		t.Fatal("Apply without dry run should fail")
	}

	// Gaps block planning unless AllowGaps is true.
	if _, err := store.Append(ctx, &event.Record{ClusterID: "c1", StreamID: sDep, Type: event.TypeGap, ObservedAt: base.Add(2 * time.Minute), Gap: &event.GapInfo{Reason: "gap"}}); err != nil {
		t.Fatalf("Append gap: %v", err)
	}
	if _, err := NewPlanner(store, mat, DefaultPolicy()).Plan(ctx, "c1", "snap-1", "", ""); err == nil || !strings.Contains(err.Error(), "incomplete coverage") {
		t.Fatalf("expected incomplete coverage error, got %v", err)
	}
	allow := DefaultPolicy()
	allow.AllowGaps = true
	if p2, err := NewPlanner(store, mat, allow).Plan(ctx, "c1", "snap-1", "", ""); err != nil || p2.CoverageComplete {
		t.Fatalf("Plan(AllowGaps): err=%v complete=%v", err, p2.CoverageComplete)
	}
}
