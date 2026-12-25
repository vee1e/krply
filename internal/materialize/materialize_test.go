package materialize

import (
	"context"
	"encoding/json"
	"errors"
	"testing"
	"time"

	"github.com/krply/krply/internal/event"
	"github.com/krply/krply/internal/storage"
)

func mustJSON(v any) json.RawMessage {
	b, _ := json.Marshal(v)
	return b
}

func deployObj(name, image, rv string) json.RawMessage {
	return mustJSON(map[string]any{
		"apiVersion": "apps/v1", "kind": "Deployment",
		"metadata": map[string]any{"name": name, "namespace": "default", "uid": "uid-" + name, "resourceVersion": rv, "generation": len(rv)},
		"spec":     map[string]any{"template": map[string]any{"spec": map[string]any{"containers": []any{map[string]any{"name": "app", "image": image}}}}},
		"status":   map[string]any{"readyReplicas": 1},
	})
}

func TestSnapshotDiffAndObjectAt(t *testing.T) {
	store := storage.NewInMemory()
	mat := NewMaterializer(store)
	ctx := context.Background()
	cluster := "c1"
	sid := event.Stream{ClusterID: cluster, Group: "apps", Version: "v1", Resource: "deployments", Namespace: "default"}.ID()
	gapSID := event.Stream{ClusterID: cluster, Group: "", Version: "v1", Resource: "secrets"}.ID()
	base := time.Date(2026, 8, 1, 0, 0, 0, 0, time.UTC)

	ref := func(name string) event.ResourceRef {
		return event.ResourceRef{Namespace: "default", Name: name, Kind: "Deployment"}
	}
	recs := []*event.Record{
		{ClusterID: cluster, StreamID: sid, Type: event.TypeBaseline, ObservedAt: base},
		{ClusterID: cluster, StreamID: sid, Type: event.TypeEvent, WatchType: event.WatchAdded, Resource: ref("A"), Object: deployObj("A", "nginx:1.20", "1"), ObservedAt: base.Add(time.Minute)},
		{ClusterID: cluster, StreamID: sid, Type: event.TypeEvent, WatchType: event.WatchModified, Resource: ref("A"), Object: deployObj("A", "nginx:1.21", "2"), ObservedAt: base.Add(2 * time.Minute)},
		{ClusterID: cluster, StreamID: sid, Type: event.TypeEvent, WatchType: event.WatchAdded, Resource: ref("B"), Object: deployObj("B", "nginx:1.30", "1"), ObservedAt: base.Add(3 * time.Minute)},
		{ClusterID: cluster, StreamID: sid, Type: event.TypeEvent, WatchType: event.WatchDeleted, Resource: ref("B"), Object: deployObj("B", "nginx:1.30", "1"), ObservedAt: base.Add(4 * time.Minute)},
		{ClusterID: cluster, StreamID: gapSID, Type: event.TypeGap, ObservedAt: base.Add(5 * time.Minute), Gap: &event.GapInfo{Reason: "test gap"}},
	}
	if _, err := store.Appends(ctx, recs); err != nil {
		t.Fatalf("Appends: %v", err)
	}

	// Snapshot includes A, excludes deleted B, and flags incomplete due to gapSID.
	snap, err := mat.Snapshot(ctx, cluster, base.Add(6*time.Minute), "daily")
	if err != nil || len(snap.Objects) != 1 || snap.Objects[0].Name != "A" || snap.Complete || len(snap.Missing) != 1 {
		t.Fatalf("Snapshot: %+v err=%v", snap, err)
	}

	// ObjectAt returns ErrNoObjectAtTime for deleted B.
	if _, err := mat.ObjectAt(ctx, cluster, sid, "default", "B", base.Add(5*time.Minute)); !errors.Is(err, ErrNoObjectAtTime) {
		t.Fatalf("ObjectAt deleted: err=%v, want ErrNoObjectAtTime", err)
	}

	// Diff reports image change and ignores server metadata (resourceVersion/generation/status).
	diff, err := mat.Diff(ctx, cluster, "default", base.Add(90*time.Second), base.Add(6*time.Minute))
	if err != nil || !diff.HasGaps || len(diff.Changes) != 1 || len(diff.Changes[0].Changes) != 1 {
		t.Fatalf("Diff: %+v err=%v", diff, err)
	}
	ch := diff.Changes[0].Changes[0]
	if ch.Path != "spec.template.spec.containers[0].image" || ch.Before != "nginx:1.20" || ch.After != "nginx:1.21" {
		t.Fatalf("Diff change = %+v", ch)
	}
}

func TestGapHealingResetsState(t *testing.T) {
	store := storage.NewInMemory()
	mat := NewMaterializer(store)
	ctx := context.Background()
	sid := event.Stream{ClusterID: "c1", Group: "apps", Version: "v1", Resource: "deployments", Namespace: "default"}.ID()
	base := time.Date(2026, 8, 1, 0, 0, 0, 0, time.UTC)

	recs := []*event.Record{
		{ClusterID: "c1", StreamID: sid, Type: event.TypeBaseline, ObservedAt: base},
		{ClusterID: "c1", StreamID: sid, Type: event.TypeEvent, WatchType: event.WatchAdded, Resource: event.ResourceRef{Namespace: "default", Name: "A", Kind: "Deployment"}, Object: deployObj("A", "nginx:1", "1"), ObservedAt: base.Add(time.Minute)},
		{ClusterID: "c1", StreamID: sid, Type: event.TypeGap, ObservedAt: base.Add(2 * time.Minute), Gap: &event.GapInfo{Reason: "410"}},
		{ClusterID: "c1", StreamID: sid, Type: event.TypeBaseline, ObservedAt: base.Add(3 * time.Minute)},
		{ClusterID: "c1", StreamID: sid, Type: event.TypeEvent, WatchType: event.WatchAdded, Resource: event.ResourceRef{Namespace: "default", Name: "B", Kind: "Deployment"}, Object: deployObj("B", "nginx:2", "2"), ObservedAt: base.Add(4 * time.Minute)},
	}
	if _, err := store.Appends(ctx, recs); err != nil {
		t.Fatalf("Appends: %v", err)
	}
	res, err := mat.StreamState(ctx, sid, base.Add(5*time.Minute))
	if err != nil || res.HasGaps || len(res.Objects) != 1 || res.Objects[0].Name != "B" {
		t.Fatalf("StreamState after heal: %+v err=%v", res, err)
	}
}
