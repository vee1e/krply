package storage

import (
	"context"
	"encoding/json"
	"path/filepath"
	"testing"
	"time"

	"github.com/krply/krply/internal/event"
)

func TestSQLiteStore(t *testing.T) {
	store, err := NewSQLiteStore(filepath.Join(t.TempDir(), "test.db"))
	if err != nil {
		t.Fatalf("NewSQLiteStore: %v", err)
	}
	defer store.Close()

	ctx := context.Background()
	cluster := "cluster-a"
	streamID := event.Stream{ClusterID: cluster, Group: "apps", Version: "v1", Resource: "deployments", Namespace: "default"}.ID()
	t0 := time.Date(2026, 8, 1, 0, 0, 0, 0, time.UTC)

	mk := func(id, name, rv string, wt event.WatchType, at time.Time) *event.Record {
		obj := json.RawMessage(`{"apiVersion":"apps/v1","kind":"Deployment","metadata":{"name":"` + name + `","namespace":"default","resourceVersion":"` + rv + `"}}`)
		return &event.Record{
			ClusterID: cluster, StreamID: streamID, Type: event.TypeEvent, EventID: id,
			ObservedAt: at, WatchType: wt, ObjectHash: event.ObjectHash(obj), Object: obj,
			Resource: event.ResourceRef{Group: "apps", Version: "v1", Kind: "Deployment", Namespace: "default", Name: name, ResourceVersion: rv},
		}
	}

	seqs, err := store.Appends(ctx, []*event.Record{
		mk("e1", "web-0", "1", event.WatchAdded, t0),
		mk("e2", "web-0", "2", event.WatchModified, t0.Add(time.Minute)),
		mk("e3", "web-0", "3", event.WatchDeleted, t0.Add(2*time.Minute)),
		mk("e4", "db-0", "1", event.WatchAdded, t0.Add(3*time.Minute)),
	})
	if err != nil || len(seqs) != 4 || !(seqs[0] < seqs[1] && seqs[1] < seqs[2] && seqs[2] < seqs[3]) {
		t.Fatalf("Appends: seqs=%v err=%v", seqs, err)
	}

	// Dedup on event_id returns original ingest_seq.
	if dupSeq, err := store.Append(ctx, mk("e2", "web-0", "2", event.WatchModified, t0.Add(time.Minute))); err != nil || dupSeq != seqs[1] {
		t.Fatalf("dedup seq=%d err=%v, want %d", dupSeq, err, seqs[1])
	}

	// Gap + healing baseline update stream metadata.
	if _, err := store.Append(ctx, &event.Record{
		ClusterID: cluster, StreamID: streamID, Type: event.TypeGap, EventID: "gap-1", ObservedAt: t0.Add(4 * time.Minute),
		Gap: &event.GapInfo{FromResourceVersion: "3", ToResourceVersion: "9", Reason: "410 Gone", DetectedAt: t0.Add(4 * time.Minute)},
	}); err != nil {
		t.Fatalf("Append gap: %v", err)
	}
	if _, err := store.Append(ctx, &event.Record{
		ClusterID: cluster, StreamID: streamID, Type: event.TypeBaseline, EventID: "base-1", ObservedAt: t0.Add(5 * time.Minute), Synthetic: true,
		Resource: event.ResourceRef{Group: "apps", Version: "v1", Kind: "Deployment", ResourceVersion: "9"},
	}); err != nil {
		t.Fatalf("Append baseline: %v", err)
	}

	// Events filter & time window.
	win, err := store.Events(ctx, EventFilter{ClusterID: cluster, StreamID: streamID, Namespace: "default", Name: "web-0", Since: t0, Until: t0.Add(time.Minute)})
	if err != nil || len(win) != 2 || win[0].EventID != "e1" || win[1].EventID != "e2" {
		t.Fatalf("Events window: got %d err=%v", len(win), err)
	}

	// ObjectAt tracks revisions and deletion.
	ref := ObjectRef{ClusterID: cluster, StreamID: streamID, Namespace: "default", Name: "web-0"}
	if got, err := store.ObjectAt(ctx, ref, t0.Add(time.Minute)); err != nil || got.EventID != "e2" {
		t.Fatalf("ObjectAt t1: got %v err=%v", got, err)
	}
	if _, err := store.ObjectAt(ctx, ref, t0.Add(2*time.Minute)); err != ErrNotFound {
		t.Fatalf("ObjectAt deleted: err=%v, want ErrNotFound", err)
	}

	// StreamMeta, Streams, and Snapshots.
	meta, err := store.StreamMeta(ctx, streamID)
	if err != nil || meta.GapCount != 1 || !meta.HasGaps || meta.Degraded || !meta.Available || meta.LastResourceVersion != "9" {
		t.Fatalf("StreamMeta: %+v err=%v", meta, err)
	}
	if _, err := store.StreamMeta(ctx, "missing"); err != ErrStreamNotFound {
		t.Fatalf("StreamMeta missing: err=%v", err)
	}
	if err := store.SaveSnapshot(ctx, &SnapshotRef{ID: "snap-1", ClusterID: cluster, Name: "init", At: t0}); err != nil {
		t.Fatalf("SaveSnapshot: %v", err)
	}
	if snaps, err := store.Snapshots(ctx); err != nil || len(snaps) != 1 || snaps[0].ID != "snap-1" {
		t.Fatalf("Snapshots: %+v err=%v", snaps, err)
	}
}

func TestSpecialRecordsNotDeduplicated(t *testing.T) {
	store, err := NewSQLiteStore(":memory:")
	if err != nil {
		t.Fatalf("NewSQLiteStore(:memory:): %v", err)
	}
	defer store.Close()

	ctx := context.Background()
	for _, typ := range []event.RecordType{event.TypeBaseline, event.TypeGap, event.TypeBaseline, event.TypeCheckpoint} {
		if _, err := store.Append(ctx, &event.Record{
			ClusterID: "c1", StreamID: "c1/apps/v1/deployments/default/", Type: typ, ObservedAt: time.Now().UTC(),
		}); err != nil {
			t.Fatalf("Append(%s): %v", typ, err)
		}
	}
	if recs, err := store.Events(ctx, EventFilter{ClusterID: "c1", RecordType: event.TypeBaseline}); err != nil || len(recs) != 2 {
		t.Fatalf("baselines=%d err=%v, want 2", len(recs), err)
	}
}
