package api

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"net/url"
	"testing"
	"time"

	queryv1 "github.com/krply/krply/api/query/v1"
	"github.com/krply/krply/internal/event"
	"github.com/krply/krply/internal/materialize"
	"github.com/krply/krply/internal/metrics"
	"github.com/krply/krply/internal/replay"
	"github.com/krply/krply/internal/storage"
)

const (
	testCluster  = "c1"
	testCMStream = "c1//v1/configmaps//"
)

func seedTestServer(t *testing.T) (*httptest.Server, storage.Store, time.Time) {
	t.Helper()
	store := storage.NewInMemory()
	t0 := time.Date(2026, 1, 1, 10, 0, 0, 0, time.UTC)
	mk := func(wt event.WatchType, rv, val string, at time.Time) *event.Record {
		b, _ := json.Marshal(map[string]any{
			"apiVersion": "v1", "kind": "ConfigMap",
			"metadata": map[string]any{"name": "cm-1", "namespace": "default"},
			"data":     map[string]any{"v1": val},
		})
		return &event.Record{
			ClusterID: testCluster, StreamID: testCMStream, Type: event.TypeEvent, WatchType: wt, ObservedAt: at,
			Resource:   event.ResourceRef{Version: "v1", Kind: "ConfigMap", Namespace: "default", Name: "cm-1", ResourceVersion: rv},
			ObjectHash: event.ObjectHash(b), Object: b,
		}
	}
	recs := []*event.Record{
		{ClusterID: testCluster, StreamID: testCMStream, Type: event.TypeBaseline, ObservedAt: t0, Resource: event.ResourceRef{Kind: "ConfigMap", ResourceVersion: "rv1"}},
		mk(event.WatchAdded, "rv1", "a", t0),
		mk(event.WatchModified, "rv2", "b", t0.Add(5*time.Minute)),
		{ClusterID: testCluster, StreamID: testCMStream, Type: event.TypeGap, ObservedAt: t0.Add(15 * time.Minute),
			Resource: event.ResourceRef{Kind: "ConfigMap", Namespace: "default"},
			Gap:      &event.GapInfo{FromResourceVersion: "rv2", ToResourceVersion: "rv3", Reason: "410 gone", DetectedAt: t0.Add(15 * time.Minute)}},
	}
	if _, err := store.Appends(context.Background(), recs); err != nil {
		t.Fatalf("seed: %v", err)
	}
	mat := materialize.NewMaterializer(store)
	srv, err := NewServer(store, mat, replay.NewPlanner(store, mat, replay.DefaultPolicy()), metrics.New(), "test")
	if err != nil {
		t.Fatalf("NewServer: %v", err)
	}
	ts := httptest.NewServer(srv.Handler())
	t.Cleanup(ts.Close)
	return ts, store, t0
}

func doJSON(t *testing.T, method, target string, body, out any) *http.Response {
	t.Helper()
	var rd io.Reader
	if body != nil {
		b, _ := json.Marshal(body)
		rd = bytes.NewReader(b)
	}
	req, err := http.NewRequest(method, target, rd)
	if err != nil {
		t.Fatalf("new request: %v", err)
	}
	if body != nil {
		req.Header.Set("Content-Type", "application/json")
	}
	res, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatalf("do %s %s: %v", method, target, err)
	}
	defer res.Body.Close()
	if out != nil {
		if err := json.NewDecoder(res.Body).Decode(out); err != nil {
			t.Fatalf("decode %s: %v", target, err)
		}
	}
	return res
}

func TestAPIHandlers(t *testing.T) {
	ts, store, t0 := seedTestServer(t)

	// /v1/health
	var h queryv1.Health
	if res := doJSON(t, http.MethodGet, ts.URL+"/v1/health", nil, &h); res.StatusCode != 200 || h.Status != "ok" || h.Version != "test" {
		t.Fatalf("health: code=%d %+v", res.StatusCode, h)
	}

	// /v1/streams
	var streams []queryv1.Stream
	if res := doJSON(t, http.MethodGet, ts.URL+"/v1/streams", nil, &streams); res.StatusCode != 200 || len(streams) != 1 || !streams[0].HasGaps || streams[0].GapCount != 1 {
		t.Fatalf("streams: code=%d %+v", res.StatusCode, streams)
	}

	// /v1/events pagination
	var p1, p2 queryv1.EventPage
	if res := doJSON(t, http.MethodGet, ts.URL+"/v1/events?limit=2", nil, &p1); res.StatusCode != 200 || len(p1.Items) != 2 || !p1.HasMore || p1.NextCursor == "" {
		t.Fatalf("events p1: code=%d %+v", res.StatusCode, p1)
	}
	if res := doJSON(t, http.MethodGet, ts.URL+"/v1/events?limit=2&cursor="+url.QueryEscape(p1.NextCursor), nil, &p2); res.StatusCode != 200 || len(p2.Items) != 2 || p2.Items[0].IngestSeq <= p1.Items[1].IngestSeq {
		t.Fatalf("events p2: code=%d %+v", res.StatusCode, p2)
	}

	// /v1/diff
	var diff queryv1.DiffResult
	u := fmt.Sprintf("%s/v1/diff?cluster_id=%s&namespace=default&since=%s&until=%s",
		ts.URL, testCluster, t0.Format(time.RFC3339), t0.Add(10*time.Minute).Format(time.RFC3339))
	if res := doJSON(t, http.MethodGet, u, nil, &diff); res.StatusCode != 200 || len(diff.Changed) != 1 || diff.Changed[0].Changes[0].Path != "data.v1" {
		t.Fatalf("diff: code=%d %+v", res.StatusCode, diff)
	}

	// /v1/replay-plans (409 on gaps by default, 200 with allow_gaps=true)
	snap, err := materialize.NewMaterializer(store).Snapshot(context.Background(), testCluster, t0.Add(time.Hour), "s1")
	if err != nil {
		t.Fatalf("Snapshot: %v", err)
	}
	if res := doJSON(t, http.MethodPost, ts.URL+"/v1/replay-plans", map[string]any{"cluster_id": testCluster, "snapshot_id": snap.ID}, nil); res.StatusCode != http.StatusConflict {
		t.Fatalf("gapped plan status=%d, want 409", res.StatusCode)
	}
	var plan queryv1.ReplayPlan
	if res := doJSON(t, http.MethodPost, ts.URL+"/v1/replay-plans", map[string]any{"cluster_id": testCluster, "snapshot_id": snap.ID, "allow_gaps": true}, &plan); res.StatusCode != 200 || len(plan.Objects) != 1 {
		t.Fatalf("allow_gaps plan: code=%d %+v", res.StatusCode, plan)
	}
}
