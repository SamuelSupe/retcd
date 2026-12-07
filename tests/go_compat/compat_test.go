package go_compat

import (
	"context"
	"errors"
	"os"
	"testing"
	"time"

	"go.etcd.io/etcd/api/v3/mvccpb"
	"go.etcd.io/etcd/api/v3/v3rpc/rpctypes"
	clientv3 "go.etcd.io/etcd/client/v3"
	"go.etcd.io/etcd/client/v3/concurrency"
)

func mustClient(t *testing.T) *clientv3.Client {
	t.Helper()
	ep := os.Getenv("RETCD_ENDPOINT")
	if ep == "" {
		t.Skip("RETCD_ENDPOINT not set; skipping live Go clientv3 compatibility test")
	}
	cli, err := clientv3.New(clientv3.Config{
		Endpoints:            []string{ep},
		DialTimeout:          5 * time.Second,
		DialKeepAliveTime:    5 * time.Second,
		DialKeepAliveTimeout: 5 * time.Second,
	})
	if err != nil {
		t.Fatalf("failed to connect to retcd at %s: %v", ep, err)
	}
	t.Cleanup(func() { _ = cli.Close() })
	return cli
}

func TestClientV3CoreAndCompactErrorCompat(t *testing.T) {
	cli := mustClient(t)
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()

	// Sync & MemberList & Status
	if err := cli.Sync(ctx); err != nil {
		t.Fatalf("Sync failed: %v", err)
	}
	ml, err := cli.MemberList(ctx)
	if err != nil || len(ml.Members) < 1 {
		t.Fatalf("MemberList failed: resp=%v err=%v", ml, err)
	}
	st, err := cli.Status(ctx, cli.Endpoints()[0])
	if err != nil {
		t.Fatalf("Status failed: %v", err)
	}
	if st.Version == "" || st.Leader == 0 {
		t.Fatalf("unexpected Status response: %+v", st)
	}

	// KV Put / Get / Prefix / Sort / Revision
	p1, err := cli.Put(ctx, "/go/kv/a", "v1")
	if err != nil {
		t.Fatalf("Put a v1 failed: %v", err)
	}
	r1 := p1.Header.Revision

	p2, err := cli.Put(ctx, "/go/kv/a", "v2", clientv3.WithPrevKV())
	if err != nil {
		t.Fatalf("Put a v2 failed: %v", err)
	}
	if p2.PrevKv == nil || string(p2.PrevKv.Value) != "v1" {
		t.Fatalf("expected PrevKv=v1, got %+v", p2.PrevKv)
	}
	r2 := p2.Header.Revision

	if _, err := cli.Put(ctx, "/go/kv/b", "vb"); err != nil {
		t.Fatalf("Put b failed: %v", err)
	}

	resp, err := cli.Get(ctx, "/go/kv/", clientv3.WithPrefix(), clientv3.WithSort(clientv3.SortByKey, clientv3.SortDescend))
	if err != nil {
		t.Fatalf("Prefix Get failed: %v", err)
	}
	if resp.Count != 2 || len(resp.Kvs) != 2 || string(resp.Kvs[0].Key) != "/go/kv/b" {
		t.Fatalf("unexpected prefix get: %+v", resp)
	}

	// Compact at r2 and verify rpctypes.ErrCompacted on r1
	if _, err := cli.Compact(ctx, r2, clientv3.WithCompactPhysical()); err != nil {
		t.Fatalf("Compact failed: %v", err)
	}
	_, err = cli.Get(ctx, "/go/kv/a", clientv3.WithRev(r1))
	if !errors.Is(err, rpctypes.ErrCompacted) {
		t.Fatalf("expected rpctypes.ErrCompacted, got: %v", err)
	}
}

func TestClientV3LeaseKeepAliveAndWatch(t *testing.T) {
	cli := mustClient(t)
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()

	grant, err := cli.Grant(ctx, 2)
	if err != nil {
		t.Fatalf("Grant failed: %v", err)
	}

	kaCtx, kaCancel := context.WithCancel(ctx)
	kaCh, err := cli.KeepAlive(kaCtx, grant.ID)
	if err != nil {
		t.Fatalf("KeepAlive failed: %v", err)
	}
	// Verify initial keepalive response arrives
	select {
	case kaResp, ok := <-kaCh:
		if !ok || kaResp == nil || kaResp.TTL != 2 {
			t.Fatalf("unexpected keepalive response: ok=%v resp=%+v", ok, kaResp)
		}
	case <-time.After(3 * time.Second):
		t.Fatal("timed out waiting for KeepAlive response")
	}

	putResp, err := cli.Put(ctx, "/go/svc/node1", "10.0.1.1:8080", clientv3.WithLease(grant.ID))
	if err != nil {
		t.Fatalf("Put with lease failed: %v", err)
	}

	ttlResp, err := cli.TimeToLive(ctx, grant.ID, clientv3.WithAttachedKeys())
	if err != nil || ttlResp.GrantedTTL != 2 || len(ttlResp.Keys) != 1 {
		t.Fatalf("unexpected TimeToLive: resp=%+v err=%v", ttlResp, err)
	}

	// Watch from putResp.Header.Revision with WithPrevKV and wait for PUT replay + expiry DELETE
	wch := cli.Watch(ctx, "/go/svc/", clientv3.WithPrefix(), clientv3.WithRev(putResp.Header.Revision), clientv3.WithPrevKV())

	// Stop keepalive so lease expires naturally
	kaCancel()

	var sawPut, sawDelete bool
	deadline := time.After(6 * time.Second)
	for !(sawPut && sawDelete) {
		select {
		case wresp, ok := <-wch:
			if !ok {
				t.Fatal("watch channel closed unexpectedly")
			}
			for _, ev := range wresp.Events {
				if ev.Type == mvccpb.PUT && string(ev.Kv.Key) == "/go/svc/node1" {
					sawPut = true
				}
				if ev.Type == mvccpb.DELETE && string(ev.Kv.Key) == "/go/svc/node1" {
					if ev.PrevKv == nil || string(ev.PrevKv.Value) != "10.0.1.1:8080" {
						t.Fatalf("expected PrevKv on lease expiry delete, got %+v", ev.PrevKv)
					}
					sawDelete = true
				}
			}
		case <-deadline:
			t.Fatalf("timed out waiting for watch events (sawPut=%v, sawDelete=%v)", sawPut, sawDelete)
		}
	}
}

func TestConcurrencyMutexAndElection(t *testing.T) {
	cli := mustClient(t)
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()

	s1, err := concurrency.NewSession(cli, concurrency.WithTTL(5))
	if err != nil {
		t.Fatalf("NewSession s1 failed: %v", err)
	}
	defer func() { _ = s1.Close() }()

	s2, err := concurrency.NewSession(cli, concurrency.WithTTL(5))
	if err != nil {
		t.Fatalf("NewSession s2 failed: %v", err)
	}
	defer func() { _ = s2.Close() }()

	// 1. Distributed Mutex
	m1 := concurrency.NewMutex(s1, "/go/locks/job")
	m2 := concurrency.NewMutex(s2, "/go/locks/job")

	if err := m1.Lock(ctx); err != nil {
		t.Fatalf("m1.Lock failed: %v", err)
	}

	if err := m2.TryLock(ctx); !errors.Is(err, concurrency.ErrLocked) {
		t.Fatalf("expected concurrency.ErrLocked from m2.TryLock, got: %v", err)
	}

	acquired := make(chan error, 1)
	go func() {
		acquired <- m2.Lock(ctx)
	}()

	time.Sleep(150 * time.Millisecond)
	if err := m1.Unlock(ctx); err != nil {
		t.Fatalf("m1.Unlock failed: %v", err)
	}

	select {
	case err := <-acquired:
		if err != nil {
			t.Fatalf("m2.Lock after m1.Unlock failed: %v", err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("timed out waiting for m2.Lock after m1.Unlock")
	}
	if err := m2.Unlock(ctx); err != nil {
		t.Fatalf("m2.Unlock failed: %v", err)
	}

	// 2. Distributed Leader Election
	e1 := concurrency.NewElection(s1, "/go/election/primary")
	e2 := concurrency.NewElection(s2, "/go/election/primary")

	if err := e1.Campaign(ctx, "node-1"); err != nil {
		t.Fatalf("e1.Campaign failed: %v", err)
	}

	leaderResp, err := e2.Leader(ctx)
	if err != nil || len(leaderResp.Kvs) != 1 || string(leaderResp.Kvs[0].Value) != "node-1" {
		t.Fatalf("unexpected Leader response: resp=%+v err=%v", leaderResp, err)
	}

	elected := make(chan error, 1)
	go func() {
		elected <- e2.Campaign(ctx, "node-2")
	}()

	time.Sleep(150 * time.Millisecond)
	if err := e1.Resign(ctx); err != nil {
		t.Fatalf("e1.Resign failed: %v", err)
	}

	select {
	case err := <-elected:
		if err != nil {
			t.Fatalf("e2.Campaign after e1.Resign failed: %v", err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("timed out waiting for e2 to win election")
	}

	leaderResp2, err := e1.Leader(ctx)
	if err != nil || len(leaderResp2.Kvs) != 1 || string(leaderResp2.Kvs[0].Value) != "node-2" {
		t.Fatalf("unexpected new Leader: resp=%+v err=%v", leaderResp2, err)
	}
}
