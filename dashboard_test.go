package wings

import (
	"bufio"
	"context"
	"encoding/json"
	"log/slog"
	"net/http"
	"reflect"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/ligustah/wings/flow"
)

// applyPatch is the client's half of mergePatch.
func applyPatch(to, patch map[string]any) {
	for k, v := range patch {
		if v == nil {
			delete(to, k)
			continue
		}
		sub, ok := v.(map[string]any)
		if !ok {
			to[k] = v
			continue
		}
		at, ok := to[k].(map[string]any)
		if !ok {
			at = map[string]any{}
			to[k] = at
		}
		applyPatch(at, sub)
	}
}

func parseJSON(t *testing.T, s string) map[string]any {
	t.Helper()
	var v map[string]any
	if err := json.Unmarshal([]byte(s), &v); err != nil {
		t.Fatalf("parse %s: %v", s, err)
	}
	return v
}

func TestMergePatchCarriesOnlyWhatChanged(t *testing.T) {
	cases := []struct{ name, from, to, patch string }{
		{"nothing", `{"a":{"b":1}}`, `{"a":{"b":1}}`, `{}`},
		{"a field", `{"w":{"1":{"cpu":1,"mem":2},"2":{"cpu":1}}}`, `{"w":{"1":{"cpu":3,"mem":2},"2":{"cpu":1}}}`, `{"w":{"1":{"cpu":3}}}`},
		{"an entry come and gone", `{"w":{"1":{"x":1}}}`, `{"w":{"2":{"x":1}}}`, `{"w":{"1":null,"2":{"x":1}}}`},
		{"a list as a whole", `{"l":[1,2]}`, `{"l":[1,3]}`, `{"l":[1,3]}`},
		{"an object for a value", `{"a":1}`, `{"a":{"b":1}}`, `{"a":{"b":1}}`},
	}
	for _, c := range cases {
		from, to := parseJSON(t, c.from), parseJSON(t, c.to)
		patch := mergePatch(from, to)
		if !reflect.DeepEqual(patch, parseJSON(t, c.patch)) {
			t.Errorf("%s: patch %v, want %s", c.name, patch, c.patch)
		}
		if applyPatch(from, patch); !reflect.DeepEqual(from, to) {
			t.Errorf("%s: patched to %v, want %v", c.name, from, to)
		}
	}
}

func TestPlainJSONDropsNullsAndNoise(t *testing.T) {
	got, err := plainJSON(map[string]any{"gone": nil, "rate": 1.23456789, "bytes": int64(2518145454), "in": []float64{0.1 + 0.2}})
	if err != nil {
		t.Fatal(err)
	}
	b, _ := json.Marshal(got)
	if want := `{"bytes":2518145454,"in":[0.3],"rate":1.23457}`; string(b) != want {
		t.Fatalf("got %s, want %s", b, want)
	}
}

// liveStream follows /api/live, keeping the state its events add up to.
type liveStream struct {
	mu     sync.Mutex
	state  map[string]any
	events []string
	err    error
}

func followLive(ctx context.Context, t *testing.T, addr, query string) *liveStream {
	t.Helper()
	req, _ := http.NewRequestWithContext(ctx, http.MethodGet, "http://"+addr+"/api/live?"+query, nil)
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatalf("GET /api/live: %v", err)
	}
	l := &liveStream{state: map[string]any{}}
	go func() {
		defer resp.Body.Close()
		sc := bufio.NewScanner(resp.Body)
		sc.Buffer(nil, 16<<20)
		event := ""
		for sc.Scan() {
			if e, ok := strings.CutPrefix(sc.Text(), "event: "); ok {
				event = e
			}
			if data, ok := strings.CutPrefix(sc.Text(), "data: "); ok {
				var v map[string]any
				err := json.Unmarshal([]byte(data), &v)
				l.mu.Lock()
				l.events = append(l.events, event)
				l.err = err
				applyPatch(l.state, v)
				l.mu.Unlock()
			}
		}
	}()
	return l
}

// decode is the state so far as the server's own type.
func (l *liveStream) decode(t *testing.T) dashState {
	t.Helper()
	l.mu.Lock()
	defer l.mu.Unlock()
	if l.err != nil {
		t.Fatalf("a live event did not parse: %v", l.err)
	}
	b, _ := json.Marshal(l.state)
	var out dashState
	if err := json.Unmarshal(b, &out); err != nil {
		t.Fatalf("live state does not decode: %v", err)
	}
	return out
}

var gates []chan struct{}

var waitsAtGate = flow.Define(func(ctx flow.Context, i int) (int, error) {
	// An event for the thread's history, which is empty until one is committed.
	if err := ctx.Sleep(time.Millisecond); err != nil {
		return 0, err
	}
	select {
	case <-gates[i]:
		return i, nil
	case <-ctx.Done():
		return 0, ctx.Err()
	}
}, flow.WithName("test.waitsAtGate"))

// THE POINT: a page following a run over one connection sees threads come and
// go, from the whole state once and then only patches to it. Each thread here
// replaces the one before, so the number of histories never changes.
func TestTheLiveStreamFollowsARun(t *testing.T) {
	gates = []chan struct{}{make(chan struct{}), make(chan struct{})}
	c := start(t, Config{Target: InProcess(), Workers: 1, CommitInterval: -1, UI: "127.0.0.1:0"})
	run := flow.NewName()
	done := make(chan error, 1)
	go func() {
		done <- c.Run(t.Context(), run, func(ctx flow.Context) error {
			for i := range gates {
				if _, err := ctx.Go(waitsAtGate, i).Await(ctx); err != nil {
					return err
				}
			}
			return nil
		})
	}()

	live := followLive(t.Context(), t, c.uiAddr, "view=run&run="+run)
	shows := func(thread string) func() bool {
		return func() bool {
			s := live.decode(t)
			return s.Run != nil && s.Run.Threads[thread].Fn == "test.waitsAtGate"
		}
	}
	for i, thread := range []string{"main.0", "main.1"} {
		if !eventually(t, 20*time.Second, shows(thread)) {
			t.Fatalf("the stream never showed %s; it has %+v", thread, live.decode(t).Run)
		}
		close(gates[i])
	}
	if err := <-done; err != nil {
		t.Fatalf("Run: %v", err)
	}
	if !eventually(t, 20*time.Second, func() bool { return live.decode(t).Runs[run] == "completed" }) {
		t.Fatalf("the stream never showed the run completed: %v", live.decode(t).Runs)
	}

	live.mu.Lock()
	events := live.events
	live.mu.Unlock()
	for i, e := range events {
		if want := map[bool]string{true: "state", false: "patch"}[i == 0]; e != want {
			t.Fatalf("event %d is %q, want the state once and patches after it: %v", i, e, events)
		}
	}
}

// THE POINT: a page left open does not hold up closing the inspector.
func TestTheInspectorClosesWithAPageOpen(t *testing.T) {
	srv, err := serveInspector(t.TempDir(), "127.0.0.1:0", slog.New(slog.DiscardHandler))
	if err != nil {
		t.Fatalf("serveInspector: %v", err)
	}
	live := followLive(t.Context(), t, srv.addr, "")
	if !eventually(t, 10*time.Second, func() bool { return live.decode(t).Status.Target == "inspect" }) {
		t.Fatal("the stream never sent the state")
	}
	closed := make(chan error, 1)
	go func() { closed <- srv.close() }()
	select {
	case <-closed:
	case <-time.After(10 * time.Second):
		t.Fatal("close waits for the open page")
	}
}

// THE POINT: a client that polls faster than a slow state is built, giving up on
// each request, does not stack builds up.
func TestPollsOfASlowStateShareOneBuild(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		var builds atomic.Int32
		release := make(chan struct{})
		state := oneAtATime(func(ctx context.Context, view, run string) dashState {
			builds.Add(1)
			<-release
			if ctx.Err() != nil {
				t.Error("the build was cancelled with its client")
			}
			return dashState{Runs: map[string]string{"r": view}}
		})

		const waiting = 20
		done := make(chan dashState, 1+waiting)
		poll := func() context.CancelFunc {
			ctx, giveUp := context.WithCancel(t.Context())
			go func() { done <- state(ctx, "overview", "") }()
			synctest.Wait()
			return giveUp
		}
		poll()()
		poll()()
		synctest.Wait()
		select {
		case s := <-done:
			if s.Error == "" {
				t.Fatalf("a request whose client is gone got %+v", s)
			}
		default:
			t.Fatal("a request whose client is gone still waits for its state")
		}

		for range waiting {
			defer poll()()
		}
		time.Sleep(time.Second)
		close(release)
		for range 1 + waiting {
			if s := <-done; s.Runs["r"] != "overview" {
				t.Fatalf("a request got %+v", s)
			}
		}
		if n := builds.Load(); n != 1 {
			t.Fatalf("%d builds, want the one that was under way", n)
		}
		if s := state(t.Context(), "run", "r"); s.Runs["r"] != "run" || builds.Load() != 2 {
			t.Fatalf("another view got %+v after %d builds", s, builds.Load())
		}
	})
}
