package wings

import "testing"

func TestParseCPUTimes(t *testing.T) {
	busy, total, ok := parseCPUTimes("cpu  100 5 50 800 20 3 2 10 7 0")
	if !ok || busy != 170 || total != 990 {
		t.Fatalf("busy %v total %v ok %v; want 170 of 990, steal busy, idle and iowait not", busy, total, ok)
	}
	if _, _, ok := parseCPUTimes("cpu0 1 2 3 4"); ok {
		t.Fatal("read a single CPU's line as the machine's")
	}
}

func TestParseMemAvailable(t *testing.T) {
	if got := parseMemAvailable("MemTotal:       16000000 kB\nMemFree:  100 kB\nMemAvailable:    8000000 kB\n"); got != 8000000<<10 {
		t.Fatalf("got %d", got)
	}
	if got := parseMemAvailable("MemTotal: 1 kB\n"); got != 0 {
		t.Fatalf("got %d without MemAvailable, want 0", got)
	}
}
