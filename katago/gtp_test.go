package katago

import (
	"bytes"
	"compress/gzip"
	"encoding/binary"
	"io"
	"strings"
	"sync"
	"testing"
	"time"
)

type safeBuffer struct {
	mu  sync.Mutex
	buf bytes.Buffer
}

func (s *safeBuffer) Write(p []byte) (int, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.buf.Write(p)
}

func (s *safeBuffer) String() string {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.buf.String()
}

func TestGTPWriterKataGoV119TailPreservationAndSorting(t *testing.T) {
	var out bytes.Buffer
	w := NewGTPWriter(&out)
	w.NumOfTransmitMoves = 1
	w.MinRefreshCentSecond = 0
	w.Compression = false

	line := "info move D4 visits 50 humanPrior 0.12 pv D4 Q16 pvVisits 9999 pvEdgeVisits 40 movesOwnership 0.1 -0.2 " +
		"info move Q16 visits 300 humanPrior 0.45 pv Q16 D16 pvVisits 300 " +
		"rootInfo visits 350 humanWinrate 0.52 ownership 0.1 0.2 ownershipStdev 0.05 0.06 policy 0.3 0.4 humanPolicy 0.2 0.8\n"

	if err := w.Write([]byte(line)); err != nil {
		t.Fatal(err)
	}
	if err := w.Close(); err != nil {
		t.Fatal(err)
	}
	got := out.String()
	if !strings.HasPrefix(got, "info move Q16 visits 300 ") {
		t.Fatalf("expected Q16 (300 visits) sorted first, got: %s", got)
	}
	if strings.Contains(got, "info move D4") {
		t.Fatalf("expected D4 truncated when NumOfTransmitMoves=1, got: %s", got)
	}
	for _, tailKey := range []string{"rootInfo visits 350 humanWinrate 0.52", "ownership 0.1 0.2", "ownershipStdev 0.05 0.06", "policy 0.3 0.4", "humanPolicy 0.2 0.8"} {
		if !strings.Contains(got, tailKey) {
			t.Fatalf("missing preserved tail section %q in: %s", tailKey, got)
		}
	}
}

func TestGTPWriterTrailingEdgeThrottleAndOrderingAndCloseGuard(t *testing.T) {
	sb := &safeBuffer{}
	w := NewGTPWriter(sb)
	w.NumOfTransmitMoves = 5
	w.MinRefreshCentSecond = 8
	w.Compression = false

	for i := 1; i <= 10; i++ {
		ln := "info move D4 visits " + string(rune('0'+i%10))
		if i == 10 {
			ln = "info move D4 visits 1600"
		} else if i == 1 {
			ln = "info move D4 visits 10"
		}
		if err := w.Write([]byte(ln + "\n")); err != nil {
			t.Fatal(err)
		}
	}
	time.Sleep(150 * time.Millisecond)
	s1 := sb.String()
	if !strings.Contains(s1, "visits 10\n") || !strings.Contains(s1, "visits 1600\n") {
		t.Fatalf("trailing-edge throttle lost initial or final info line: %q", s1)
	}

	if err := w.Write([]byte("info move Q4 visits 20\n")); err != nil {
		t.Fatal(err)
	}
	if err := w.Write([]byte("info move Q4 visits 999\nplay Q4\n")); err != nil {
		t.Fatal(err)
	}
	if err := w.Close(); err != nil {
		t.Fatal(err)
	}
	all := sb.String()
	idx999 := strings.Index(all, "visits 999\n")
	idxPlay := strings.Index(all, "play Q4\n")
	if idx999 < 0 || idxPlay < 0 || idx999 > idxPlay {
		t.Fatalf("expected visits 999 before play Q4, got: %q", all)
	}
}

func TestGTPWriterCompressionFramingAndChunkedLine(t *testing.T) {
	var out bytes.Buffer
	w := NewGTPWriter(&out)
	w.NumOfTransmitMoves = 2
	w.MinRefreshCentSecond = 0
	w.Compression = true

	fullLine := "info move D4 visits 100 pv D4 Q16 rootInfo visits 100"
	for i := 0; i < len(fullLine); i += 5 {
		end := i + 5
		if end > len(fullLine) {
			end = len(fullLine)
		}
		if err := w.Write([]byte(fullLine[i:end])); err != nil {
			t.Fatal(err)
		}
	}
	if err := w.Write([]byte("\n")); err != nil {
		t.Fatal(err)
	}
	if err := w.Close(); err != nil {
		t.Fatal(err)
	}

	raw := out.Bytes()
	if len(raw) < 6 || raw[0] != 0xff || raw[len(raw)-1] != '\n' {
		t.Fatalf("unexpected compressed frame envelope: len=%d", len(raw))
	}
	zLen := binary.LittleEndian.Uint32(raw[1:5])
	if int(5+zLen+1) != len(raw) {
		t.Fatalf("frame length mismatch: header=%d total=%d", zLen, len(raw))
	}
	gz, err := gzip.NewReader(bytes.NewReader(raw[5 : 5+zLen]))
	if err != nil {
		t.Fatal(err)
	}
	defer gz.Close()
	plain, err := io.ReadAll(gz)
	if err != nil {
		t.Fatal(err)
	}
	if string(plain) != fullLine {
		t.Fatalf("decompressed mismatch: got %q, want %q", string(plain), fullLine)
	}
}
