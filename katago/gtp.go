package katago

import (
	"bytes"
	"compress/gzip"
	"encoding/binary"
	"io"
	"regexp"
	"sort"
	"strconv"
	"strings"
	"sync"
	"time"
)

const maxRetainedGTPBufCap = 64 * 1024

var (
	visitsRegex      = regexp.MustCompile(`\bvisits ([0-9]+)`)
	tailSectionRegex = regexp.MustCompile(`(?:^|\s)(rootInfo|ownership|ownershipStdev|policy|humanPolicy)(?:\s|$)`)
)

type GTPWriter struct {
	NumOfTransmitMoves   int
	MinRefreshCentSecond int
	Compression          bool

	mu                sync.Mutex
	writer            io.Writer
	buf               []byte
	scanPos           int
	gw                *gzip.Writer
	zippedBuf         bytes.Buffer
	frameBuf          bytes.Buffer
	latestInfoWriteAt time.Time
	hasLatestInfo     bool
	pendingInfo       string
	hasPending        bool
	timer             *time.Timer
	closed            bool
	writeErr          error
}

type infoData struct {
	body   string
	visits int
}

func NewGTPWriter(writer io.Writer) *GTPWriter {
	return &GTPWriter{
		NumOfTransmitMoves:   15,
		writer:               writer,
		MinRefreshCentSecond: 30,
		Compression:          false,
	}
}

func (w *GTPWriter) Write(p []byte) error {
	w.mu.Lock()
	defer w.mu.Unlock()

	if w.closed {
		return io.ErrClosedPipe
	}
	if w.writeErr != nil {
		return w.writeErr
	}
	if len(p) == 0 {
		return nil
	}

	w.buf = append(w.buf, p...)
	start := 0
	for {
		searchFrom := w.scanPos
		if searchFrom < start {
			searchFrom = start
		}
		idx := bytes.IndexByte(w.buf[searchFrom:], '\n')
		if idx < 0 {
			break
		}
		nlPos := searchFrom + idx
		line := string(w.buf[start:nlPos])
		start = nlPos + 1
		w.scanPos = start

		if err := w.handleLineLocked(line); err != nil {
			w.writeErr = err
			return err
		}
	}

	if start > 0 {
		rem := copy(w.buf, w.buf[start:])
		w.buf = w.buf[:rem]
	}
	w.scanPos = len(w.buf)
	if len(w.buf) == 0 && cap(w.buf) > maxRetainedGTPBufCap {
		w.buf = nil
	}
	return nil
}

func (w *GTPWriter) Close() error {
	w.mu.Lock()
	defer w.mu.Unlock()

	if w.closed {
		return w.writeErr
	}
	if w.timer != nil {
		w.timer.Stop()
		w.timer = nil
	}

	if len(w.buf) > 0 && w.writeErr == nil {
		line := string(w.buf)
		w.buf = nil
		w.scanPos = 0
		if err := w.handleLineLocked(line); err != nil {
			w.writeErr = err
		}
	}

	if w.hasPending && w.writeErr == nil {
		pending := w.pendingInfo
		w.pendingInfo = ""
		w.hasPending = false
		if err := w.emitLineLocked(pending, true); err != nil {
			w.writeErr = err
		}
	}

	if w.timer != nil {
		w.timer.Stop()
		w.timer = nil
	}
	w.closed = true
	return w.writeErr
}

func (w *GTPWriter) onTimer() {
	w.mu.Lock()
	defer w.mu.Unlock()

	w.timer = nil
	if w.closed || !w.hasPending || w.writeErr != nil {
		return
	}
	line := w.pendingInfo
	w.pendingInfo = ""
	w.hasPending = false
	if err := w.emitLineLocked(line, true); err != nil {
		w.writeErr = err
		return
	}
	w.latestInfoWriteAt = time.Now()
	w.hasLatestInfo = true
}

func (w *GTPWriter) handleLineLocked(rawLine string) error {
	processed := w.processLine(rawLine)
	if strings.HasPrefix(processed, "info ") || processed == "info" {
		if w.MinRefreshCentSecond <= 0 {
			return w.emitLineLocked(processed, true)
		}
		minInterval := time.Duration(w.MinRefreshCentSecond) * 10 * time.Millisecond
		now := time.Now()
		if !w.hasLatestInfo || now.Sub(w.latestInfoWriteAt) >= minInterval {
			if w.timer != nil {
				w.timer.Stop()
				w.timer = nil
			}
			w.pendingInfo = ""
			w.hasPending = false
			if err := w.emitLineLocked(processed, true); err != nil {
				return err
			}
			w.latestInfoWriteAt = now
			w.hasLatestInfo = true
			return nil
		}
		w.pendingInfo = processed
		w.hasPending = true
		if w.timer == nil {
			wait := minInterval - now.Sub(w.latestInfoWriteAt)
			if wait < time.Millisecond {
				wait = time.Millisecond
			}
			w.timer = time.AfterFunc(wait, w.onTimer)
		}
		return nil
	}

	if w.hasPending {
		if w.timer != nil {
			w.timer.Stop()
			w.timer = nil
		}
		pending := w.pendingInfo
		w.pendingInfo = ""
		w.hasPending = false
		if err := w.emitLineLocked(pending, true); err != nil {
			return err
		}
	}
	w.hasLatestInfo = false
	return w.emitLineLocked(processed, false)
}

func (w *GTPWriter) emitLineLocked(line string, allowCompress bool) error {
	w.frameBuf.Reset()
	if allowCompress && w.Compression {
		w.zippedBuf.Reset()
		if w.gw == nil {
			gw, err := gzip.NewWriterLevel(&w.zippedBuf, gzip.DefaultCompression)
			if err != nil {
				return err
			}
			w.gw = gw
		} else {
			w.gw.Reset(&w.zippedBuf)
		}
		if _, err := w.gw.Write([]byte(line)); err != nil {
			return err
		}
		if err := w.gw.Close(); err != nil {
			return err
		}
		zipped := w.zippedBuf.Bytes()
		w.frameBuf.WriteByte(0xff)
		var lb [4]byte
		binary.LittleEndian.PutUint32(lb[:], uint32(len(zipped)))
		w.frameBuf.Write(lb[:])
		w.frameBuf.Write(zipped)
		w.frameBuf.WriteByte('\n')
		if w.zippedBuf.Cap() > maxRetainedGTPBufCap {
			w.zippedBuf = bytes.Buffer{}
		}
	} else {
		w.frameBuf.WriteString(line)
		w.frameBuf.WriteByte('\n')
	}

	data := w.frameBuf.Bytes()
	_, err := w.writer.Write(data)
	if w.frameBuf.Cap() > maxRetainedGTPBufCap {
		w.frameBuf = bytes.Buffer{}
	}
	return err
}

func (w *GTPWriter) processLine(line string) string {
	line = strings.TrimSuffix(line, "\r")
	if !strings.HasPrefix(line, "info move ") {
		return line
	}
	if w.NumOfTransmitMoves <= 0 {
		return line
	}

	movesPart := line
	tailPart := ""
	if loc := tailSectionRegex.FindStringIndex(line); loc != nil {
		movesPart = line[:loc[0]]
		tailPart = strings.TrimLeft(line[loc[0]:], " \t")
	}

	parts := strings.Split(movesPart, "info move ")
	infoDatas := make([]infoData, 0, len(parts))
	for _, part := range parts {
		body := strings.TrimSpace(part)
		if body == "" {
			continue
		}
		visits := 0
		if match := visitsRegex.FindStringSubmatch(body); len(match) > 1 {
			if v, err := strconv.Atoi(match[1]); err == nil {
				visits = v
			}
		}
		infoDatas = append(infoDatas, infoData{
			body:   body,
			visits: visits,
		})
	}
	if len(infoDatas) == 0 {
		return line
	}

	sort.SliceStable(infoDatas, func(i, j int) bool {
		return infoDatas[i].visits > infoDatas[j].visits
	})

	limit := w.NumOfTransmitMoves
	if limit > len(infoDatas) {
		limit = len(infoDatas)
	}

	var out strings.Builder
	out.Grow(len(line))
	for i := 0; i < limit; i++ {
		if i > 0 {
			out.WriteByte(' ')
		}
		out.WriteString("info move ")
		out.WriteString(infoDatas[i].body)
	}
	if tailPart != "" {
		out.WriteByte(' ')
		out.WriteString(tailPart)
	}
	return out.String()
}
