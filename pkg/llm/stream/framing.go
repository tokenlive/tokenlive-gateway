package stream

import (
	"bytes"
	"fmt"
	"strings"
)

// sseFramer buffers incoming bytes until complete SSE frame boundaries, enforces maxFrameBytes,
// preserves verbatim raw frame bytes for passthrough, and parses each block into an Event.
type sseFramer struct {
	pending       []byte
	maxFrameBytes int
}

func newSSEFramer(maxFrameBytes int) *sseFramer {
	return &sseFramer{maxFrameBytes: maxFrameBytes}
}

func (f *sseFramer) feed(chunk []byte) (rawBatch []byte, events []Event, err error) {
	prevLen := len(f.pending)
	if len(chunk) > 0 {
		f.pending = append(f.pending, chunk...)
	}

	completeLen := completeSSEPrefixLen(f.pending, max(0, prevLen-3))
	if completeLen == 0 && f.maxFrameBytes > 0 && len(f.pending) > f.maxFrameBytes {
		return nil, nil, fmt.Errorf("upstream SSE frame exceeds %d bytes", f.maxFrameBytes)
	}
	if completeLen == 0 {
		return nil, nil, nil
	}

	rawBatch = bytes.Clone(f.pending[:completeLen])
	events = parseSSEBlocks(rawBatch)

	copy(f.pending, f.pending[completeLen:])
	f.pending = f.pending[:len(f.pending)-completeLen]
	if f.maxFrameBytes > 0 && len(f.pending) > f.maxFrameBytes {
		return nil, nil, fmt.Errorf("upstream SSE frame exceeds %d bytes", f.maxFrameBytes)
	}
	return rawBatch, events, nil
}

func (f *sseFramer) pendingBytes() []byte {
	return f.pending
}

func (f *sseFramer) drain() []byte {
	if len(f.pending) == 0 {
		return nil
	}
	out := bytes.Clone(f.pending)
	f.pending = f.pending[:0]
	return out
}

func completeSSEPrefixLen(data []byte, start int) int {
	if start < 0 {
		start = 0
	}

	completeLen := 0
	for i := start; i < len(data); i++ {
		end := sseDelimiterLen(data, i)
		if end > 0 {
			completeLen = i + end
			i = completeLen - 1
		}
	}
	return completeLen
}

func sseDelimiterLen(data []byte, i int) int {
	switch data[i] {
	case '\n':
		if i+1 < len(data) && data[i+1] == '\n' {
			return 2
		}
		if i+2 < len(data) && data[i+1] == '\r' && data[i+2] == '\n' {
			return 3
		}
	case '\r':
		if i+1 < len(data) && data[i+1] == '\r' {
			return 2
		}
		if i+2 < len(data) && data[i+1] == '\n' && data[i+2] == '\n' {
			return 3
		}
		if i+3 < len(data) && data[i+1] == '\n' && data[i+2] == '\r' && data[i+3] == '\n' {
			return 4
		}
	}
	return 0
}

func parseSSEBlocks(raw []byte) []Event {
	var events []Event
	blockStart := 0
	for i := 0; i < len(raw); i++ {
		delimLen := sseDelimiterLen(raw, i)
		if delimLen == 0 {
			continue
		}
		blockEnd := i
		nextStart := i + delimLen
		blockRaw := raw[blockStart:nextStart]
		ev := parseSingleSSEBlock(raw[blockStart:blockEnd], blockRaw)
		events = append(events, ev)
		blockStart = nextStart
		i = nextStart - 1
	}
	return events
}

func parseSingleSSEBlock(block []byte, raw []byte) Event {
	normalized := strings.ReplaceAll(string(block), "\r\n", "\n")
	normalized = strings.ReplaceAll(normalized, "\r", "\n")

	var eventName string
	var dataLines []string

	for _, line := range strings.Split(normalized, "\n") {
		if line == "" {
			continue
		}
		if strings.HasPrefix(line, "event:") {
			eventName = strings.TrimSpace(strings.TrimPrefix(line, "event:"))
		} else if strings.HasPrefix(line, "data:") {
			cleanLine := strings.TrimPrefix(line, "data:")
			// Standard SSE spec: strip a single leading space if present.
			cleanLine = strings.TrimPrefix(cleanLine, " ")
			dataLines = append(dataLines, cleanLine)
		}
		// Ignore id:, retry:, comment fields.
	}

	if len(dataLines) == 0 {
		return Event{Raw: raw, Event: eventName, CommentOnly: true}
	}

	data := strings.Join(dataLines, "\n")
	return Event{
		Raw:   raw,
		Event: eventName,
		Data:  data,
		Done:  strings.TrimSpace(data) == "[DONE]",
	}
}
