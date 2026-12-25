package stream

import (
	"context"
	"io"
	"net/http"

	"github.com/tokenlive/tokenlive-gateway/pkg/core"
	"github.com/tokenlive/tokenlive-gateway/pkg/usage"
)

const defaultMaxFrameBytes = 1 << 20 // 1 MiB

// UpstreamStream is the seam between transport setup (upstream.Call) and stream relay.
// Production uses *upstream.Response; tests inject deterministic in-memory streams.
type UpstreamStream interface {
	io.ReadCloser
	AttemptContext() context.Context
	CancelAttempt(cause error)
}

// Event represents one complete parsed SSE frame.
type Event struct {
	Raw         []byte
	Event       string
	Data        string
	Done        bool
	CommentOnly bool
}

// OutboundFrame is one frame to write downstream.
// When Raw is non-empty, it is written verbatim; otherwise Event/Data are formatted as SSE.
type OutboundFrame struct {
	Raw              []byte
	Event            string
	Data             []byte
	TransmittedChars int
	Flush            bool
}

// SSEEventFrame builds an "event: <event>\ndata: <data>\n\n" frame.
func SSEEventFrame(event string, data []byte, chars int, flush bool) OutboundFrame {
	return OutboundFrame{
		Event:            event,
		Data:             data,
		TransmittedChars: chars,
		Flush:            flush,
	}
}

// SSEDataFrame builds a "data: <data>\n\n" frame.
func SSEDataFrame(data []byte, chars int, flush bool) OutboundFrame {
	return OutboundFrame{
		Data:             data,
		TransmittedChars: chars,
		Flush:            flush,
	}
}

// Action is the declarative instruction returned by passthrough and translation adapters.
// Adapters never write to http.ResponseWriter or mutate Delivery flags directly.
type Action struct {
	Outbound         []OutboundFrame
	UsageObs         usage.Observation
	UsageMerge       usage.Tokens
	TransmittedChars int
	ResponseID       string
	ResponseModel    string

	// Applied strictly after Outbound write+flush succeeds:
	Completed      bool
	TerminalError  bool // With non-nil err: deliver Outbound, mark TerminalErrorDelivered, then return err.
	BestEffortTail bool // With non-nil err on EOF: if Committed, attempt Outbound ignoring write errors, flush, return err.
	EmitDone       bool // Append "data: [DONE]\n\n" and flush after Outbound.
	StopReading    bool // Break out of the upstream read loop after applying this action.
	SkipEOF        bool // Combined with StopReading: skip calling OnEOF.
	FlushAfter     bool
	AfterFlush     func(*core.GatewayContext)
}

// EventCodec adapts a single streaming protocol translator FSM to RelayTranslated.
// All callbacks execute sequentially on the request goroutine.
type EventCodec interface {
	PrepareHeaders(gctx *core.GatewayContext) http.Header
	ValidateRawPreCommit(raw []byte) error
	OnEvent(gctx *core.GatewayContext, ev Event) (Action, error)
	OnEOF(gctx *core.GatewayContext, latestUsage usage.Tokens, tail []byte) (Action, error)
}

// BatchPreCommitValidator is an optional interface an EventCodec may implement
// to inspect a full batch of parsed SSE events before the stream commits headers/TTFT.
// Returning a non-nil error rejects the entire batch pre-commit so retry/failover stays clean.
type BatchPreCommitValidator interface {
	ValidateBatchPreCommit(gctx *core.GatewayContext, rawBatch []byte, events []Event) error
}
