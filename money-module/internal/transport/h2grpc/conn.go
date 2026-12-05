package h2grpc

import (
	"bytes"
	"context"
	"encoding/base64"
	"encoding/binary"
	"strings"
	"time"

	"money-module/internal/transport/iouring"

	"golang.org/x/net/http2/hpack"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
)

type h2Stream struct {
	id         uint32
	method     string
	httpMethod string
	contentTyp string
	encoding   string
	timeout    time.Duration
	hasTimeout bool
	md         metadata.MD

	reqBuf       []byte
	recvConsumed uint32
	sendWin      int32

	cancel     context.CancelFunc
	dispatched bool

	// Pending outbound response bytes waiting on HTTP/2 flow control.
	pendingData     []byte
	pendingTrailers bool
	flowBlocked     bool
}

// h2Conn owns all HTTP/2 state for a single TCP connection.
// All methods are called exclusively from the single reactor thread.
type h2Conn struct {
	id  iouring.ConnID
	srv *Server

	prefaceDone bool
	closed      bool
	draining    bool

	inBuf  []byte
	outBuf []byte

	hpackDec    *hpack.Decoder
	hpackFields []hpack.HeaderField

	// CONTINUATION reassembly state.
	expectContStream uint32
	contEndStream    bool
	contBuf          []byte

	peerMaxFrameSize uint32
	peerInitWinSize  int32
	connSendWin      int32
	connRecvConsumed uint32
	lastClientStream uint32

	streams        map[uint32]*h2Stream
	blockedStreams []uint32
}

func newH2Conn(id iouring.ConnID, srv *Server) *h2Conn {
	c := &h2Conn{
		id:               id,
		srv:              srv,
		hpackFields:      make([]hpack.HeaderField, 0, 16),
		peerMaxFrameSize: defaultPeerMaxFrameSize,
		peerInitWinSize:  defaultInitialWindowSize,
		connSendWin:      defaultInitialWindowSize,
		streams:          make(map[uint32]*h2Stream),
	}
	c.hpackDec = hpack.NewDecoder(4096, func(f hpack.HeaderField) {
		c.hpackFields = append(c.hpackFields, f)
	})
	// Send server connection preface immediately (RFC 9113 §3.5).
	c.outBuf = appendSettingsFrame(c.outBuf, [][2]uint32{
		{uint32(settingMaxConcurrentStreams), serverMaxConcurrentStreams},
		{uint32(settingInitialWindowSize), serverInitialWindowSize},
		{uint32(settingMaxFrameSize), serverMaxFrameSize},
	})
	if serverConnWindowSize > uint32(defaultInitialWindowSize) {
		c.outBuf = appendWindowUpdate(c.outBuf, 0, serverConnWindowSize-uint32(defaultInitialWindowSize))
	}
	c.flush()
	return c
}

func (c *h2Conn) onData(data []byte) {
	if c.closed || len(data) == 0 {
		return
	}
	c.inBuf = append(c.inBuf, data...)

	if !c.prefaceDone {
		if len(c.inBuf) < len(clientPreface) {
			return
		}
		if !bytes.Equal(c.inBuf[:len(clientPreface)], []byte(clientPreface)) {
			c.failConnection(errCodeProtocol)
			return
		}
		c.prefaceDone = true
		c.consumeIn(len(clientPreface))
	}

	for !c.closed && len(c.inBuf) >= frameHeaderLen {
		fh := parseFrameHeader(c.inBuf[:frameHeaderLen])
		if fh.length > serverMaxFrameSize {
			c.failConnection(errCodeFrameSize)
			return
		}
		totalLen := frameHeaderLen + int(fh.length)
		if len(c.inBuf) < totalLen {
			break
		}
		payload := c.inBuf[frameHeaderLen:totalLen]
		c.handleFrame(fh, payload)
		c.consumeIn(totalLen)
	}

	c.flush()
}

func (c *h2Conn) consumeIn(n int) {
	if n >= len(c.inBuf) {
		if cap(c.inBuf) > 131072 {
			c.inBuf = nil
		} else {
			c.inBuf = c.inBuf[:0]
		}
		return
	}
	rem := len(c.inBuf) - n
	copy(c.inBuf, c.inBuf[n:])
	c.inBuf = c.inBuf[:rem]
}

func (c *h2Conn) handleFrame(fh frameHeader, payload []byte) {
	if c.expectContStream != 0 {
		if fh.typ != frameContinuation || fh.streamID != c.expectContStream {
			c.failConnection(errCodeProtocol)
			return
		}
		c.handleContinuation(fh, payload)
		return
	}

	switch fh.typ {
	case frameSettings:
		c.handleSettings(fh, payload)
	case framePing:
		c.handlePing(fh, payload)
	case frameWindowUpdate:
		c.handleWindowUpdate(fh, payload)
	case frameHeaders:
		c.handleHeaders(fh, payload)
	case frameData:
		c.handleData(fh, payload)
	case frameRSTStream:
		c.handleRSTStream(fh, payload)
	case frameGoAway:
		c.draining = true
	case framePriority:
		if fh.length != 5 || fh.streamID == 0 {
			c.failConnection(errCodeFrameSize)
		}
	case frameContinuation:
		c.failConnection(errCodeProtocol)
	default:
		// RFC 9113 §4.1: unknown frame types must be ignored.
	}
}

func (c *h2Conn) handleSettings(fh frameHeader, payload []byte) {
	if fh.streamID != 0 {
		c.failConnection(errCodeProtocol)
		return
	}
	if fh.flags&flagAck != 0 {
		if fh.length != 0 {
			c.failConnection(errCodeFrameSize)
		}
		return
	}
	if fh.length%6 != 0 {
		c.failConnection(errCodeFrameSize)
		return
	}

	var windowDelta int32
	for i := 0; i < len(payload); i += 6 {
		id := binary.BigEndian.Uint16(payload[i : i+2])
		val := binary.BigEndian.Uint32(payload[i+2 : i+6])
		switch id {
		case settingInitialWindowSize:
			if val > 0x7fffffff {
				c.failConnection(errCodeFlowControl)
				return
			}
			windowDelta += int32(val) - c.peerInitWinSize
			c.peerInitWinSize = int32(val)
		case settingMaxFrameSize:
			if val < defaultPeerMaxFrameSize || val > maxAllowedFrameSize {
				c.failConnection(errCodeProtocol)
				return
			}
			c.peerMaxFrameSize = val
		}
	}

	c.outBuf = appendSettingsAck(c.outBuf)

	if windowDelta != 0 {
		for _, st := range c.streams {
			st.sendWin += windowDelta
		}
		if windowDelta > 0 {
			c.drainBlockedStreams()
		}
	}
}

func (c *h2Conn) handlePing(fh frameHeader, payload []byte) {
	if fh.streamID != 0 || fh.length != 8 {
		c.failConnection(errCodeFrameSize)
		return
	}
	if fh.flags&flagAck == 0 {
		c.outBuf = appendPingAck(c.outBuf, payload)
	}
}

func (c *h2Conn) handleWindowUpdate(fh frameHeader, payload []byte) {
	if fh.length != 4 {
		c.failConnection(errCodeFrameSize)
		return
	}
	inc := binary.BigEndian.Uint32(payload) & 0x7fffffff
	if inc == 0 {
		if fh.streamID == 0 {
			c.failConnection(errCodeProtocol)
		} else {
			c.resetStream(fh.streamID, errCodeProtocol)
		}
		return
	}
	if fh.streamID == 0 {
		if int64(c.connSendWin)+int64(inc) > 0x7fffffff {
			c.failConnection(errCodeFlowControl)
			return
		}
		c.connSendWin += int32(inc)
		c.drainBlockedStreams()
		return
	}
	st, ok := c.streams[fh.streamID]
	if !ok {
		return
	}
	if int64(st.sendWin)+int64(inc) > 0x7fffffff {
		c.resetStream(fh.streamID, errCodeFlowControl)
		return
	}
	st.sendWin += int32(inc)
	c.drainBlockedStreams()
}

func (c *h2Conn) handleHeaders(fh frameHeader, payload []byte) {
	if fh.streamID == 0 || fh.streamID%2 == 0 {
		c.failConnection(errCodeProtocol)
		return
	}
	frag, ok := stripPaddingAndPriority(fh.flags, payload)
	if !ok {
		c.failConnection(errCodeProtocol)
		return
	}
	if fh.streamID > c.lastClientStream {
		c.lastClientStream = fh.streamID
	}

	endStream := fh.flags&flagEndStream != 0
	if fh.flags&flagEndHeaders == 0 {
		c.expectContStream = fh.streamID
		c.contEndStream = endStream
		c.contBuf = append(c.contBuf[:0], frag...)
		return
	}
	c.processHeaderBlock(fh.streamID, endStream, frag)
}

func (c *h2Conn) handleContinuation(fh frameHeader, payload []byte) {
	c.contBuf = append(c.contBuf, payload...)
	if fh.flags&flagEndHeaders == 0 {
		return
	}
	streamID := c.expectContStream
	endStream := c.contEndStream
	c.expectContStream = 0
	c.contEndStream = false
	block := c.contBuf
	c.contBuf = c.contBuf[:0]
	c.processHeaderBlock(streamID, endStream, block)
}

func (c *h2Conn) processHeaderBlock(streamID uint32, endStream bool, block []byte) {
	c.hpackFields = c.hpackFields[:0]
	if _, err := c.hpackDec.Write(block); err != nil {
		c.failConnection(errCodeCompression)
		return
	}
	if err := c.hpackDec.Close(); err != nil {
		c.failConnection(errCodeCompression)
		return
	}
	fields := c.hpackFields

	if c.draining {
		c.outBuf = appendRSTStream(c.outBuf, streamID, errCodeRefusedStream)
		return
	}
	if len(c.streams) >= int(serverMaxConcurrentStreams) {
		c.outBuf = appendRSTStream(c.outBuf, streamID, errCodeRefusedStream)
		return
	}

	st := &h2Stream{
		id:      streamID,
		sendWin: c.peerInitWinSize,
	}

	for _, hf := range fields {
		switch hf.Name {
		case ":path":
			st.method = hf.Value
		case ":method":
			st.httpMethod = hf.Value
		case "content-type":
			st.contentTyp = hf.Value
		case "grpc-encoding":
			st.encoding = hf.Value
		case "grpc-timeout":
			if d, ok := parseGRPCTimeout(hf.Value); ok {
				st.timeout = d
				st.hasTimeout = true
			}
		case ":scheme", ":authority", "te", "user-agent", "grpc-accept-encoding":
			// Standard transport headers; also forward non-pseudo headers to metadata below if custom.
		default:
			if strings.HasPrefix(hf.Name, ":") {
				continue
			}
			if st.md == nil {
				st.md = make(metadata.MD)
			}
			val := hf.Value
			if strings.HasSuffix(hf.Name, "-bin") {
				if decoded, decErr := decodeBinaryHeader(val); decErr == nil {
					val = string(decoded)
				}
			}
			st.md.Append(hf.Name, val)
		}
	}

	c.streams[streamID] = st

	if st.httpMethod != "POST" || !isValidGRPCContentType(st.contentTyp) {
		c.sendErrorAndCloseStream(st, status.New(codes.Internal, "invalid HTTP/2 gRPC request headers"))
		return
	}

	if endStream {
		c.dispatchStream(st)
	}
}

func (c *h2Conn) handleData(fh frameHeader, payload []byte) {
	if fh.streamID == 0 {
		c.failConnection(errCodeProtocol)
		return
	}
	// Connection-level flow control accounts for the full frame payload length (including padding).
	if fh.length > 0 {
		c.connRecvConsumed += fh.length
		if c.connRecvConsumed >= serverConnWindowSize/2 {
			c.outBuf = appendWindowUpdate(c.outBuf, 0, c.connRecvConsumed)
			c.connRecvConsumed = 0
		}
	}

	st, ok := c.streams[fh.streamID]
	if !ok || st.dispatched {
		return
	}

	data := payload
	if fh.flags&flagPadded != 0 {
		if len(payload) == 0 {
			c.failConnection(errCodeProtocol)
			return
		}
		padLen := int(payload[0])
		if 1+padLen > len(payload) {
			c.failConnection(errCodeProtocol)
			return
		}
		data = payload[1 : len(payload)-padLen]
	}

	if fh.length > 0 {
		st.recvConsumed += fh.length
		if st.recvConsumed >= serverInitialWindowSize/2 && fh.flags&flagEndStream == 0 {
			c.outBuf = appendWindowUpdate(c.outBuf, st.id, st.recvConsumed)
			st.recvConsumed = 0
		}
	}

	if len(data) > 0 {
		if len(st.reqBuf)+len(data) > c.srv.maxRecvMsgSize+5 {
			c.sendErrorAndCloseStream(st, status.Newf(
				codes.ResourceExhausted,
				"grpc: received message larger than max (%d)",
				c.srv.maxRecvMsgSize,
			))
			return
		}
		st.reqBuf = append(st.reqBuf, data...)
	}

	if fh.flags&flagEndStream != 0 {
		c.dispatchStream(st)
	}
}

func (c *h2Conn) handleRSTStream(fh frameHeader, _ []byte) {
	if fh.streamID == 0 || fh.length != 4 {
		c.failConnection(errCodeFrameSize)
		return
	}
	st, ok := c.streams[fh.streamID]
	if !ok {
		return
	}
	if st.cancel != nil {
		st.cancel()
	}
	delete(c.streams, fh.streamID)
}

func (c *h2Conn) dispatchStream(st *h2Stream) {
	st.dispatched = true

	method, ok := c.srv.lookupMethod(st.method)
	if !ok {
		c.sendErrorAndCloseStream(st, status.Newf(codes.Unimplemented, "unknown method %s", st.method))
		return
	}

	rawReq := st.reqBuf
	st.reqBuf = nil

	msgBytes, err := decodeGRPCMessage(rawReq, st.encoding, c.srv.maxRecvMsgSize)
	if err != nil {
		c.sendErrorAndCloseStream(st, status.Convert(err))
		return
	}

	baseCtx := c.srv.baseCtx
	if len(st.md) > 0 {
		baseCtx = metadata.NewIncomingContext(baseCtx, st.md)
	}
	var ctx context.Context
	var cancel context.CancelFunc
	if st.hasTimeout {
		ctx, cancel = context.WithTimeout(baseCtx, st.timeout)
	} else {
		ctx, cancel = context.WithCancel(baseCtx)
	}
	st.cancel = cancel

	job := rpcJob{
		connID:   c.id,
		streamID: st.id,
		method:   method,
		ctx:      ctx,
		payload:  msgBytes,
	}
	if !c.srv.enqueueJob(job) {
		cancel()
		c.sendErrorAndCloseStream(st, status.New(codes.ResourceExhausted, "server worker queue full"))
	}
}

func (c *h2Conn) onRPCResult(res rpcResult) {
	if res.pooled != nil {
		defer putRespBuf(res.pooled)
	}
	if c.closed {
		return
	}
	st, ok := c.streams[res.streamID]
	if !ok {
		return
	}
	if st.cancel != nil {
		st.cancel()
		st.cancel = nil
	}

	if res.st != nil && res.st.Code() != codes.OK {
		c.sendErrorAndCloseStream(st, res.st)
		return
	}

	c.outBuf = appendResponseHeaders(c.outBuf, st.id)
	c.writeStreamData(st, res.framed)
}

func (c *h2Conn) writeStreamData(st *h2Stream, remaining []byte) {
	for len(remaining) > 0 && c.connSendWin > 0 && st.sendWin > 0 {
		n := len(remaining)
		if uint32(n) > c.peerMaxFrameSize {
			n = int(c.peerMaxFrameSize)
		}
		if int32(n) > c.connSendWin {
			n = int(c.connSendWin)
		}
		if int32(n) > st.sendWin {
			n = int(st.sendWin)
		}
		c.outBuf = appendFrameHeader(c.outBuf, uint32(n), frameData, 0, st.id)
		c.outBuf = append(c.outBuf, remaining[:n]...)
		c.connSendWin -= int32(n)
		st.sendWin -= int32(n)
		remaining = remaining[n:]
	}

	if len(remaining) == 0 {
		st.pendingData = nil
		st.pendingTrailers = false
		st.flowBlocked = false
		c.outBuf = appendSuccessTrailers(c.outBuf, st.id)
		delete(c.streams, st.id)
		return
	}

	// Copy remaining bytes if still backed by a pooled response buffer.
	if len(remaining) > 0 {
		remCopy := make([]byte, len(remaining))
		copy(remCopy, remaining)
		st.pendingData = remCopy
	}
	st.pendingTrailers = true
	if !st.flowBlocked {
		st.flowBlocked = true
		c.blockedStreams = append(c.blockedStreams, st.id)
	}
}

func (c *h2Conn) drainBlockedStreams() {
	if len(c.blockedStreams) == 0 || c.connSendWin <= 0 {
		return
	}
	pending := c.blockedStreams
	c.blockedStreams = c.blockedStreams[:0]
	for i, sid := range pending {
		if c.connSendWin <= 0 {
			c.blockedStreams = append(c.blockedStreams, pending[i:]...)
			break
		}
		st, ok := c.streams[sid]
		if !ok || !st.pendingTrailers {
			continue
		}
		st.flowBlocked = false
		c.writeStreamData(st, st.pendingData)
	}
}

func (c *h2Conn) sendErrorAndCloseStream(st *h2Stream, stErr *status.Status) {
	if st.cancel != nil {
		st.cancel()
		st.cancel = nil
	}
	c.outBuf = appendErrorTrailersOnly(c.outBuf, st.id, stErr, c.peerMaxFrameSize)
	delete(c.streams, st.id)
}

func (c *h2Conn) resetStream(streamID, errCode uint32) {
	if st, ok := c.streams[streamID]; ok {
		if st.cancel != nil {
			st.cancel()
		}
		delete(c.streams, streamID)
	}
	c.outBuf = appendRSTStream(c.outBuf, streamID, errCode)
}

func (c *h2Conn) failConnection(errCode uint32) {
	if c.closed {
		return
	}
	c.outBuf = appendGoAway(c.outBuf, c.lastClientStream, errCode)
	c.flush()
	c.closed = true
	c.srv.reactor.Close(c.id)
}

func (c *h2Conn) flush() {
	if len(c.outBuf) == 0 {
		return
	}
	n, ok := c.srv.reactor.Write(c.id, c.outBuf)
	if !ok || n == 0 {
		return
	}
	if n >= len(c.outBuf) {
		if cap(c.outBuf) > 131072 {
			c.outBuf = nil
		} else {
			c.outBuf = c.outBuf[:0]
		}
		return
	}
	rem := len(c.outBuf) - n
	copy(c.outBuf, c.outBuf[n:])
	c.outBuf = c.outBuf[:rem]
}

func (c *h2Conn) onWriteReady() {
	if c.closed {
		return
	}
	c.flush()
}

func (c *h2Conn) onClose() {
	c.closed = true
	for _, st := range c.streams {
		if st.cancel != nil {
			st.cancel()
		}
	}
	clear(c.streams)
	c.inBuf = nil
	c.outBuf = nil
	c.contBuf = nil
	c.blockedStreams = nil
}

func stripPaddingAndPriority(flags uint8, payload []byte) ([]byte, bool) {
	p := payload
	var padLen int
	if flags&flagPadded != 0 {
		if len(p) == 0 {
			return nil, false
		}
		padLen = int(p[0])
		p = p[1:]
	}
	if flags&flagPriority != 0 {
		if len(p) < 5 {
			return nil, false
		}
		p = p[5:]
	}
	if padLen > len(p) {
		return nil, false
	}
	return p[:len(p)-padLen], true
}

func decodeBinaryHeader(val string) ([]byte, error) {
	if len(val)%4 == 0 {
		if b, err := base64.StdEncoding.DecodeString(val); err == nil {
			return b, nil
		}
	}
	return base64.RawStdEncoding.DecodeString(val)
}
