package h2grpc

import (
	"encoding/base64"
	"strconv"
	"strings"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
)

const hexDigits = "0123456789ABCDEF"

// encodeGRPCMessageHeader implements gRPC percent-encoding for grpc-message
// per the gRPC over HTTP/2 specification (printable ASCII 0x20..0x7E except '%').
func encodeGRPCMessageHeader(msg string) string {
	needsEscape := false
	for i := 0; i < len(msg); i++ {
		c := msg[i]
		if c < 0x20 || c > 0x7e || c == '%' {
			needsEscape = true
			break
		}
	}
	if !needsEscape {
		return msg
	}
	var sb strings.Builder
	sb.Grow(len(msg) + 16)
	for i := 0; i < len(msg); i++ {
		c := msg[i]
		if c < 0x20 || c > 0x7e || c == '%' {
			sb.WriteByte('%')
			sb.WriteByte(hexDigits[c>>4])
			sb.WriteByte(hexDigits[c&0x0f])
		} else {
			sb.WriteByte(c)
		}
	}
	return sb.String()
}

func appendResponseHeaders(dst []byte, streamID uint32) []byte {
	dst = appendFrameHeader(dst, uint32(len(staticOKHeadersBlock)), frameHeaders, flagEndHeaders, streamID)
	return append(dst, staticOKHeadersBlock...)
}

func appendSuccessTrailers(dst []byte, streamID uint32) []byte {
	dst = appendFrameHeader(
		dst,
		uint32(len(staticOKTrailersBlock)),
		frameHeaders,
		flagEndHeaders|flagEndStream,
		streamID,
	)
	return append(dst, staticOKTrailersBlock...)
}

// appendHeaderBlockFrames emits a HEADERS frame followed by CONTINUATION frames
// if block exceeds maxFrameSize.
func appendHeaderBlockFrames(dst []byte, streamID uint32, endStream bool, block []byte, maxFrameSize uint32) []byte {
	if maxFrameSize == 0 {
		maxFrameSize = defaultPeerMaxFrameSize
	}
	first := true
	for len(block) > 0 || first {
		n := len(block)
		if uint32(n) > maxFrameSize {
			n = int(maxFrameSize)
		}
		chunk := block[:n]
		block = block[n:]

		var flags uint8
		if first && endStream {
			flags |= flagEndStream
		}
		if len(block) == 0 {
			flags |= flagEndHeaders
		}
		typ := frameHeaders
		if !first {
			typ = frameContinuation
		}
		dst = appendFrameHeader(dst, uint32(len(chunk)), typ, flags, streamID)
		dst = append(dst, chunk...)
		first = false
	}
	return dst
}

// appendErrorTrailersOnly emits a Trailers-Only HTTP/2 HEADERS response for a gRPC error.
func appendErrorTrailersOnly(dst []byte, streamID uint32, st *status.Status, maxFrameSize uint32) []byte {
	if st == nil {
		st = status.New(codes.Internal, "internal error")
	}
	block := make([]byte, 0, len(staticOKHeadersBlock)+64+len(st.Message()))
	block = append(block, staticOKHeadersBlock...)
	block = appendHPACKLiteral(block, "grpc-status", strconv.Itoa(int(st.Code())))
	if msg := st.Message(); msg != "" {
		block = appendHPACKLiteral(block, "grpc-message", encodeGRPCMessageHeader(msg))
	}
	if p := st.Proto(); p != nil && len(p.Details) > 0 {
		if raw, err := proto.Marshal(p); err == nil {
			block = appendHPACKLiteral(block, "grpc-status-details-bin", base64.RawStdEncoding.EncodeToString(raw))
		}
	}
	return appendHeaderBlockFrames(dst, streamID, true, block, maxFrameSize)
}
