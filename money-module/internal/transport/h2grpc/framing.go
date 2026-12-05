package h2grpc

import (
	"bytes"
	"compress/gzip"
	"encoding/binary"
	"io"
	"strconv"
	"strings"
	"time"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

// HTTP/2 constants (RFC 9113).
const (
	clientPreface = "PRI * HTTP/2.0\r\n\r\nSM\r\n\r\n"

	frameHeaderLen = 9

	frameData         uint8 = 0x0
	frameHeaders      uint8 = 0x1
	framePriority     uint8 = 0x2
	frameRSTStream    uint8 = 0x3
	frameSettings     uint8 = 0x4
	framePushPromise  uint8 = 0x5
	framePing         uint8 = 0x6
	frameGoAway       uint8 = 0x7
	frameWindowUpdate uint8 = 0x8
	frameContinuation uint8 = 0x9

	flagEndStream  uint8 = 0x1
	flagAck        uint8 = 0x1
	flagEndHeaders uint8 = 0x4
	flagPadded     uint8 = 0x8
	flagPriority   uint8 = 0x20

	settingHeaderTableSize      uint16 = 0x1
	settingEnablePush           uint16 = 0x2
	settingMaxConcurrentStreams uint16 = 0x3
	settingInitialWindowSize    uint16 = 0x4
	settingMaxFrameSize         uint16 = 0x5
	settingMaxHeaderListSize    uint16 = 0x6

	errCodeNoError          uint32 = 0x0
	errCodeProtocol         uint32 = 0x1
	errCodeInternal         uint32 = 0x2
	errCodeFlowControl      uint32 = 0x3
	errCodeFrameSize        uint32 = 0x6
	errCodeRefusedStream    uint32 = 0x7
	errCodeCancel           uint32 = 0x8
	errCodeCompression      uint32 = 0x9
	errCodeEnhanceYourCalm  uint32 = 0xb

	defaultPeerMaxFrameSize  uint32 = 16384
	defaultInitialWindowSize int32  = 65535
	maxAllowedFrameSize      uint32 = (1 << 24) - 1

	serverMaxConcurrentStreams uint32 = 16384
	serverInitialWindowSize    uint32 = 2 << 20  // 2 MiB per stream
	serverConnWindowSize       uint32 = 32 << 20 // 32 MiB per connection
	serverMaxFrameSize         uint32 = 65536
)

type frameHeader struct {
	length   uint32
	typ      uint8
	flags    uint8
	streamID uint32
}

func parseFrameHeader(b []byte) frameHeader {
	return frameHeader{
		length:   uint32(b[0])<<16 | uint32(b[1])<<8 | uint32(b[2]),
		typ:      b[3],
		flags:    b[4],
		streamID: binary.BigEndian.Uint32(b[5:9]) & 0x7fffffff,
	}
}

func appendFrameHeader(dst []byte, length uint32, typ, flags uint8, streamID uint32) []byte {
	return append(dst,
		byte(length>>16),
		byte(length>>8),
		byte(length),
		typ,
		flags,
		byte((streamID>>24)&0x7f),
		byte(streamID>>16),
		byte(streamID>>8),
		byte(streamID),
	)
}

func appendSettingsFrame(dst []byte, settings [][2]uint32) []byte {
	dst = appendFrameHeader(dst, uint32(len(settings)*6), frameSettings, 0, 0)
	for _, kv := range settings {
		id := uint16(kv[0])
		val := kv[1]
		dst = append(dst,
			byte(id>>8), byte(id),
			byte(val>>24), byte(val>>16), byte(val>>8), byte(val),
		)
	}
	return dst
}

func appendSettingsAck(dst []byte) []byte {
	return appendFrameHeader(dst, 0, frameSettings, flagAck, 0)
}

func appendPingAck(dst []byte, payload []byte) []byte {
	dst = appendFrameHeader(dst, 8, framePing, flagAck, 0)
	return append(dst, payload[:8]...)
}

func appendWindowUpdate(dst []byte, streamID, increment uint32) []byte {
	dst = appendFrameHeader(dst, 4, frameWindowUpdate, 0, streamID)
	inc := increment & 0x7fffffff
	return append(dst, byte(inc>>24), byte(inc>>16), byte(inc>>8), byte(inc))
}

func appendRSTStream(dst []byte, streamID, errCode uint32) []byte {
	dst = appendFrameHeader(dst, 4, frameRSTStream, 0, streamID)
	return append(dst, byte(errCode>>24), byte(errCode>>16), byte(errCode>>8), byte(errCode))
}

func appendGoAway(dst []byte, lastStreamID, errCode uint32) []byte {
	dst = appendFrameHeader(dst, 8, frameGoAway, 0, 0)
	last := lastStreamID & 0x7fffffff
	return append(dst,
		byte(last>>24), byte(last>>16), byte(last>>8), byte(last),
		byte(errCode>>24), byte(errCode>>16), byte(errCode>>8), byte(errCode),
	)
}

// Stateless HPACK helpers (RFC 7541).
// Every response header uses static-table indexing or literal-without-indexing
// (0x00 prefix), so outbound encoding never mutates the dynamic table and
// allocates zero heap objects on the happy path.

var (
	// :status: 200 (static index 8 = 0x88) + content-type: application/grpc
	// (literal without indexing, static name index 31 = 0x0f 0x10).
	staticOKHeadersBlock = func() []byte {
		b := []byte{0x88, 0x0f, 0x10}
		b = appendHPACKString(b, "application/grpc")
		return b
	}()

	// grpc-status: 0 (literal without indexing).
	staticOKTrailersBlock = func() []byte {
		return appendHPACKLiteral(nil, "grpc-status", "0")
	}()
)

func appendHPACKInt(dst []byte, prefixBits uint8, firstByteMask byte, v uint64) []byte {
	maxPrefix := uint64((1 << prefixBits) - 1)
	if v < maxPrefix {
		return append(dst, firstByteMask|byte(v))
	}
	dst = append(dst, firstByteMask|byte(maxPrefix))
	v -= maxPrefix
	for v >= 128 {
		dst = append(dst, byte(v&0x7f)|0x80)
		v >>= 7
	}
	return append(dst, byte(v))
}

func appendHPACKString(dst []byte, s string) []byte {
	dst = appendHPACKInt(dst, 7, 0x00, uint64(len(s)))
	return append(dst, s...)
}

func appendHPACKLiteral(dst []byte, name, value string) []byte {
	dst = append(dst, 0x00) // Literal Header Field without Indexing - New Name
	dst = appendHPACKString(dst, name)
	return appendHPACKString(dst, value)
}

func isValidGRPCContentType(ct string) bool {
	if ct == "application/grpc" {
		return true
	}
	if strings.HasPrefix(ct, "application/grpc+") || strings.HasPrefix(ct, "application/grpc;") {
		return true
	}
	return false
}

// parseGRPCTimeout parses the gRPC grpc-timeout header (e.g. "500m", "10S", "1H").
func parseGRPCTimeout(s string) (time.Duration, bool) {
	if len(s) < 2 {
		return 0, false
	}
	unit := s[len(s)-1]
	val, err := strconv.ParseInt(s[:len(s)-1], 10, 64)
	if err != nil || val < 0 {
		return 0, false
	}
	switch unit {
	case 'H':
		return time.Duration(val) * time.Hour, true
	case 'M':
		return time.Duration(val) * time.Minute, true
	case 'S':
		return time.Duration(val) * time.Second, true
	case 'm':
		return time.Duration(val) * time.Millisecond, true
	case 'u':
		return time.Duration(val) * time.Microsecond, true
	case 'n':
		return time.Duration(val) * time.Nanosecond, true
	default:
		return 0, false
	}
}

// decodeGRPCMessage unpacks a 5-byte gRPC Length-Prefixed-Message frame.
func decodeGRPCMessage(raw []byte, encoding string, maxRecvMsgSize int) ([]byte, error) {
	if len(raw) < 5 {
		return nil, status.Error(codes.Internal, "malformed gRPC message: fewer than 5 bytes")
	}
	compressed := raw[0]
	msgLen := int(binary.BigEndian.Uint32(raw[1:5]))
	if msgLen > maxRecvMsgSize {
		return nil, status.Errorf(
			codes.ResourceExhausted,
			"grpc: received message larger than max (%d vs. %d)",
			msgLen,
			maxRecvMsgSize,
		)
	}
	if len(raw) < 5+msgLen {
		return nil, status.Error(codes.Internal, "malformed gRPC message: truncated payload")
	}
	payload := raw[5 : 5+msgLen]

	switch compressed {
	case 0:
		return payload, nil
	case 1:
		if encoding != "gzip" {
			return nil, status.Errorf(codes.Unimplemented, "unsupported grpc-encoding %q", encoding)
		}
		zr, err := gzip.NewReader(bytes.NewReader(payload))
		if err != nil {
			return nil, status.Errorf(codes.Internal, "gzip decompress failed: %v", err)
		}
		defer zr.Close()
		decompressed, err := io.ReadAll(io.LimitReader(zr, int64(maxRecvMsgSize)+1))
		if err != nil {
			return nil, status.Errorf(codes.Internal, "gzip read failed: %v", err)
		}
		if len(decompressed) > maxRecvMsgSize {
			return nil, status.Errorf(
				codes.ResourceExhausted,
				"grpc: decompressed message larger than max (%d)",
				maxRecvMsgSize,
			)
		}
		return decompressed, nil
	default:
		return nil, status.Errorf(codes.Internal, "invalid gRPC compression flag %d", compressed)
	}
}

func encodeGRPCMessage(payload []byte) []byte {
	out := make([]byte, 5+len(payload))
	out[0] = 0 // uncompressed
	binary.BigEndian.PutUint32(out[1:5], uint32(len(payload)))
	copy(out[5:], payload)
	return out
}
