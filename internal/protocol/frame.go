package protocol

import (
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	"io"
)

const (
	MsgHello      byte = 1
	MsgJoin       byte = 2
	MsgPing       byte = 3
	MsgPong       byte = 4
	MsgChunk      byte = 5
	MsgChunkAck   byte = 6
	MsgFileMeta   byte = 7
	MsgFileDone   byte = 8
	MsgFileResume byte = 9
	MsgError      byte = 255

	MaxPayloadBytes  = 4 * 1024 * 1024 // 4 MB guard against corrupt frames
	DefaultChunkSize = 512 * 1024      // 512 KiB per chunk
)

type Frame struct {
	Type    byte
	Payload []byte
}

type FileMeta struct {
	Name string `json:"name"`
	Size int64  `json:"size"`
}

type ChunkAck struct {
	Index  uint64 `json:"index"`
	Offset int64  `json:"offset"`
	OK     bool   `json:"ok"`
	Err    string `json:"err,omitempty"`
}

type FileDone struct {
	TotalChunks uint64 `json:"total_chunks"`
	TotalBytes  int64  `json:"total_bytes"`
}

type FileResume struct {
	ResumeOffset int64  `json:"resume_offset"`
	ResumeChunk  uint64 `json:"resume_chunk"`
}

// Chunk wire payload layout:
// [8 bytes: Index uint64][8 bytes: Offset int64][32 bytes: SHA256][N bytes: Data]
const chunkHeaderSize = 16 + 32

func EncodeChunkPayload(index uint64, offset int64, sum [32]byte, data []byte) ([]byte, error) {
	if chunkHeaderSize+len(data) > MaxPayloadBytes {
		return nil, fmt.Errorf("chunk too large: %d bytes", len(data))
	}
	buf := make([]byte, chunkHeaderSize+len(data))
	binary.BigEndian.PutUint64(buf[0:8], index)
	binary.BigEndian.PutUint64(buf[8:16], uint64(offset))
	copy(buf[16:48], sum[:])
	copy(buf[chunkHeaderSize:], data)
	return buf, nil
}

func DecodeChunkPayload(payload []byte) (index uint64, offset int64, sum [32]byte, data []byte, err error) {
	if len(payload) < chunkHeaderSize {
		return 0, 0, sum, nil, fmt.Errorf("short chunk payload: %d bytes", len(payload))
	}
	index = binary.BigEndian.Uint64(payload[0:8])
	offset = int64(binary.BigEndian.Uint64(payload[8:16]))
	copy(sum[:], payload[16:48])
	data = payload[chunkHeaderSize:]
	return index, offset, sum, data, nil
}

func EncodeJSONFrame(msgType byte, v any) (Frame, error) {
	b, err := json.Marshal(v)
	if err != nil {
		return Frame{}, err
	}
	if len(b) > MaxPayloadBytes {
		return Frame{}, fmt.Errorf("encoded payload exceeds MaxPayloadBytes: %d", len(b))
	}
	return Frame{Type: msgType, Payload: b}, nil
}

func DecodeJSONFrame[T any](f Frame) (T, error) {
	var out T
	if err := json.Unmarshal(f.Payload, &out); err != nil {
		return out, err
	}
	return out, nil
}

func WriteFrame(w io.Writer, f Frame) error {
	if len(f.Payload) > MaxPayloadBytes {
		return fmt.Errorf("payload too large: %d", len(f.Payload))
	}

	var header [5]byte
	header[0] = f.Type
	binary.BigEndian.PutUint32(header[1:5], uint32(len(f.Payload)))

	if _, err := w.Write(header[:]); err != nil {
		return err
	}
	if len(f.Payload) > 0 {
		if _, err := w.Write(f.Payload); err != nil {
			return err
		}
	}
	return nil
}

func ReadFrame(r io.Reader) (Frame, error) {
	var header [5]byte
	if _, err := io.ReadFull(r, header[:]); err != nil {
		if errors.Is(err, io.EOF) {
			return Frame{}, io.EOF
		}
		return Frame{}, err
	}

	length := binary.BigEndian.Uint32(header[1:5])
	if length > MaxPayloadBytes {
		return Frame{}, fmt.Errorf("invalid frame length: %d", length)
	}

	payload := make([]byte, length)
	if length > 0 {
		if _, err := io.ReadFull(r, payload); err != nil {
			return Frame{}, err
		}
	}

	return Frame{
		Type:    header[0],
		Payload: payload,
	}, nil
}