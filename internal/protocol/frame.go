package protocol

import (
	"encoding/binary"
	"errors"
	"fmt"
	"io"
)

const (
	MsgHello    byte = 1
	MsgJoin     byte = 2
	MsgPing     byte = 3
	MsgPong     byte = 4
	MsgChunk    byte = 5
	MsgChunkAck byte = 6
	MsgError    byte = 255

	MaxPayloadBytes = 4 * 1024 * 1024 // 4 MB guard against corrupt frames
)

type Frame struct {
	Type    byte
	Payload []byte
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