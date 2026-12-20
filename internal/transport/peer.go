package transport

import (
	"context"
	"crypto/sha256"
	"encoding/json"
	"fmt"
	"io"
	"net"
	"os"
	"path/filepath"
	"sync"
	"time"

	"churro/internal/protocol"
)

type ProgressFunc func(transferred, total int64)

type PeerConn struct {
	Conn net.Conn
	wmu  sync.Mutex
}

func DialRelay(ctx context.Context, relayAddr string, timeout time.Duration) (*PeerConn, error) {
	var d net.Dialer
	if timeout > 0 {
		d.Timeout = timeout
	}
	conn, err := d.DialContext(ctx, "tcp", relayAddr)
	if err != nil {
		return nil, err
	}
	return &PeerConn{Conn: conn}, nil
}

func (p *PeerConn) WriteFrame(f protocol.Frame) error {
	p.wmu.Lock()
	defer p.wmu.Unlock()
	return protocol.WriteFrame(p.Conn, f)
}

func (p *PeerConn) ReadFrame() (protocol.Frame, error) {
	return protocol.ReadFrame(p.Conn)
}

func (p *PeerConn) Close() error {
	return p.Conn.Close()
}

func (p *PeerConn) MeasureRTT(maxRTT time.Duration, probeTimeout time.Duration) (time.Duration, error) {
	if probeTimeout > 0 {
		_ = p.Conn.SetDeadline(time.Now().Add(probeTimeout))
		defer p.Conn.SetDeadline(time.Time{})
	}

	start := time.Now()
	if err := p.WriteFrame(protocol.Frame{
		Type:    protocol.MsgPing,
		Payload: []byte("rtt"),
	}); err != nil {
		return 0, fmt.Errorf("send ping: %w", err)
	}

	for {
		f, err := p.ReadFrame()
		if err != nil {
			return 0, fmt.Errorf("read pong: %w", err)
		}
		switch f.Type {
		case protocol.MsgPong:
			rtt := time.Since(start)
			if maxRTT > 0 && rtt > maxRTT {
				return rtt, fmt.Errorf("rtt %s exceeds max-rtt %s", rtt.Round(time.Millisecond), maxRTT.Round(time.Millisecond))
			}
			return rtt, nil
		case protocol.MsgPing:
			_ = p.WriteFrame(protocol.Frame{
				Type:    protocol.MsgPong,
				Payload: f.Payload,
			})
		}
	}
}

func (p *PeerConn) StartKeepalive(ctx context.Context, interval time.Duration, onErr func(error)) {
	if interval <= 0 {
		interval = 20 * time.Second
	}
	ticker := time.NewTicker(interval)
	defer ticker.Stop()

	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			if err := p.WriteFrame(protocol.Frame{
				Type:    protocol.MsgPing,
				Payload: []byte("keepalive"),
			}); err != nil {
				if onErr != nil {
					onErr(err)
				}
				return
			}
		}
	}
}

func (p *PeerConn) SendFile(ctx context.Context, filePath string, chunkSize int) error {
	return p.SendFileWithProgress(ctx, filePath, chunkSize, nil)
}

func (p *PeerConn) SendFileWithProgress(ctx context.Context, filePath string, chunkSize int, onProgress ProgressFunc) error {
	if chunkSize <= 0 {
		chunkSize = protocol.DefaultChunkSize
	}

	f, err := os.Open(filePath)
	if err != nil {
		return fmt.Errorf("open file: %w", err)
	}
	defer f.Close()

	info, err := f.Stat()
	if err != nil {
		return fmt.Errorf("stat file: %w", err)
	}
	if info.IsDir() {
		return fmt.Errorf("%q is a directory", filePath)
	}

	metaFrame, err := protocol.EncodeJSONFrame(protocol.MsgFileMeta, protocol.FileMeta{
		Name: filepath.Base(filePath),
		Size: info.Size(),
	})
	if err != nil {
		return fmt.Errorf("encode file meta: %w", err)
	}
	if err := p.WriteFrame(metaFrame); err != nil {
		return fmt.Errorf("send file meta: %w", err)
	}

	resume, err := p.waitFileResume()
	if err != nil {
		return err
	}

	if resume.ResumeOffset > 0 {
		if _, err := f.Seek(resume.ResumeOffset, io.SeekStart); err != nil {
			return fmt.Errorf("seek to resume offset %d: %w", resume.ResumeOffset, err)
		}
	}

	buf := make([]byte, chunkSize)
	index := resume.ResumeChunk
	offset := resume.ResumeOffset

	if onProgress != nil {
		onProgress(offset, info.Size())
	}

	for offset < info.Size() {
		if err := ctx.Err(); err != nil {
			return err
		}

		n, readErr := f.Read(buf)
		if n > 0 {
			data := buf[:n]
			sum := sha256.Sum256(data)
			payload, err := protocol.EncodeChunkPayload(index, offset, sum, data)
			if err != nil {
				return err
			}
			if err := p.WriteFrame(protocol.Frame{
				Type:    protocol.MsgChunk,
				Payload: payload,
			}); err != nil {
				return fmt.Errorf("send chunk %d: %w", index, err)
			}

			ack, err := p.waitChunkAck(index)
			if err != nil {
				return err
			}
			if !ack.OK {
				return fmt.Errorf("receiver rejected chunk %d: %s", index, ack.Err)
			}

			offset += int64(n)
			index++

			if onProgress != nil {
				onProgress(offset, info.Size())
			}
		}

		if readErr == io.EOF {
			break
		}
		if readErr != nil {
			return fmt.Errorf("read file at offset %d: %w", offset, readErr)
		}
	}

	doneFrame, err := protocol.EncodeJSONFrame(protocol.MsgFileDone, protocol.FileDone{
		TotalChunks: index,
		TotalBytes:  offset,
	})
	if err != nil {
		return fmt.Errorf("encode file done: %w", err)
	}
	if err := p.WriteFrame(doneFrame); err != nil {
		return fmt.Errorf("send file done: %w", err)
	}
	return nil
}

func (p *PeerConn) waitFileResume() (protocol.FileResume, error) {
	for {
		f, err := p.ReadFrame()
		if err != nil {
			return protocol.FileResume{}, fmt.Errorf("read file resume: %w", err)
		}
		switch f.Type {
		case protocol.MsgPing:
			_ = p.WriteFrame(protocol.Frame{Type: protocol.MsgPong, Payload: f.Payload})
		case protocol.MsgPong:
		case protocol.MsgFileResume:
			return protocol.DecodeJSONFrame[protocol.FileResume](f)
		case protocol.MsgError:
			return protocol.FileResume{}, fmt.Errorf("remote error: %s", string(f.Payload))
		default:
			return protocol.FileResume{}, fmt.Errorf("unexpected frame type %d while waiting for resume info", f.Type)
		}
	}
}

func (p *PeerConn) waitChunkAck(expectedIndex uint64) (protocol.ChunkAck, error) {
	for {
		f, err := p.ReadFrame()
		if err != nil {
			return protocol.ChunkAck{}, fmt.Errorf("read chunk ack %d: %w", expectedIndex, err)
		}
		switch f.Type {
		case protocol.MsgPing:
			_ = p.WriteFrame(protocol.Frame{Type: protocol.MsgPong, Payload: f.Payload})
		case protocol.MsgPong:
			// Ignore keepalive/RTT pongs during transfer.
		case protocol.MsgChunkAck:
			ack, err := protocol.DecodeJSONFrame[protocol.ChunkAck](f)
			if err != nil {
				return protocol.ChunkAck{}, fmt.Errorf("decode chunk ack: %w", err)
			}
			if ack.Index != expectedIndex {
				return protocol.ChunkAck{}, fmt.Errorf("unexpected ack index %d, want %d", ack.Index, expectedIndex)
			}
			return ack, nil
		case protocol.MsgError:
			return protocol.ChunkAck{}, fmt.Errorf("remote error: %s", string(f.Payload))
		default:
			return protocol.ChunkAck{}, fmt.Errorf("unexpected frame type %d while waiting for ack %d", f.Type, expectedIndex)
		}
	}
}

func (p *PeerConn) ReceiveFile(ctx context.Context, outDir string) (string, error) {
	return p.ReceiveFileWithProgress(ctx, outDir, nil)
}

func (p *PeerConn) ReceiveFileWithProgress(ctx context.Context, outDir string, onProgress ProgressFunc) (string, error) {
	var meta protocol.FileMeta

	for {
		if err := ctx.Err(); err != nil {
			return "", err
		}
		f, err := p.ReadFrame()
		if err != nil {
			return "", fmt.Errorf("read file meta: %w", err)
		}
		if f.Type == protocol.MsgPing {
			_ = p.WriteFrame(protocol.Frame{Type: protocol.MsgPong, Payload: f.Payload})
			continue
		}
		if f.Type == protocol.MsgPong {
			continue
		}
		if f.Type != protocol.MsgFileMeta {
			return "", fmt.Errorf("expected MsgFileMeta (%d), got %d", protocol.MsgFileMeta, f.Type)
		}
		if err := json.Unmarshal(f.Payload, &meta); err != nil {
			return "", fmt.Errorf("decode file meta: %w", err)
		}
		break
	}

	safeName := filepath.Base(meta.Name)
	if safeName == "." || safeName == string(filepath.Separator) || safeName == "" {
		return "", fmt.Errorf("invalid filename %q", meta.Name)
	}
	if err := os.MkdirAll(outDir, 0o755); err != nil {
		return "", fmt.Errorf("create output directory: %w", err)
	}

	outPath := filepath.Join(outDir, safeName)
	partPath := outPath + ".part"

	partFile, err := os.OpenFile(partPath, os.O_CREATE|os.O_RDWR, 0o644)
	if err != nil {
		return "", fmt.Errorf("open part file: %w", err)
	}
	defer func() {
		if partFile != nil {
			_ = partFile.Close()
		}
	}()

	partInfo, err := partFile.Stat()
	if err != nil {
		return "", fmt.Errorf("stat part file: %w", err)
	}

	chunkSize := int64(protocol.DefaultChunkSize)
	resumeChunks := uint64(partInfo.Size() / chunkSize)
	resumeOffset := int64(resumeChunks) * chunkSize

	resumeFrame, err := protocol.EncodeJSONFrame(protocol.MsgFileResume, protocol.FileResume{
		ResumeOffset: resumeOffset,
		ResumeChunk:  resumeChunks,
	})
	if err != nil {
		return "", fmt.Errorf("encode file resume: %w", err)
	}
	if err := p.WriteFrame(resumeFrame); err != nil {
		return "", fmt.Errorf("send file resume: %w", err)
	}

	written := resumeOffset
	if onProgress != nil {
		onProgress(written, meta.Size)
	}

	for {
		if err := ctx.Err(); err != nil {
			return "", err
		}
		f, err := p.ReadFrame()
		if err != nil {
			return "", fmt.Errorf("read transfer frame: %w", err)
		}

		switch f.Type {
		case protocol.MsgPing:
			_ = p.WriteFrame(protocol.Frame{Type: protocol.MsgPong, Payload: f.Payload})

		case protocol.MsgPong:

		case protocol.MsgChunk:
			idx, offset, sum, data, err := protocol.DecodeChunkPayload(f.Payload)
			if err != nil {
				ackFrame, _ := protocol.EncodeJSONFrame(protocol.MsgChunkAck, protocol.ChunkAck{
					OK:  false,
					Err: err.Error(),
				})
				_ = p.WriteFrame(ackFrame)
				return "", err
			}

			actualSum := sha256.Sum256(data)
			if actualSum != sum {
				ackFrame, _ := protocol.EncodeJSONFrame(protocol.MsgChunkAck, protocol.ChunkAck{
					Index:  idx,
					Offset: offset,
					OK:     false,
					Err:    "sha256 checksum mismatch",
				})
				_ = p.WriteFrame(ackFrame)
				return "", fmt.Errorf("chunk %d checksum mismatch", idx)
			}

			if _, wErr := partFile.WriteAt(data, offset); wErr != nil {
				ackFrame, _ := protocol.EncodeJSONFrame(protocol.MsgChunkAck, protocol.ChunkAck{
					Index:  idx,
					Offset: offset,
					OK:     false,
					Err:    wErr.Error(),
				})
				_ = p.WriteFrame(ackFrame)
				return "", fmt.Errorf("write chunk %d at offset %d: %w", idx, offset, wErr)
			}

			if end := offset + int64(len(data)); end > written {
				written = end
			}
			if onProgress != nil {
				onProgress(written, meta.Size)
			}

			ackFrame, err := protocol.EncodeJSONFrame(protocol.MsgChunkAck, protocol.ChunkAck{
				Index:  idx,
				Offset: offset,
				OK:     true,
			})
			if err != nil {
				return "", fmt.Errorf("encode chunk ack: %w", err)
			}
			if err := p.WriteFrame(ackFrame); err != nil {
				return "", fmt.Errorf("send chunk ack %d: %w", idx, err)
			}

		case protocol.MsgFileDone:
			done, err := protocol.DecodeJSONFrame[protocol.FileDone](f)
			if err != nil {
				return "", fmt.Errorf("decode file done: %w", err)
			}
			if done.TotalBytes != meta.Size {
				return "", fmt.Errorf("size mismatch: got %d bytes, expected %d", done.TotalBytes, meta.Size)
			}
			if err := partFile.Sync(); err != nil {
				return "", fmt.Errorf("sync part file: %w", err)
			}
			if err := partFile.Close(); err != nil {
				return "", fmt.Errorf("close part file: %w", err)
			}
			partFile = nil

			if err := os.Rename(partPath, outPath); err != nil {
				return "", fmt.Errorf("rename part file to final destination: %w", err)
			}
			return outPath, nil

		case protocol.MsgError:
			return "", fmt.Errorf("remote error: %s", string(f.Payload))

		default:
			return "", fmt.Errorf("unexpected frame type %d during transfer", f.Type)
		}
	}
}
