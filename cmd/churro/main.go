package main

import (
	"context"
	"flag"
	"fmt"
	"io"
	"os"
	"os/signal"
	"syscall"
	"time"

	"churro/internal/protocol"
	"churro/internal/transport"
)

func main() {
	if len(os.Args) < 2 {
		usage()
		os.Exit(2)
	}

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	switch os.Args[1] {
	case "send":
		sendCmd := flag.NewFlagSet("send", flag.ExitOnError)
		relayAddr := sendCmd.String("relay", "127.0.0.1:9009", "relay server host:port")
		code := sendCmd.String("code", "7-crimson-churro", "session code")
		maxRTT := sendCmd.Duration("max-rtt", 250*time.Millisecond, "max round-trip time (0 to disable)")
		keepalive := sendCmd.Duration("keepalive", 20*time.Second, "keepalive ping interval")
		sendCmd.Parse(os.Args[2:])

		if sendCmd.NArg() < 1 {
			fmt.Fprintln(os.Stderr, "usage: churro send [flags] <file>")
			os.Exit(2)
		}
		if err := runSend(ctx, *relayAddr, *code, sendCmd.Arg(0), *maxRTT, *keepalive); err != nil {
			fmt.Fprintf(os.Stderr, "send error: %v\n", err)
			os.Exit(1)
		}

	case "get":
		getCmd := flag.NewFlagSet("get", flag.ExitOnError)
		relayAddr := getCmd.String("relay", "127.0.0.1:9009", "relay server host:port")
		maxRTT := getCmd.Duration("max-rtt", 250*time.Millisecond, "max round-trip time (0 to disable)")
		keepalive := getCmd.Duration("keepalive", 20*time.Second, "keepalive ping interval")
		getCmd.Parse(os.Args[2:])

		if getCmd.NArg() < 1 {
			fmt.Fprintln(os.Stderr, "usage: churro get [flags] <code>")
			os.Exit(2)
		}
		if err := runGet(ctx, *relayAddr, getCmd.Arg(0), *maxRTT, *keepalive); err != nil {
			fmt.Fprintf(os.Stderr, "get error: %v\n", err)
			os.Exit(1)
		}

	default:
		usage()
		os.Exit(2)
	}
}

func runSend(ctx context.Context, relayAddr, code, filePath string, maxRTT, keepalive time.Duration) error {
	peer, err := transport.DialRelay(ctx, relayAddr, 10*time.Second)
	if err != nil {
		return fmt.Errorf("dial relay: %w", err)
	}
	defer peer.Close()

	// Close socket on Ctrl+C / context cancel so blocked ReadFrame calls unblock immediately.
	go func() {
		<-ctx.Done()
		_ = peer.Close()
	}()

	if err := peer.WriteFrame(protocol.Frame{
		Type:    protocol.MsgHello,
		Payload: []byte(code),
	}); err != nil {
		return fmt.Errorf("send hello: %w", err)
	}

	fmt.Printf("waiting on code %q via %s (file: %s)\n", code, relayAddr, filePath)

	go peer.StartKeepalive(ctx, keepalive, func(err error) {
		fmt.Fprintf(os.Stderr, "keepalive write failed: %v\n", err)
	})

	// Receiver joins by sending MsgPing (our RTT probe) or another frame once bridged.
	for {
		f, err := peer.ReadFrame()
		if err != nil {
			if ctx.Err() != nil {
				return nil
			}
			if err == io.EOF {
				return fmt.Errorf("relay closed connection")
			}
			return fmt.Errorf("read frame: %w", err)
		}

		switch f.Type {
		case protocol.MsgPing:
			_ = peer.WriteFrame(protocol.Frame{
				Type:    protocol.MsgPong,
				Payload: f.Payload,
			})
		case protocol.MsgPong:
			fmt.Printf("peer active (pong received)\n")
		case protocol.MsgError:
			return fmt.Errorf("relay error: %s", string(f.Payload))
		}
	}
}

func runGet(ctx context.Context, relayAddr, code string, maxRTT, keepalive time.Duration) error {
	peer, err := transport.DialRelay(ctx, relayAddr, 10*time.Second)
	if err != nil {
		return fmt.Errorf("dial relay: %w", err)
	}
	defer peer.Close()

	go func() {
		<-ctx.Done()
		_ = peer.Close()
	}()

	if err := peer.WriteFrame(protocol.Frame{
		Type:    protocol.MsgJoin,
		Payload: []byte(code),
	}); err != nil {
		return fmt.Errorf("send join: %w", err)
	}

	rtt, err := peer.MeasureRTT(maxRTT, 10*time.Second)
	if err != nil {
		return fmt.Errorf("rtt check failed: %w", err)
	}
	fmt.Printf("connected on code %q (rtt=%s, max-rtt=%s)\n", code, rtt.Round(time.Millisecond), maxRTT)

	go peer.StartKeepalive(ctx, keepalive, func(err error) {
		fmt.Fprintf(os.Stderr, "keepalive write failed: %v\n", err)
	})

	for {
		f, err := peer.ReadFrame()
		if err != nil {
			if ctx.Err() != nil {
				return nil
			}
			if err == io.EOF {
				return fmt.Errorf("peer disconnected")
			}
			return fmt.Errorf("read frame: %w", err)
		}

		switch f.Type {
		case protocol.MsgPing:
			_ = peer.WriteFrame(protocol.Frame{
				Type:    protocol.MsgPong,
				Payload: f.Payload,
			})
		case protocol.MsgPong:
			// Keepalive pong received; connection is warm.
		case protocol.MsgError:
			return fmt.Errorf("relay error: %s", string(f.Payload))
		}
	}
}

func usage() {
	fmt.Fprintln(os.Stderr, "usage: churro <send|get> [flags] <arg>")
}