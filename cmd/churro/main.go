package main

import (
	"context"
	"flag"
	"fmt"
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
	_ = maxRTT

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

	// Wait until receiver joins and sends its RTT probe (MsgPing).
	for {
		if err := ctx.Err(); err != nil {
			return err
		}
		f, err := peer.ReadFrame()
		if err != nil {
			if ctx.Err() != nil {
				return nil
			}
			return fmt.Errorf("read frame while waiting for peer: %w", err)
		}

		switch f.Type {
		case protocol.MsgPing:
			_ = peer.WriteFrame(protocol.Frame{
				Type:    protocol.MsgPong,
				Payload: f.Payload,
			})
			fmt.Printf("peer paired, sending %s...\n", filePath)
			if err := peer.SendFile(ctx, filePath, protocol.DefaultChunkSize); err != nil {
				return fmt.Errorf("send file: %w", err)
			}
			fmt.Printf("transfer complete: %s\n", filePath)
			return nil

		case protocol.MsgPong:
			// Keepalive pong while waiting for peer.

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

	savedPath, err := peer.ReceiveFile(ctx, ".")
	if err != nil {
		return fmt.Errorf("receive file: %w", err)
	}
	fmt.Printf("saved file to %s\n", savedPath)
	return nil
}

func usage() {
	fmt.Fprintln(os.Stderr, "usage: churro <send|get> [flags] <arg>")
}