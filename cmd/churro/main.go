package main

import (
	"context"
	"flag"
	"fmt"
	"os"
	"os/signal"
	"path/filepath"
	"syscall"
	"time"

	"churro/internal/config"
	"churro/internal/protocol"
	"churro/internal/transport"
	"churro/internal/ui"
)

func main() {
	if len(os.Args) < 2 {
		usage()
		os.Exit(0)
	}

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	st := ui.NewStyles()

	switch os.Args[1] {
	case "help", "-h", "--help":
		usage()
		return

	case "send":
		sendCmd := flag.NewFlagSet("send", flag.ExitOnError)
		cfgPath := sendCmd.String("config", "", "path to config.json")
		relayAddr := sendCmd.String("relay", "", "relay server host:port")
		code := sendCmd.String("code", "", "session code (auto-generated if omitted)")
		maxRTT := sendCmd.Duration("max-rtt", 0, "max round-trip time (0 to disable)")
		keepalive := sendCmd.Duration("keepalive", 0, "keepalive ping interval")
		sendCmd.Parse(os.Args[2:])

		cfg, err := config.Load(*cfgPath)
		if err != nil {
			fmt.Fprintln(os.Stderr, st.Error.Render("✗ config error: "+err.Error()))
			os.Exit(1)
		}
		sendCmd.Visit(func(f *flag.Flag) {
			switch f.Name {
			case "relay":
				cfg.Relay = *relayAddr
			case "max-rtt":
				cfg.MaxRTT = *maxRTT
			case "keepalive":
				cfg.Keepalive = *keepalive
			}
		})

		if sendCmd.NArg() < 1 {
			fmt.Fprintln(os.Stderr, st.Error.Render("usage: churro send [flags] <file>"))
			os.Exit(2)
		}

		sessionCode := *code
		if sessionCode == "" {
			sessionCode = generateCode()
		}

		if err := runSend(ctx, cfg.Relay, sessionCode, sendCmd.Arg(0), cfg.MaxRTT, cfg.Keepalive); err != nil {
			fmt.Fprintln(os.Stderr, st.Error.Render("✗ send error: "+err.Error()))
			os.Exit(1)
		}

	case "get":
		getCmd := flag.NewFlagSet("get", flag.ExitOnError)
		cfgPath := getCmd.String("config", "", "path to config.json")
		relayAddr := getCmd.String("relay", "", "relay server host:port")
		outDir := getCmd.String("o", "", "output directory")
		maxRTT := getCmd.Duration("max-rtt", 0, "max round-trip time (0 to disable)")
		keepalive := getCmd.Duration("keepalive", 0, "keepalive ping interval")
		getCmd.Parse(os.Args[2:])

		cfg, err := config.Load(*cfgPath)
		if err != nil {
			fmt.Fprintln(os.Stderr, st.Error.Render("✗ config error: "+err.Error()))
			os.Exit(1)
		}
		getCmd.Visit(func(f *flag.Flag) {
			switch f.Name {
			case "relay":
				cfg.Relay = *relayAddr
			case "o":
				cfg.OutDir = *outDir
			case "max-rtt":
				cfg.MaxRTT = *maxRTT
			case "keepalive":
				cfg.Keepalive = *keepalive
			}
		})

		if getCmd.NArg() < 1 {
			fmt.Fprintln(os.Stderr, st.Error.Render("usage: churro get [flags] <code>"))
			os.Exit(2)
		}
		if err := runGet(ctx, cfg.Relay, getCmd.Arg(0), cfg.OutDir, cfg.MaxRTT, cfg.Keepalive); err != nil {
			fmt.Fprintln(os.Stderr, st.Error.Render("✗ get error: "+err.Error()))
			os.Exit(1)
		}

	default:
		usage()
		os.Exit(2)
	}
}

func runSend(ctx context.Context, relayAddr, code, filePath string, maxRTT, keepalive time.Duration) error {
	_ = maxRTT
	st := ui.NewStyles()

	rows := [][2]string{
		{"Code", code},
		{"Relay", relayAddr},
		{"File", filepath.Base(filePath)},
	}
	if info, err := os.Stat(filePath); err == nil {
		rows = append(rows, [2]string{"Size", ui.HumanBytes(info.Size())})
	}

	fmt.Println(ui.Banner("send file"))
	fmt.Println(ui.Card(rows))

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

	fmt.Println(st.Dim.Render(fmt.Sprintf("waiting for receiver on %s...", code)))

	go peer.StartKeepalive(ctx, keepalive, func(err error) {
		fmt.Fprintln(os.Stderr, st.Error.Render("keepalive write failed: "+err.Error()))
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
			fmt.Println(st.Title.Render("peer paired, sending " + filepath.Base(filePath) + "..."))
			start := time.Now()
			if err := peer.SendFile(ctx, filePath, protocol.DefaultChunkSize); err != nil {
				return fmt.Errorf("send file: %w", err)
			}
			var size int64
			if info, err := os.Stat(filePath); err == nil {
				size = info.Size()
			}
			fmt.Println(ui.SummaryDone("Sent", filepath.Base(filePath), size, time.Since(start)))
			return nil

		case protocol.MsgPong:
			// Keepalive pong while waiting for peer.

		case protocol.MsgError:
			return fmt.Errorf("relay error: %s", string(f.Payload))
		}
	}
}

func runGet(ctx context.Context, relayAddr, code, outDir string, maxRTT, keepalive time.Duration) error {
	st := ui.NewStyles()

	fmt.Println(ui.Banner("receive file"))
	fmt.Println(ui.Card([][2]string{
		{"Code", code},
		{"Relay", relayAddr},
		{"Output", outDir},
	}))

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
	fmt.Println(st.Dim.Render(fmt.Sprintf("connected (rtt=%s, max-rtt=%s)", rtt.Round(time.Millisecond), maxRTT)))

	go peer.StartKeepalive(ctx, keepalive, func(err error) {
		fmt.Fprintln(os.Stderr, st.Error.Render("keepalive write failed: "+err.Error()))
	})

	start := time.Now()
	savedPath, err := peer.ReceiveFile(ctx, outDir)
	if err != nil {
		return fmt.Errorf("receive file: %w", err)
	}
	var size int64
	if info, err := os.Stat(savedPath); err == nil {
		size = info.Size()
	}
	fmt.Println(ui.SummaryDone("Received", savedPath, size, time.Since(start)))
	return nil
}

func usage() {
	st := ui.NewStyles()

	fmt.Println(ui.Banner("cross-platform file transfer"))
	fmt.Println()
	fmt.Println(st.Title.Render("Quick start"))
	fmt.Println(ui.Card([][2]string{
		{"Send", "churro send <file>"},
		{"Receive", "churro get <code>"},
	}))
	fmt.Println()
	fmt.Println(st.Title.Render("Common flags"))
	fmt.Println("  " + st.Value.Render("-relay <host:port>") + "  " + st.Dim.Render("override default relay address"))
	fmt.Println("  " + st.Value.Render("-code <code>") + "        " + st.Dim.Render("use a custom pairing code (send)"))
	fmt.Println("  " + st.Value.Render("-o <dir>") + "            " + st.Dim.Render("output folder (get)"))
	fmt.Println("  " + st.Value.Render("-config <path>") + "      " + st.Dim.Render("path to custom config.json"))
	fmt.Println("  " + st.Value.Render("-max-rtt <dur>") + "      " + st.Dim.Render("max round-trip time (0 disables)"))
	fmt.Println("  " + st.Value.Render("-keepalive <dur>") + "    " + st.Dim.Render("keepalive ping interval"))
	fmt.Println()
	if cfgPath := config.DefaultPath(); cfgPath != "" {
		fmt.Println(st.Dim.Render("Config file: " + cfgPath))
	}
}