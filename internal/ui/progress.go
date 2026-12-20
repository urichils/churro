package ui

import (
	"fmt"
	"io"
	"os"
	"strings"
	"time"

	"github.com/charmbracelet/lipgloss"
)

const ProgressThresholdBytes int64 = 1 << 20 // 1 MiB

type ProgressBar struct {
	out       io.Writer
	total     int64
	width     int
	lastDraw  time.Time
	enabled   bool
	filledSty lipgloss.Style
	emptySty  lipgloss.Style
	dimSty    lipgloss.Style
}

func NewProgressBar(out io.Writer, total int64) *ProgressBar {
	noColor := os.Getenv("NO_COLOR") != ""
	filled := lipgloss.NewStyle().Foreground(Cinnamon)
	empty := lipgloss.NewStyle().Foreground(Muted)
	dim := lipgloss.NewStyle().Foreground(Muted)
	if noColor {
		filled = lipgloss.NewStyle()
		empty = lipgloss.NewStyle()
		dim = lipgloss.NewStyle()
	}
	return &ProgressBar{
		out:       out,
		total:     total,
		width:     28,
		enabled:   total >= ProgressThresholdBytes,
		filledSty: filled,
		emptySty:  empty,
		dimSty:    dim,
	}
}

func (p *ProgressBar) Render(done int64, elapsed time.Duration) {
	if !p.enabled {
		return
	}
	now := time.Now()
	if done < p.total && now.Sub(p.lastDraw) < 80*time.Millisecond {
		return
	}
	p.lastDraw = now

	ratio := 0.0
	if p.total > 0 {
		ratio = float64(done) / float64(p.total)
		if ratio > 1 {
			ratio = 1
		}
	}

	filledCount := int(ratio * float64(p.width))
	if filledCount > p.width {
		filledCount = p.width
	}

	bar := p.filledSty.Render(strings.Repeat("█", filledCount)) +
		p.emptySty.Render(strings.Repeat("░", p.width-filledCount))

	speed := "0 B/s"
	if elapsed > 0 {
		speed = HumanBytes(int64(float64(done)/elapsed.Seconds())) + "/s"
	}

	fmt.Fprintf(
		p.out,
		"\r[%s] %5.1f%%  %s/%s  %s",
		bar,
		ratio*100,
		HumanBytes(done),
		HumanBytes(p.total),
		p.dimSty.Render(speed),
	)
}

func (p *ProgressBar) Finish() {
	if !p.enabled {
		return
	}
	fmt.Fprintln(p.out)
}