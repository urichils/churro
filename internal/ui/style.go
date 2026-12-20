package ui

import (
	"fmt"
	"os"
	"strings"
	"time"

	"github.com/charmbracelet/lipgloss"
)

var (
	Cinnamon = lipgloss.Color("#C67D3B")
	Sugar    = lipgloss.Color("#F3D5A5")
	Mint     = lipgloss.Color("#6BCB9E")
	Muted    = lipgloss.Color("#8B857E")
	Alert    = lipgloss.Color("#E06C75")
)

type Styles struct {
	Badge   lipgloss.Style
	Title   lipgloss.Style
	Card    lipgloss.Style
	Label   lipgloss.Style
	Value   lipgloss.Style
	Success lipgloss.Style
	Error   lipgloss.Style
	Dim     lipgloss.Style
}

func NewStyles() Styles {
	noColor := os.Getenv("NO_COLOR") != ""
	s := Styles{
		Badge: lipgloss.NewStyle().
			Bold(true).
			Foreground(lipgloss.Color("#1E1712")).
			Background(Cinnamon).
			Padding(0, 1),
		Title: lipgloss.NewStyle().
			Bold(true).
			Foreground(Sugar),
		Card: lipgloss.NewStyle().
			Border(lipgloss.RoundedBorder()).
			BorderForeground(Cinnamon).
			Padding(0, 1),
		Label: lipgloss.NewStyle().
			Foreground(Muted).
			Width(12),
		Value: lipgloss.NewStyle().
			Foreground(lipgloss.Color("#F7F3EE")),
		Success: lipgloss.NewStyle().
			Bold(true).
			Foreground(Mint),
		Error: lipgloss.NewStyle().
			Bold(true).
			Foreground(Alert),
		Dim: lipgloss.NewStyle().
			Foreground(Muted),
	}
	if noColor {
		s.Badge = lipgloss.NewStyle().Bold(true)
		s.Title = lipgloss.NewStyle().Bold(true)
		s.Card = lipgloss.NewStyle().Border(lipgloss.NormalBorder())
		s.Label = lipgloss.NewStyle().Width(12)
		s.Value = lipgloss.NewStyle()
		s.Success = lipgloss.NewStyle().Bold(true)
		s.Error = lipgloss.NewStyle().Bold(true)
		s.Dim = lipgloss.NewStyle()
	}
	return s
}

func Banner(subtitle string) string {
	st := NewStyles()
	header := lipgloss.JoinHorizontal(
		lipgloss.Center,
		st.Badge.Render("CHURRO"),
		" ",
		st.Title.Render(subtitle),
	)
	return header
}

func Card(rows [][2]string) string {
	st := NewStyles()
	lines := make([]string, 0, len(rows))
	for _, r := range rows {
		lines = append(lines, st.Label.Render(r[0])+st.Value.Render(r[1]))
	}
	return st.Card.Render(strings.Join(lines, "\n"))
}

func HumanBytes(n int64) string {
	const unit = 1024
	if n < unit {
		return fmt.Sprintf("%d B", n)
	}
	div, exp := int64(unit), 0
	for v := n / unit; v >= unit; v /= unit {
		div *= unit
		exp++
	}
	return fmt.Sprintf("%.1f %ciB", float64(n)/float64(div), "KMGTPE"[exp])
}

func SummaryDone(action, target string, bytes int64, elapsed time.Duration) string {
	st := NewStyles()
	secs := elapsed.Seconds()
	speed := "0 B/s"
	if secs > 0 {
		speed = HumanBytes(int64(float64(bytes)/secs)) + "/s"
	}
	return st.Success.Render("✓ "+action) + " " +
		st.Value.Render(target) + " " +
		st.Dim.Render(fmt.Sprintf("(%s · %s · %s)", HumanBytes(bytes), speed, elapsed.Round(time.Millisecond)))
}