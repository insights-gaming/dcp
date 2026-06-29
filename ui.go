package main

import (
	"fmt"
	"math"
	"os"
	"strings"
	"sync"
	"time"

	"golang.org/x/term"
)

const defaultBarWidth = 28

type liveView struct {
	enabled         bool
	render          func(width, height int) string
	stopCh          chan struct{}
	doneCh          chan struct{}
	once            sync.Once
	lastFrameHeight int
}

func newLiveView(render func(width, height int) string) *liveView {
	return &liveView{
		enabled: stdoutIsTerminal(),
		render:  render,
		stopCh:  make(chan struct{}),
		doneCh:  make(chan struct{}),
	}
}

func (v *liveView) Start() {
	if !v.enabled {
		return
	}
	go func() {
		defer close(v.doneCh)
		fmt.Fprint(os.Stdout, "\x1b[?1049h\x1b[?25l\x1b[H")
		ticker := time.NewTicker(200 * time.Millisecond)
		defer ticker.Stop()
		v.draw()
		for {
			select {
			case <-ticker.C:
				v.draw()
			case <-v.stopCh:
				v.draw()
				fmt.Fprint(os.Stdout, "\x1b[?25h\x1b[?1049l")
				return
			}
		}
	}()
}

func (v *liveView) Stop() {
	if !v.enabled {
		return
	}
	v.once.Do(func() {
		close(v.stopCh)
		<-v.doneCh
	})
}

func (v *liveView) draw() {
	width, height := terminalSize()
	lines := fitLines(strings.Split(strings.TrimRight(v.render(width, height), "\n"), "\n"), height)

	var builder strings.Builder
	builder.WriteString("\x1b[H")
	for i, line := range lines {
		builder.WriteString("\x1b[2K")
		builder.WriteString(trimVisualLine(line, width))
		if i < len(lines)-1 {
			builder.WriteString("\n")
		}
	}
	if v.lastFrameHeight > len(lines) {
		for i := len(lines); i < v.lastFrameHeight; i++ {
			if i > 0 || len(lines) > 0 {
				builder.WriteString("\n")
			}
			builder.WriteString("\x1b[2K")
		}
	}
	builder.WriteString("\x1b[H")
	fmt.Fprint(os.Stdout, builder.String())
	v.lastFrameHeight = len(lines)
}

func terminalSize() (width, height int) {
	width, height, err := term.GetSize(int(os.Stdout.Fd()))
	if err != nil || width <= 0 || height <= 0 {
		return 80, 24
	}
	return width, height
}

func fitLines(lines []string, maxHeight int) []string {
	if maxHeight <= 0 {
		return nil
	}
	if len(lines) == 1 && lines[0] == "" {
		return []string{""}
	}
	if len(lines) > maxHeight {
		return lines[:maxHeight]
	}
	return lines
}

func trimVisualLine(line string, width int) string {
	if width <= 0 {
		return line
	}
	return ellipsizeRight(line, width)
}

func stdoutIsTerminal() bool {
	info, err := os.Stdout.Stat()
	if err != nil {
		return false
	}
	if info.Mode()&os.ModeCharDevice == 0 {
		return false
	}
	termValue := strings.TrimSpace(strings.ToLower(os.Getenv("TERM")))
	return termValue != "" && termValue != "dumb"
}

func renderProgressBar(width int, ratio float64) string {
	if width <= 0 {
		width = defaultBarWidth
	}
	if ratio < 0 {
		ratio = 0
	}
	if ratio > 1 {
		ratio = 1
	}
	filled := int(math.Round(float64(width) * ratio))
	if filled > width {
		filled = width
	}
	if filled < 0 {
		filled = 0
	}
	return "[" + strings.Repeat("#", filled) + strings.Repeat("-", width-filled) + "]"
}

func formatBytes(n int64) string {
	if n < 0 {
		n = 0
	}
	units := []string{"B", "KiB", "MiB", "GiB", "TiB"}
	value := float64(n)
	unit := 0
	for value >= 1024 && unit < len(units)-1 {
		value /= 1024
		unit++
	}
	if unit == 0 {
		return fmt.Sprintf("%d%s", n, units[unit])
	}
	return fmt.Sprintf("%.1f%s", value, units[unit])
}

func formatRate(bps float64) string {
	if bps <= 0 || math.IsNaN(bps) || math.IsInf(bps, 0) {
		return "--"
	}
	return formatBytes(int64(bps)) + "/s"
}

func formatETA(d time.Duration) string {
	if d <= 0 {
		return "--"
	}
	d = d.Round(time.Second)
	h := int(d / time.Hour)
	m := int((d % time.Hour) / time.Minute)
	s := int((d % time.Minute) / time.Second)
	if h > 0 {
		return fmt.Sprintf("%02d:%02d:%02d", h, m, s)
	}
	return fmt.Sprintf("%02d:%02d", m, s)
}

func clampProgress(done, total int64) float64 {
	if total <= 0 {
		return 0
	}
	if done < 0 {
		done = 0
	}
	if done > total {
		done = total
	}
	return float64(done) / float64(total)
}

func ellipsizeRight(value string, max int) string {
	if max <= 0 || len(value) <= max {
		return value
	}
	if max <= 3 {
		return value[:max]
	}
	return value[:max-3] + "..."
}

func minInt(a, b int) int {
	if a < b {
		return a
	}
	return b
}

func maxInt(a, b int) int {
	if a > b {
		return a
	}
	return b
}

func clampInt(v, lo, hi int) int {
	if v < lo {
		return lo
	}
	if v > hi {
		return hi
	}
	return v
}
