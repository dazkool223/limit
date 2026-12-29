// Command graphs draws docs/*.svg from the CSV files in docs/data. The load
// test writes those files, except modes.csv, which is copied by hand from the
// "long burst" table in RESULTS.md. It uses only the standard library.
package main

import (
	"encoding/csv"
	"fmt"
	"os"
	"path/filepath"
	"strconv"
	"strings"
)

const (
	ink, muted, grid = "#191919", "#666666", "#e6e6e6"
	blue, orange     = "#257de0", "#f47230"
	width            = 860.0
	left, right      = 64.0, 150.0 // right leaves room for line-end labels
)

func main() {
	for _, g := range []struct {
		name string
		draw func([]map[string]string) string
	}{{"outage", outage}, {"race", race}, {"latency", latency}, {"modes", modes}} {
		rows, err := readCSV(filepath.Join("docs", "data", g.name+".csv"))
		if err == nil {
			err = os.WriteFile(filepath.Join("docs", g.name+".svg"), []byte(g.draw(rows)), 0o644)
		}
		if err != nil {
			fmt.Fprintln(os.Stderr, err)
			os.Exit(1)
		}
	}
}

func readCSV(path string) ([]map[string]string, error) {
	f, err := os.Open(path)
	if err != nil {
		return nil, err
	}
	defer f.Close()
	recs, err := csv.NewReader(f).ReadAll()
	if err != nil {
		return nil, err
	}
	if len(recs) < 2 {
		return nil, fmt.Errorf("%s has no data", path)
	}
	var rows []map[string]string
	for _, rec := range recs[1:] {
		row := map[string]string{}
		for i, name := range recs[0] {
			row[name] = rec[i]
		}
		rows = append(rows, row)
	}
	return rows, nil
}

func val(row map[string]string, col string) float64 {
	f, err := strconv.ParseFloat(row[col], 64)
	if err != nil {
		panic(fmt.Sprintf("column %s: %v", col, err)) // our own file, our own bug
	}
	return f
}

// --- a very small SVG writer ---

type svg struct{ strings.Builder }

func (s *svg) p(format string, a ...any) { fmt.Fprintf(&s.Builder, format+"\n", a...) }

func newSVG(height float64, title, subtitle string) *svg {
	s := &svg{}
	s.p(`<svg xmlns="http://www.w3.org/2000/svg" viewBox="0 0 %g %g" role="img" aria-label="%s" font-family="system-ui, -apple-system, 'Segoe UI', Helvetica, Arial, sans-serif" font-size="13">`, width, height, title)
	s.p(`<rect width="%g" height="%g" rx="8" fill="#ffffff"/>`, width, height)
	s.text(24, 34, "start", ink, `font-size="17" font-weight="600"`, title)
	s.text(24, 55, "start", muted, "", subtitle)
	return s
}

func (s *svg) done() string { s.p("</svg>"); return s.String() }

func (s *svg) text(x, y float64, anchor, color, extra, text string) {
	s.p(`<text x="%.1f" y="%.1f" text-anchor="%s" fill="%s" %s>%s</text>`, x, y, anchor, color, extra, text)
}

func (s *svg) line(pts [][2]float64, color string) {
	var d []string
	for _, p := range pts {
		d = append(d, fmt.Sprintf("%.1f,%.1f", p[0], p[1]))
	}
	s.p(`<polyline points="%s" fill="none" stroke="%s" stroke-width="2" stroke-linejoin="round" stroke-linecap="round"/>`, strings.Join(d, " "), color)
}

func (s *svg) dot(x, y float64, color string) {
	s.p(`<circle cx="%.1f" cy="%.1f" r="4" fill="%s" stroke="#ffffff" stroke-width="2"/>`, x, y, color)
}

func (s *svg) reference(x1, x2, y float64) {
	s.p(`<line x1="%.1f" x2="%.1f" y1="%.1f" y2="%.1f" stroke="%s" stroke-width="1.5" stroke-dasharray="6 4"/>`, x1, x2, y, y, muted)
}

// panel maps values to a plot area whose y axis starts at zero.
type panel struct{ x, y, w, h, max float64 }

func (p panel) at(v float64) float64 { return p.y + p.h*(1-v/p.max) }

func (s *svg) axis(p panel, format string, ticks ...float64) {
	for _, t := range ticks {
		s.p(`<line x1="%.1f" x2="%.1f" y1="%.1f" y2="%.1f" stroke="%s"/>`, p.x, p.x+p.w, p.at(t), p.at(t), grid)
		s.text(p.x-8, p.at(t)+4, "end", muted, "", fmt.Sprintf(format, t))
	}
}

// column is a bar with a rounded top, square on the baseline.
func (s *svg) column(p panel, x, w, v float64, color string) {
	top, r := p.at(v), 4.0
	r = min(r, p.y+p.h-top)
	s.p(`<path d="M%.1f %.1fV%.1fq0 %.1f %.1f %.1fh%.1fq%.1f 0 %.1f %.1fV%.1fz" fill="%s"/>`,
		x, p.y+p.h, top+r, -r, r, -r, w-2*r, r, r, r, p.y+p.h, color)
}

func (s *svg) legend(y float64, names, colors []string) {
	x := 24.0
	for i, n := range names {
		s.p(`<rect x="%.1f" y="%.1f" width="12" height="12" rx="3" fill="%s"/>`, x, y-10, colors[i])
		s.text(x+18, y, "start", ink, "", n)
		x += 40 + 7*float64(len(n))
	}
}

// --- the graphs ---

func outage(rows []map[string]string) string {
	s := newSVG(500, "Killing Redis does not lift the limit",
		"One client sends about 600 requests per second through three instances. Each point is one second.")
	n := float64(len(rows))
	allowed := panel{x: left, y: 100, w: width - left - right, h: 170, max: 200}
	late := panel{x: left, y: 335, w: allowed.w, h: 110, max: 10}
	peak := 0.0
	for _, r := range rows {
		peak = max(peak, val(r, "p99_ms"))
	}
	for late.max < peak {
		late.max *= 2
	}
	x := func(i int) float64 { return left + allowed.w*(float64(i)+0.5)/n }

	// Shade the seconds in which any request was decided without Redis.
	first, last := -1, -1
	for i, r := range rows {
		if val(r, "fallback") > 0 {
			if first < 0 {
				first = i
			}
			last = i
		}
	}
	if first >= 0 {
		half := allowed.w / n / 2
		x1, x2 := x(first)-half, x(last)+half
		for _, p := range []panel{allowed, late} {
			s.p(`<rect x="%.1f" y="%.1f" width="%.1f" height="%.1f" fill="#f3f3f3"/>`, x1, p.y, x2-x1, p.h)
		}
		s.text((x1+x2)/2, allowed.y+18, "middle", muted, "", "Redis down, local fallback deciding")
	}

	s.text(left-40, allowed.y-12, "start", ink, `font-weight="600"`, "Requests allowed per second")
	s.axis(allowed, "%.0f", 0, 50, 100, 150, 200)
	s.reference(allowed.x, allowed.x+allowed.w, allowed.at(100))
	s.text(allowed.x+allowed.w+10, allowed.at(100)+4, "start", muted, "", "limit: 100/s")

	s.text(left-40, late.y-12, "start", ink, `font-weight="600"`, "p99 latency, ms")
	s.axis(late, "%.0f", 0, late.max/2, late.max)

	var a, l [][2]float64
	for i, r := range rows {
		a = append(a, [2]float64{x(i), allowed.at(val(r, "allowed"))})
		l = append(l, [2]float64{x(i), late.at(val(r, "p99_ms"))})
		if (i+1)%10 == 0 {
			s.text(x(i), late.y+late.h+20, "middle", muted, "", fmt.Sprintf("%ds", i+1))
		}
	}
	s.line(a, blue)
	s.line(l, blue)
	return s.done()
}

func race(rows []map[string]string) string {
	s := newSVG(400, "Read-then-write leaks more as concurrency grows",
		"Requests allowed, as a multiple of what the limit permits. Same bucket arithmetic, same Redis.")
	paths := []string{"/naive", "/limited"}
	names := map[string]string{"/naive": "naive", "/limited": "Lua script"}
	colors := map[string]string{"/naive": orange, "/limited": blue}
	p := panel{x: left, y: 90, w: width - left - right, h: 240, max: 2}
	var levels []string
	for _, r := range rows {
		for p.max < val(r, "ratio") {
			p.max += 2
		}
		if len(levels) == 0 || levels[len(levels)-1] != r["concurrency"] {
			levels = append(levels, r["concurrency"])
		}
	}
	for t := 0.0; t <= p.max; t += 2 {
		s.axis(p, "%.0fx", t)
	}
	step := p.w / float64(len(levels)-1)
	for i, c := range levels {
		s.text(p.x+step*float64(i), p.y+p.h+20, "middle", muted, "", c)
	}
	s.text(p.x+p.w/2, p.y+p.h+44, "middle", muted, "", "Concurrent requests")
	s.reference(p.x, p.x+p.w, p.at(1))
	s.text(p.x+6, p.at(1)-8, "start", muted, "", "limit: 1x")
	for _, path := range paths {
		var pts [][2]float64
		var end float64
		for _, r := range rows {
			if r["path"] == path {
				end = val(r, "ratio")
				pts = append(pts, [2]float64{p.x + step*float64(len(pts)), p.at(end)})
			}
		}
		s.line(pts, colors[path])
		tip := pts[len(pts)-1]
		s.dot(tip[0], tip[1], colors[path])
		s.text(tip[0]+12, tip[1]+4, "start", ink, "", fmt.Sprintf("%s, %.2fx", names[path], end))
	}
	return s.done()
}

func modes(rows []map[string]string) string {
	s := newSVG(330, "Eight long answers at once: each mode gives something up",
		"Simulated. Together the calls need nearly 3 times the limit. Bars show what happened to them.")
	cols := []string{"finished", "rejected", "cut_off"}
	colors := []string{blue, "#d4d4d4", orange}
	inks := []string{"#ffffff", ink, ink}
	s.legend(88, []string{"finished", "rejected at the start", "cut off midway"}, colors)

	const x0, w, barH, step = 150.0, 520.0, 28.0, 50.0
	s.text(x0+w+24, 88, "start", ink, `font-weight="600"`, "Limit held?")
	for i, r := range rows {
		y := 112 + step*float64(i)
		s.text(x0-12, y+barH/2+5, "end", ink, "", r["mode"])
		x := x0
		for j, col := range cols {
			v := val(r, col)
			if v == 0 {
				continue
			}
			bw := w * v / 100
			// The 2px left out separates neighbouring segments.
			s.p(`<rect x="%.1f" y="%.1f" width="%.1f" height="%.1f" rx="4" fill="%s"/>`, x, y, bw-2, barH, colors[j])
			s.text(x+bw/2-1, y+barH/2+5, "middle", inks[j], `font-weight="600"`, fmt.Sprintf("%.0f%%", v))
			x += bw
		}
		held := "yes"
		if peak := val(r, "peak"); peak > 100 {
			held = fmt.Sprintf("no, peaked at %.0f%%", peak)
		}
		s.text(x0+w+24, y+barH/2+5, "start", ink, "", held)
	}
	return s.done()
}

func latency(rows []map[string]string) string {
	s := newSVG(380, "What the limiter adds to a request",
		"Milliseconds, through nginx, with every request allowed. Lower is better.")
	paths := []string{"/unlimited", "/limited"}
	colors := []string{orange, blue}
	s.legend(84, []string{"no limiter", "rate limited"}, colors)
	w := (width - left - 24 - 60) / 2
	for i, q := range []string{"p50", "p99"} {
		p := panel{x: left + float64(i)*(w+60), y: 134, w: w, h: 180, max: 1}
		for _, r := range rows {
			for p.max < val(r, q+"_ms")*1.1 {
				p.max *= 2
			}
		}
		s.text(p.x-40, p.y-16, "start", ink, `font-weight="600"`, map[string]string{"p50": "Median (p50)", "p99": "Slowest 1% (p99)"}[q])
		s.axis(p, "%g", 0, p.max/2, p.max)
		var rates []string
		for _, r := range rows {
			if len(rates) == 0 || rates[len(rates)-1] != r["rps"] {
				rates = append(rates, r["rps"])
			}
		}
		slot := p.w / float64(len(rates))
		for j, rps := range rates {
			mid := p.x + slot*(float64(j)+0.5)
			s.text(mid, p.y+p.h+20, "middle", muted, "", rps+" req/s")
			for k, path := range paths {
				for _, r := range rows {
					if r["rps"] == rps && r["path"] == path {
						v, x := val(r, q+"_ms"), mid-37+float64(k)*50
						s.column(p, x, 24, v, colors[k])
						s.text(x+12, p.at(v)-6, "middle", ink, `font-size="12"`, fmt.Sprintf("%.2f", v))
					}
				}
			}
		}
	}
	return s.done()
}
