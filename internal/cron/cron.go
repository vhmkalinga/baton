// Package cron parses schedule specs and computes their next fire time.
//
// A spec is either five cron fields (minute, hour, day of month, month, day of
// week), a macro such as @hourly or @daily, or "@every <duration>" for a fixed
// interval. Fields accept *, lists (1,15), ranges (1-5), steps (*/10, 0-30/5)
// and names (JAN-DEC, SUN-SAT). When both day fields are restricted, a day
// matches if either field matches, as in Vixie cron.
package cron

import (
	"fmt"
	"strconv"
	"strings"
	"time"
)

// Schedule returns the first fire time strictly after a given time, in that
// time's location, or the zero time if there is none within five years.
type Schedule interface {
	Next(after time.Time) time.Time
}

// Parse reads a spec.
func Parse(spec string) (Schedule, error) {
	spec = strings.TrimSpace(spec)
	if rest, ok := strings.CutPrefix(spec, "@every "); ok {
		d, err := time.ParseDuration(strings.TrimSpace(rest))
		if err != nil {
			return nil, fmt.Errorf("cron: %q: %w", spec, err)
		}
		if d < time.Second {
			return nil, fmt.Errorf("cron: %q: interval must be at least 1s", spec)
		}
		return every(d), nil
	}
	if expanded, ok := macros[spec]; ok {
		spec = expanded
	}
	fields := strings.Fields(spec)
	if len(fields) != 5 {
		return nil, fmt.Errorf("cron: %q: want 5 fields (minute hour day-of-month month day-of-week), a macro such as @daily, or @every <duration>", spec)
	}

	var s fieldSpec
	var err error
	if s.minute, _, err = parseField(fields[0], 0, 59, nil); err != nil {
		return nil, fmt.Errorf("cron: minute: %w", err)
	}
	if s.hour, _, err = parseField(fields[1], 0, 23, nil); err != nil {
		return nil, fmt.Errorf("cron: hour: %w", err)
	}
	if s.dom, s.domStar, err = parseField(fields[2], 1, 31, nil); err != nil {
		return nil, fmt.Errorf("cron: day of month: %w", err)
	}
	if s.month, _, err = parseField(fields[3], 1, 12, monthNames); err != nil {
		return nil, fmt.Errorf("cron: month: %w", err)
	}
	if s.dow, s.dowStar, err = parseField(fields[4], 0, 7, dayNames); err != nil {
		return nil, fmt.Errorf("cron: day of week: %w", err)
	}
	if s.dow.has(7) { // 7 is another name for Sunday
		s.dow = s.dow&^(1<<7) | 1
	}
	return &s, nil
}

var macros = map[string]string{
	"@yearly":   "0 0 1 1 *",
	"@annually": "0 0 1 1 *",
	"@monthly":  "0 0 1 * *",
	"@weekly":   "0 0 * * 0",
	"@daily":    "0 0 * * *",
	"@midnight": "0 0 * * *",
	"@hourly":   "0 * * * *",
}

var monthNames = map[string]int{
	"JAN": 1, "FEB": 2, "MAR": 3, "APR": 4, "MAY": 5, "JUN": 6,
	"JUL": 7, "AUG": 8, "SEP": 9, "OCT": 10, "NOV": 11, "DEC": 12,
}

var dayNames = map[string]int{"SUN": 0, "MON": 1, "TUE": 2, "WED": 3, "THU": 4, "FRI": 5, "SAT": 6}

type every time.Duration

func (e every) Next(after time.Time) time.Time { return after.Add(time.Duration(e)) }

type bits uint64

func (b bits) has(n int) bool { return b&(1<<uint(n)) != 0 }

type fieldSpec struct {
	minute, hour, dom, month, dow bits
	domStar, dowStar              bool
}

func parseField(field string, lo, hi int, names map[string]int) (bits, bool, error) {
	var set bits
	for part := range strings.SplitSeq(field, ",") {
		rng, step := part, 1
		if before, after, ok := strings.Cut(part, "/"); ok {
			n, err := strconv.Atoi(after)
			if err != nil || n < 1 {
				return 0, false, fmt.Errorf("%q: bad step", part)
			}
			rng, step = before, n
		}

		var from, to int
		switch {
		case rng == "*":
			from, to = lo, hi
		case strings.Contains(rng, "-"):
			a, b, _ := strings.Cut(rng, "-")
			var err error
			if from, err = value(a, names); err != nil {
				return 0, false, err
			}
			if to, err = value(b, names); err != nil {
				return 0, false, err
			}
		default:
			var err error
			if from, err = value(rng, names); err != nil {
				return 0, false, err
			}
			to = from
			if step > 1 { // "5/15" means from 5 to the end, every 15
				to = hi
			}
		}
		if from < lo || to > hi || from > to {
			return 0, false, fmt.Errorf("%q: out of range %d-%d", part, lo, hi)
		}
		for v := from; v <= to; v += step {
			set |= 1 << uint(v)
		}
	}
	return set, strings.HasPrefix(field, "*"), nil
}

func value(s string, names map[string]int) (int, error) {
	if n, ok := names[strings.ToUpper(s)]; ok {
		return n, nil
	}
	n, err := strconv.Atoi(s)
	if err != nil {
		return 0, fmt.Errorf("%q: not a number", s)
	}
	return n, nil
}

func (s *fieldSpec) dayMatches(t time.Time) bool {
	dom, dow := s.dom.has(t.Day()), s.dow.has(int(t.Weekday()))
	if s.domStar || s.dowStar {
		return dom && dow
	}
	return dom || dow
}

// Next walks forward field by field, re-checking every field after each step.
// Wall-clock steps go through time.Date and minute arithmetic, so a time that
// a daylight-saving jump skips does not fire, and every step moves forward.
func (s *fieldSpec) Next(after time.Time) time.Time {
	loc := after.Location()
	t := after.Truncate(time.Minute).Add(time.Minute)
	limit := t.Year() + 5
	for t.Year() <= limit {
		var next time.Time
		switch {
		case !s.month.has(int(t.Month())):
			next = time.Date(t.Year(), t.Month()+1, 1, 0, 0, 0, 0, loc)
		case !s.dayMatches(t):
			next = time.Date(t.Year(), t.Month(), t.Day()+1, 0, 0, 0, 0, loc)
		case !s.hour.has(t.Hour()):
			next = t.Add(time.Duration(60-t.Minute()) * time.Minute)
		case !s.minute.has(t.Minute()):
			next = t.Add(time.Minute)
		default:
			return t
		}
		if !next.After(t) {
			next = t.Add(time.Minute)
		}
		t = next
	}
	return time.Time{}
}
