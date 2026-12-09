package cron

import (
	"testing"
	"time"
)

func TestNext(t *testing.T) {
	ny, err := time.LoadLocation("America/New_York")
	if err != nil {
		t.Fatal(err)
	}
	utc := func(s string) time.Time {
		v, err := time.Parse("2006-01-02 15:04", s)
		if err != nil {
			t.Fatal(err)
		}
		return v
	}
	local := func(s string) time.Time {
		v, err := time.ParseInLocation("2006-01-02 15:04", s, ny)
		if err != nil {
			t.Fatal(err)
		}
		return v
	}

	tests := []struct {
		spec  string
		after time.Time
		want  time.Time
	}{
		{"*/15 * * * *", utc("2026-03-10 10:07"), utc("2026-03-10 10:15")},
		{"*/15 * * * *", utc("2026-03-10 10:15"), utc("2026-03-10 10:30")},
		{"0 9 * * MON-FRI", utc("2026-03-13 10:00"), utc("2026-03-16 09:00")}, // Friday to Monday
		{"0 0 1 * *", utc("2026-01-31 12:00"), utc("2026-02-01 00:00")},
		{"30 4 1,15 * *", utc("2026-02-02 00:00"), utc("2026-02-15 04:30")},
		{"0 0 29 2 *", utc("2026-03-01 00:00"), utc("2028-02-29 00:00")},   // next leap day
		{"0 0 13 * FRI", utc("2026-02-01 00:00"), utc("2026-02-06 00:00")}, // either day field matches
		{"0 12 * JAN,jul *", utc("2026-02-01 00:00"), utc("2026-07-01 12:00")},
		{"5/20 * * * *", utc("2026-01-01 00:06"), utc("2026-01-01 00:25")},
		{"0 0 * * 7", utc("2026-01-01 00:00"), utc("2026-01-04 00:00")}, // 7 is Sunday
		{"@hourly", utc("2026-01-01 10:59"), utc("2026-01-01 11:00")},
		{"@daily", utc("2026-01-01 10:00"), utc("2026-01-02 00:00")},
		{"@weekly", utc("2026-01-01 10:00"), utc("2026-01-04 00:00")},
		{"@monthly", utc("2026-01-15 00:00"), utc("2026-02-01 00:00")},
		{"@yearly", utc("2026-01-15 00:00"), utc("2027-01-01 00:00")},
		// 02:30 does not exist on the day clocks spring forward, so it fires the next day.
		{"30 2 * * *", local("2026-03-08 00:00"), local("2026-03-09 02:30")},
		{"0 9 * * *", local("2026-03-08 00:00"), local("2026-03-08 09:00")},
		{"0 0 30 2 *", utc("2026-01-01 00:00"), time.Time{}}, // never
	}
	for _, tt := range tests {
		s, err := Parse(tt.spec)
		if err != nil {
			t.Fatalf("Parse(%q): %v", tt.spec, err)
		}
		if got := s.Next(tt.after); !got.Equal(tt.want) {
			t.Errorf("%q after %s = %s, want %s", tt.spec, tt.after, got, tt.want)
		}
	}
}

func TestEvery(t *testing.T) {
	s, err := Parse("@every 90s")
	if err != nil {
		t.Fatal(err)
	}
	start := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	if got := s.Next(start); !got.Equal(start.Add(90 * time.Second)) {
		t.Fatalf("got %s", got)
	}
}

func TestParseErrors(t *testing.T) {
	for _, spec := range []string{
		"", "* * * *", "* * * * * *", "61 * * * *", "* 24 * * *", "* * 0 * *", "* * * 13 *",
		"* * * * 8", "*/0 * * * *", "5-1 * * * *", "a * * * *", "@every 10ms", "@every soon", "@often",
	} {
		if _, err := Parse(spec); err == nil {
			t.Errorf("Parse(%q) succeeded", spec)
		}
	}
}
