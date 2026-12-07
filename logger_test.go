package mojura

import (
	"bytes"
	"errors"
	"log"
	"strings"
	"sync"
	"testing"
)

type syncLogBuffer struct {
	mux sync.Mutex
	buf bytes.Buffer
}

func (s *syncLogBuffer) Write(p []byte) (int, error) {
	s.mux.Lock()
	defer s.mux.Unlock()
	return s.buf.Write(p)
}

func (s *syncLogBuffer) String() string {
	s.mux.Lock()
	defer s.mux.Unlock()
	return s.buf.String()
}

type failLogWriter struct {
	writeByteErrAt   int
	writeStringErrAt int
	byteCalls        int
	stringCalls      int
	err              error
	sb               strings.Builder
}

func (f *failLogWriter) WriteByte(c byte) error {
	f.byteCalls++
	if f.writeByteErrAt > 0 && f.byteCalls == f.writeByteErrAt {
		return f.err
	}

	return f.sb.WriteByte(c)
}

func (f *failLogWriter) WriteString(s string) (int, error) {
	f.stringCalls++
	if f.writeStringErrAt > 0 && f.stringCalls == f.writeStringErrAt {
		return 0, f.err
	}

	return f.sb.WriteString(s)
}

func Test_Logger_MethodsAndConcurrent(t *testing.T) {
	origOut := log.Writer()
	var buf syncLogBuffer
	log.SetOutput(&buf)
	t.Cleanup(func() {
		log.SetOutput(origOut)
	})

	l := NewLogger()
	l.Info("info message", "k1", "v1")
	l.Warn("warn message", "k2", 2)
	l.Error("error message", "k3", true)
	l.Info("bad args", 123, "val")

	const (
		goroutines = 8
		iterations = 20
	)

	var wg sync.WaitGroup
	wg.Add(goroutines)
	for range goroutines {
		go func() {
			defer wg.Done()
			for i := range iterations {
				l.Info("concurrent", "iter", i)
				l.Warn("concurrent", "iter", i)
				l.Error("concurrent", "iter", i)
			}
		}()
	}

	wg.Wait()

	out := buf.String()
	for _, want := range []string{
		"level=INFO",
		`msg="info message"`,
		"k1=v1",
		"level=WARN",
		`msg="warn message"`,
		"k2=2",
		"level=ERROR",
		`msg="error message"`,
		"k3=true",
		"invalid log, expecting key for index 0",
	} {
		if !strings.Contains(out, want) {
			t.Fatalf("logger output missing %q", want)
		}
	}
}

func Test_LogLine_write(t *testing.T) {
	type testcase struct {
		name         string
		level        string
		msg          string
		args         []any
		writer       func() *failLogWriter
		wantContains []string
		wantErr      bool
		wantSentinel error
	}

	writeErr := errors.New("write failed")

	var tests = []testcase{
		{
			name:   "basic line without args",
			level:  "INFO",
			msg:    "started",
			writer: func() *failLogWriter { return &failLogWriter{} },
			wantContains: []string{
				"time=",
				"level=INFO",
				`msg="started"`,
			},
		},
		{
			name:   "structured key value pairs",
			level:  "WARN",
			msg:    "slow",
			args:   []any{"count", 5, "unit", "ms"},
			writer: func() *failLogWriter { return &failLogWriter{} },
			wantContains: []string{
				"level=WARN",
				`msg="slow"`,
				"count=5",
				"unit=ms",
			},
		},
		{
			name:   "odd trailing arg ignored",
			level:  "ERROR",
			msg:    "partial",
			args:   []any{"key", "val", "orphan"},
			writer: func() *failLogWriter { return &failLogWriter{} },
			wantContains: []string{
				"level=ERROR",
				`msg="partial"`,
				"key=val",
			},
		},
		{
			name:         "non-string key error",
			level:        "INFO",
			msg:          "bad",
			args:         []any{42, "value"},
			writer:       func() *failLogWriter { return &failLogWriter{} },
			wantErr:      true,
			wantContains: []string{"invalid log, expecting key for index 0"},
		},
		{
			name:         "WriteString error on time",
			level:        "INFO",
			msg:          "fail",
			writer:       func() *failLogWriter { return &failLogWriter{writeStringErrAt: 1, err: writeErr} },
			wantErr:      true,
			wantSentinel: writeErr,
		},
		{
			name:         "WriteString error on level",
			level:        "INFO",
			msg:          "fail",
			writer:       func() *failLogWriter { return &failLogWriter{writeStringErrAt: 2, err: writeErr} },
			wantErr:      true,
			wantSentinel: writeErr,
		},
		{
			name:         "WriteString error on msg",
			level:        "INFO",
			msg:          "fail",
			writer:       func() *failLogWriter { return &failLogWriter{writeStringErrAt: 3, err: writeErr} },
			wantErr:      true,
			wantSentinel: writeErr,
		},
		{
			name:         "WriteString error on structured arg",
			level:        "INFO",
			msg:          "fail",
			args:         []any{"k", "v"},
			writer:       func() *failLogWriter { return &failLogWriter{writeStringErrAt: 4, err: writeErr} },
			wantErr:      true,
			wantSentinel: writeErr,
		},
		{
			name:         "WriteByte error on separator",
			level:        "INFO",
			msg:          "fail",
			writer:       func() *failLogWriter { return &failLogWriter{writeByteErrAt: 1, err: writeErr} },
			wantErr:      true,
			wantSentinel: writeErr,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			w := tt.writer()
			line := makeLogLine(tt.level, tt.msg, tt.args)
			err := line.write(w)
			if (err != nil) != tt.wantErr {
				t.Fatalf("write() error = %v, wantErr = %v", err, tt.wantErr)
			}

			if tt.wantSentinel != nil && !errors.Is(err, tt.wantSentinel) {
				t.Fatalf("write() error = %v, want %v", err, tt.wantSentinel)
			}

			if tt.wantErr {
				if err != nil {
					for _, sub := range tt.wantContains {
						if !strings.Contains(err.Error(), sub) {
							t.Fatalf("write() error = %q, want substring %q", err.Error(), sub)
						}
					}
				}
				return
			}

			out := w.sb.String()
			for _, sub := range tt.wantContains {
				if !strings.Contains(out, sub) {
					t.Fatalf("written line = %q, want substring %q", out, sub)
				}
			}
		})
	}
}
