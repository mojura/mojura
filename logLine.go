package mojura

import (
	"fmt"
	"io"
	"time"
)

const errInvalidLogKeyFmt = "invalid log, expecting key for index %d and received a value of %+v"

func makeLogLine(level, message string, args []any) (l logLine) {
	l.level = level
	l.message = message
	l.args = args
	return l
}

type logLine struct {
	level   string
	message string
	args    []any

	partsCount int
}

type logWriter interface {
	io.StringWriter
	io.ByteWriter
}

func (l *logLine) writePart(w logWriter, key, value string) (err error) {
	if l.partsCount > 0 {
		if err = w.WriteByte(' '); err != nil {
			return fmt.Errorf("write log separator for %q: %w", key, err)
		}
	}

	part := fmt.Sprintf("%s=%s", key, value)
	if _, err = w.WriteString(part); err != nil {
		return fmt.Errorf("write log field %q: %w", key, err)
	}

	l.partsCount++
	return nil
}

func (l *logLine) write(w logWriter) (err error) {
	if err = l.writePart(w, "time", time.Now().UTC().Format(time.RFC3339)); err != nil {
		return err
	}

	if err = l.writePart(w, "level", l.level); err != nil {
		return err
	}

	if err = l.writePart(w, "msg", fmt.Sprintf(`"%s"`, l.message)); err != nil {
		return err
	}

	// structured fields
	for i := 0; i+1 < len(l.args); i += 2 {
		key, ok := l.args[i].(string)
		if !ok {
			return fmt.Errorf(errInvalidLogKeyFmt, i, l.args[i])
		}

		val := fmt.Sprint(l.args[i+1])
		if err = l.writePart(w, key, val); err != nil {
			return err
		}
	}

	return nil
}
