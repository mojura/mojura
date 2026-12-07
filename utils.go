package mojura

import (
	"bytes"
	"context"
	"fmt"
	"strconv"
	"strings"
	"time"

	"github.com/mojura/backend"
)

var nopBW = &nopBlockWriter{}

func recoverCall[T Value](txn *Transaction[T], fn TransactionFn[T]) (err error) {
	defer func() {
		if p := recover(); p != nil {
			err = fmt.Errorf("panic caught: %v", p)
		}
	}()

	return fn(txn)
}

func isDone(ctx context.Context) (done bool) {
	if ctx == nil {
		return false
	}

	select {
	case <-ctx.Done():
		return true
	default:
		return false
	}
}

func stripLeadingZeros(bs []byte) (out []byte) {
	for i, b := range bs {
		if b != '0' {
			return bs[i:]
		}
	}

	return nil
}

func parseIDAsIndex(id []byte) (index uint64, err error) {
	var stripped []byte
	if stripped = stripLeadingZeros(id); len(stripped) == 0 {
		return 0, nil
	}

	if index, err = strconv.ParseUint(string(stripped), 10, 64); err != nil {
		return 0, fmt.Errorf("error parsing ID \"%s\": %w", string(id), err)
	}

	return index, nil
}

func getFirstID(c IDCursor, lastID string, reverse bool) (entryID string, err error) {
	// If last ID is set, we need to seek
	isSeeking := len(lastID) > 0

	switch {
	case isSeeking && !reverse:
		if _, err = c.Seek(lastID); err != nil {
			return "", err
		}

		return c.Next()
	case isSeeking && reverse:
		if _, err = c.SeekReverse(lastID); err != nil {
			return "", err
		}

		return c.Prev()

	// Seek to does not exist
	case !reverse:
		return c.First()
	default:
		return c.Last()
	}
}

func getFirst[T Value](c Cursor[T], lastID string, reverse bool) (v T, err error) {
	switch {
	case len(lastID) > 0 && !reverse:
		if _, err = c.Seek(lastID); err != nil {
			return v, err
		}

		return c.Next()
	case len(lastID) > 0 && reverse:
		if _, err = c.SeekReverse(lastID); err != nil {
			return v, err
		}

		return c.Prev()

	// Seek to does not exist
	case !reverse:
		return c.First()
	default:
		return c.Last()
	}
}

func splitSeekID(seekID []byte) (relationshipID, entryID []byte) {
	if len(seekID) == 0 {
		return nil, nil
	}

	spl := bytes.SplitN(seekID, []byte("::"), 2)

	// Set relationship ID
	relationshipID = spl[0]

	if len(spl) == 2 {
		// Split is a length of 2, set entry ID
		entryID = spl[1]
	}

	return relationshipID, entryID
}

func joinSeekID(relationshipID, entryID string) (seekID string) {
	return strings.Join([]string{relationshipID, entryID}, "::")
}

func hasEntries(bkt backend.Bucket) (ok bool) {
	k, _ := bkt.Cursor().First()
	return len(k) > 0
}

func getRelationshipsAsBytes(relationships []string) (out [][]byte) {
	for _, relationship := range relationships {
		rbs := []byte(relationship)
		out = append(out, rbs)
	}

	return out
}

func closeSema(c chan struct{}) {
	if c == nil {
		return
	}

	close(c)
}

// UpdateFn modifies an existing value; a non-nil error aborts the update.
type UpdateFn[T Value] func(T) error

type editFn[T Value] func(T) (T, error)

func setEssentialValues[T Value](entryID []byte, t T) {
	now := time.Now().Unix()
	t.SetID(string(entryID))
	t.SetUpdatedAt(now)

	if t.GetCreatedAt() == 0 {
		t.SetCreatedAt(now)
	}
}
