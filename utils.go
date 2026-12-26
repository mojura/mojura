package mojura

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"reflect"
	"runtime"
	"slices"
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

func resolveRelationships(baseLen int, explicit []string, plan *relationshipPlan) (merged []string, err error) {
	if !plan.hasTags() {
		if baseLen != len(explicit) {
			return nil, ErrInvalidNumberOfRelationships
		}

		return explicit, nil
	}

	if baseLen > len(explicit) {
		return nil, ErrInvalidNumberOfRelationships
	}

	tagBuckets := plan.buckets()
	for i := baseLen; i < len(explicit); i++ {
		if !slices.Contains(tagBuckets, explicit[i]) {
			return nil, ErrInvalidNumberOfRelationships
		}
	}

	merged = make([]string, len(explicit), len(explicit)+len(tagBuckets))
	copy(merged, explicit)
	for _, bucket := range tagBuckets {
		if !slices.Contains(explicit, bucket) {
			merged = append(merged, bucket)
		}
	}

	return merged, nil
}

func cloneRelationships(base Relationships, minSlots int) (out Relationships) {
	capLen := len(base)
	if minSlots > capLen {
		capLen = minSlots
	}

	out = make(Relationships, len(base), capLen)
	for i, rel := range base {
		if len(rel) == 0 {
			continue
		}

		copied := make(Relationship, len(rel))
		copy(copied, rel)
		out[i] = copied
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

func parseRelationshipTag(tag string) (bucket string, ignore bool, err error) {
	if tag == "-" {
		return "", true, nil
	}

	if strings.ContainsRune(tag, ',') {
		return "", false, ErrInvalidRelationshipTag
	}

	var ok bool
	if bucket, ok = strings.CutPrefix(tag, relationshipTagPrefix); !ok {
		return "", false, ErrInvalidRelationshipTag
	}

	if strings.TrimSpace(bucket) == "" {
		return "", false, ErrEmptyRelationshipBucket
	}

	return bucket, false, nil
}

func classifyRelationshipField(typ reflect.Type) (kind relationshipFieldKind, err error) {
	switch typ.Kind() {
	case reflect.String:
		return relationshipFieldString, nil
	case reflect.Pointer:
		if typ.Elem().Kind() == reflect.String {
			return relationshipFieldStringPtr, nil
		}

		return 0, fmt.Errorf("type %s: %w", typ.String(), ErrUnsupportedRelationshipFieldType)
	case reflect.Slice:
		if typ.Elem().Kind() == reflect.String {
			return relationshipFieldStringSlice, nil
		}

		return 0, fmt.Errorf("type %s: %w", typ.String(), ErrUnsupportedRelationshipFieldType)
	default:
		return 0, fmt.Errorf("type %s: %w", typ.String(), ErrUnsupportedRelationshipFieldType)
	}
}

func unwrapPointerType(typ reflect.Type) (out reflect.Type) {
	for typ != nil && typ.Kind() == reflect.Pointer {
		typ = typ.Elem()
	}

	return typ
}

func derefSinglePointerType(typ reflect.Type) (out reflect.Type) {
	if typ != nil && typ.Kind() == reflect.Pointer {
		return typ.Elem()
	}

	return typ
}

func appendIndexPath(path []int, idx int) (out []int) {
	out = make([]int, len(path)+1)
	copy(out, path)
	out[len(path)] = idx
	return out
}

func joinFieldName(prefix, name string) (out string) {
	if prefix == "" {
		return name
	}

	return prefix + "." + name
}

func fieldByIndexSafe(v reflect.Value, index []int) (out reflect.Value, ok bool) {
	for _, idx := range index {
		if v.Kind() == reflect.Pointer {
			if v.IsNil() {
				return reflect.Value{}, false
			}

			v = v.Elem()
		}

		v = v.Field(idx)
	}

	return v, true
}

func appendRelationshipID(dst Relationships, slot int, id string) {
	if id == "" || dst[slot].Has(id) {
		return
	}

	dst[slot] = append(dst[slot], id)
}

func appendRelationshipSlice(dst Relationships, slot int, fv reflect.Value) {
	n := fv.Len()
	for i := 0; i < n; i++ {
		id := fv.Index(i).String()
		if id == "" || dst[slot].Has(id) {
			continue
		}

		if cap(dst[slot]) == 0 && n-i > 1 {
			dst[slot] = make(Relationship, 0, n-i)
		}

		dst[slot] = append(dst[slot], id)
	}
}

func snapshotBulkWorkers() (workers int) {
	return min(runtime.GOMAXPROCS(0), snapshotBulkMaxWorkers)
}

func writeBulkBatch(
	entriesBkt backend.Bucket,
	relBuckets []backend.Bucket,
	entries []bulkDecodedEntry,
	meta *metadata,
) (err error) {
	for _, entry := range entries {
		if entry.hasIndex && entry.index >= meta.CurrentIndex {
			meta.CurrentIndex = entry.index + 1
		}

		if err = entriesBkt.Put(entry.key, entry.value); err != nil {
			return fmt.Errorf("put entry <%s>: %w", string(entry.key), err)
		}

		for i, rel := range entry.rels {
			for _, relID := range rel {
				if len(relID) == 0 {
					continue
				}

				var bkt backend.Bucket
				if bkt, err = relBuckets[i].GetOrCreateBucket([]byte(relID)); err != nil {
					return fmt.Errorf("error getting bucket for relationship ID <%s>: %w", relID, err)
				}

				if err = bkt.Put(entry.key, nil); err != nil {
					return fmt.Errorf("put relationship <%s> for entry <%s>: %w", relID, string(entry.key), err)
				}
			}
		}
	}

	return nil
}

type defaultJSONEncoder struct {
	*json.Encoder
}

type defaultJSONDecoder struct {
	*json.Decoder
}

func defaultNewEncoder(w io.Writer) (enc Encoder) {
	return defaultJSONEncoder{Encoder: json.NewEncoder(w)}
}

func defaultNewDecoder(r io.Reader) (dec Decoder) {
	return defaultJSONDecoder{Decoder: json.NewDecoder(r)}
}

func marshal(newEncoder NewEncoderFunc, val any) (bs []byte, err error) {
	var buf bytes.Buffer
	if err = newEncoder(&buf).Encode(val); err != nil {
		return nil, err
	}

	return buf.Bytes(), nil
}

func unmarshal(newDecoder NewDecoderFunc, bs []byte, val any) (err error) {
	return newDecoder(bytes.NewReader(bs)).Decode(val)
}

func readStreamEntry[T Value](sr streamReader, newDecoder NewDecoderFunc, entryID []byte) (val T, err error) {
	var called bool
	if err = sr.Read(entryID, func(r io.ReadSeeker) (err error) {
		called = true
		return newDecoder(r).Decode(&val)
	}); err != nil {
		if !called && errors.Is(err, os.ErrNotExist) {
			return val, ErrEntryNotFound
		}

		return val, err
	}

	return val, nil
}
