package mojura

import (
	"context"
	"fmt"
	"testing"

	"github.com/mojura/mojura/filters"
)

func Test_inverseMatchCursor_SeekForward(t *testing.T) {
	var (
		m   *Mojura[*testStruct]
		err error
	)

	if m, err = testInit(); err != nil {
		t.Fatal(err)
	}
	defer testTeardown(m, t)

	type expected struct {
		expectedID  string
		expectedErr error
	}

	type testcase struct {
		relationshipKey string
		relationshipID  string
		seekID          string

		expected expected
	}

	a := makeTestStruct("user_0", "contact_0", "group_3", "1")
	b := makeTestStruct("user_1", "contact_2", "group_2", "2")
	c := makeTestStruct("user_2", "contact_2", "group_1", "3")

	tcs := []testcase{
		{
			relationshipKey: "users",
			relationshipID:  "user_0",
			seekID:          "00000000",
			expected:        expected{expectedID: "00000001"},
		},
		{
			relationshipKey: "contacts",
			relationshipID:  "contact_2",
			seekID:          "00000001",
			expected:        expected{expectedErr: Break},
		},
		{
			relationshipKey: "groups",
			relationshipID:  "group_1",
			seekID:          "00000002",
			expected:        expected{expectedID: "00000001"},
		},
	}

	if err = m.Transaction(context.Background(), func(txn *Transaction[*testStruct]) (err error) {
		if _, err = txn.New(&a); err != nil {
			return
		}

		if _, err = txn.New(&b); err != nil {
			return
		}

		if _, err = txn.New(&c); err != nil {
			return
		}

		for i, tc := range tcs {
			var cur filterCursor
			f := filters.InverseMatch(tc.relationshipKey, tc.relationshipID)
			if cur, err = newInverseMatchCursor(txn, f); err != nil {
				return
			}

			exp := tc.expected

			var idBytes []byte
			if idBytes, err = cur.SeekForward([]byte(tc.relationshipID), []byte(tc.seekID)); err != exp.expectedErr {
				err = fmt.Errorf("invalid error, expected <%v> and received <%v> (test case #%d)", exp.expectedErr, err, i)
				return
			}

			if id := string(idBytes); id != exp.expectedID {
				err = fmt.Errorf("invalid ID, expected <%s> and received <%s> (test case #%d)", exp.expectedID, id, i)
				return
			}
		}

		return nil
	}); err != nil {
		t.Fatal(err)
	}
}

func Test_inverseMatchCursor_SeekReverse(t *testing.T) {
	var (
		m   *Mojura[*testStruct]
		err error
	)

	if m, err = testInit(); err != nil {
		t.Fatal(err)
	}
	defer testTeardown(m, t)

	type expected struct {
		expectedID  string
		expectedErr error
	}

	type testcase struct {
		relationshipKey string
		relationshipID  string
		seekID          string

		expected expected
	}

	a := makeTestStruct("user_0", "contact_0", "group_3", "1")
	b := makeTestStruct("user_1", "contact_2", "group_2", "2")
	c := makeTestStruct("user_2", "contact_2", "group_1", "3")

	tcs := []testcase{
		{
			relationshipKey: "users",
			relationshipID:  "user_2",
			seekID:          "00000002",
			expected:        expected{expectedID: "00000001"},
		},
		{
			relationshipKey: "contacts",
			relationshipID:  "contact_2",
			seekID:          "00000001",
			expected:        expected{expectedID: "00000000"},
		},
		{
			relationshipKey: "groups",
			relationshipID:  "group_1",
			seekID:          "00000002",
			expected:        expected{expectedErr: Break},
		},
	}

	if err = m.Transaction(context.Background(), func(txn *Transaction[*testStruct]) (err error) {
		if _, err = txn.New(&a); err != nil {
			return
		}

		if _, err = txn.New(&b); err != nil {
			return
		}

		if _, err = txn.New(&c); err != nil {
			return
		}

		for i, tc := range tcs {
			var cur filterCursor
			f := filters.InverseMatch(tc.relationshipKey, tc.relationshipID)
			if cur, err = newInverseMatchCursor(txn, f); err != nil {
				return
			}

			exp := tc.expected

			var idBytes []byte
			if idBytes, err = cur.SeekReverse([]byte(tc.relationshipID), []byte(tc.seekID)); err != exp.expectedErr {
				err = fmt.Errorf("invalid error, expected <%v> and received <%v> (test case #%d)", exp.expectedErr, err, i)
				return
			}

			if id := string(idBytes); id != exp.expectedID {
				err = fmt.Errorf("invalid ID, expected <%s> and received <%s> (test case #%d)", exp.expectedID, id, i)
				return
			}
		}

		return nil
	}); err != nil {
		t.Fatal(err)
	}
}

func Test_inverseMatchCursor_First(t *testing.T) {
	var (
		m   *Mojura[*testStruct]
		err error
	)

	if m, err = testInit(); err != nil {
		t.Fatal(err)
	}
	defer testTeardown(m, t)

	type expected struct {
		expectedID  string
		expectedErr error
	}

	type testcase struct {
		relationshipKey string
		relationshipID  string
		expected        expected
	}

	a := makeTestStruct("user_0", "contact_0", "group_3", "1")
	b := makeTestStruct("user_1", "contact_2", "group_2", "2")
	c := makeTestStruct("user_2", "contact_2", "group_1", "3")

	tcs := []testcase{
		{
			relationshipKey: "users",
			relationshipID:  "user_1",
			expected:        expected{expectedID: "00000000"},
		},
		{
			relationshipKey: "contacts",
			relationshipID:  "contact_2",
			expected:        expected{expectedID: "00000000"},
		},
		{
			relationshipKey: "groups",
			relationshipID:  "group_3",
			expected:        expected{expectedID: "00000002"},
		},
	}

	if err = m.Transaction(context.Background(), func(txn *Transaction[*testStruct]) (err error) {
		if _, err = txn.New(&a); err != nil {
			return
		}

		if _, err = txn.New(&b); err != nil {
			return
		}

		if _, err = txn.New(&c); err != nil {
			return
		}

		for i, tc := range tcs {
			var cur filterCursor
			f := filters.InverseMatch(tc.relationshipKey, tc.relationshipID)
			if cur, err = newInverseMatchCursor(txn, f); err != nil {
				return
			}

			exp := tc.expected

			var idBytes []byte
			if idBytes, err = cur.First(); err != exp.expectedErr {
				err = fmt.Errorf("invalid error, expected <%v> and received <%v> (test case #%d)", exp.expectedErr, err, i)
				return
			}

			if id := string(idBytes); id != exp.expectedID {
				err = fmt.Errorf("invalid ID, expected <%s> and received <%s> (test case #%d)", exp.expectedID, id, i)
				return
			}
		}

		return nil
	}); err != nil {
		t.Fatal(err)
	}
}

func Test_inverseMatchCursor_Next(t *testing.T) {
	var (
		m   *Mojura[*testStruct]
		err error
	)

	if m, err = testInit(); err != nil {
		t.Fatal(err)
	}
	defer testTeardown(m, t)

	type expected struct {
		expectedID  string
		expectedErr error
	}

	type testcase struct {
		relationshipKey string
		relationshipID  string
		expected        []expected
	}

	a := makeTestStruct("user_0", "contact_0", "group_3", "1")
	b := makeTestStruct("user_1", "contact_2", "group_2", "2")
	c := makeTestStruct("user_2", "contact_2", "group_1", "3")

	tcs := []testcase{
		{
			relationshipKey: "users",
			relationshipID:  "user_2",
			expected: []expected{
				{expectedID: "00000000"},
				{expectedID: "00000001"},
				{expectedErr: Break},
			},
		},
		{
			relationshipKey: "contacts",
			relationshipID:  "contact_2",
			expected: []expected{
				{expectedID: "00000000"},
				{expectedErr: Break},
			},
		},
		{
			relationshipKey: "groups",
			relationshipID:  "group_2",
			expected: []expected{
				{expectedID: "00000002"},
				{expectedID: "00000000"},
				{expectedErr: Break},
			},
		},
	}

	if err = m.Transaction(context.Background(), func(txn *Transaction[*testStruct]) (err error) {
		if _, err = txn.New(&a); err != nil {
			return
		}

		if _, err = txn.New(&b); err != nil {
			return
		}

		if _, err = txn.New(&c); err != nil {
			return
		}

		for i, tc := range tcs {
			var cur filterCursor
			f := filters.InverseMatch(tc.relationshipKey, tc.relationshipID)
			if cur, err = newInverseMatchCursor(txn, f); err != nil {
				return
			}

			for j, exp := range tc.expected {
				fn := cur.Next
				if j == 0 {
					fn = cur.First
				}

				var idBytes []byte
				if idBytes, err = fn(); err != exp.expectedErr {
					err = fmt.Errorf("invalid error, expected <%v> and received <%v> (test case #%d)", exp.expectedErr, err, i)
					return
				}

				if id := string(idBytes); id != exp.expectedID {
					err = fmt.Errorf("invalid ID, expected <%s> and received <%s> (test case #%d)", exp.expectedID, id, i)
					return
				}
			}
		}

		return nil
	}); err != nil {
		t.Fatal(err)
	}
}

func Test_inverseMatchCursor_Prev(t *testing.T) {
	var (
		m   *Mojura[*testStruct]
		err error
	)

	if m, err = testInit(); err != nil {
		t.Fatal(err)
	}
	defer testTeardown(m, t)

	type expected struct {
		expectedID  string
		expectedErr error
	}

	type testcase struct {
		relationshipKey string
		relationshipID  string
		expected        []expected
	}

	a := makeTestStruct("user_0", "contact_0", "group_3", "1")
	b := makeTestStruct("user_1", "contact_2", "group_2", "2")
	c := makeTestStruct("user_2", "contact_2", "group_1", "3")

	tcs := []testcase{
		{
			relationshipKey: "users",
			relationshipID:  "user_0",
			expected: []expected{
				{expectedID: "00000002"},
				{expectedID: "00000001"},
				{expectedErr: Break},
			},
		},
		{
			relationshipKey: "contacts",
			relationshipID:  "contact_2",
			expected: []expected{
				{expectedID: "00000000"},
				{expectedErr: Break},
			},
		},
		{
			relationshipKey: "groups",
			relationshipID:  "group_2",
			expected: []expected{
				{expectedID: "00000000"},
				{expectedID: "00000002"},
				{expectedErr: Break},
			},
		},
	}

	if err = m.Transaction(context.Background(), func(txn *Transaction[*testStruct]) (err error) {
		if _, err = txn.New(&a); err != nil {
			return
		}

		if _, err = txn.New(&b); err != nil {
			return
		}

		if _, err = txn.New(&c); err != nil {
			return
		}

		for i, tc := range tcs {
			var cur filterCursor
			f := filters.InverseMatch(tc.relationshipKey, tc.relationshipID)
			if cur, err = newInverseMatchCursor(txn, f); err != nil {
				return
			}

			for j, exp := range tc.expected {
				fn := cur.Prev
				if j == 0 {
					fn = cur.Last
				}

				var idBytes []byte
				if idBytes, err = fn(); err != exp.expectedErr {
					err = fmt.Errorf("invalid error, expected <%v> and received <%v> (test case #%d, entry #%d)", exp.expectedErr, err, i, j)
					return
				}

				if id := string(idBytes); id != exp.expectedID {
					err = fmt.Errorf("invalid ID, expected <%s> and received <%s> (test case #%d, entry #%d)", exp.expectedID, id, i, j)
					return
				}
			}
		}

		return nil
	}); err != nil {
		t.Fatal(err)
	}
}

func Test_inverseMatchCursor_Last(t *testing.T) {
	var (
		m   *Mojura[*testStruct]
		err error
	)

	if m, err = testInit(); err != nil {
		t.Fatal(err)
	}
	defer testTeardown(m, t)

	type expected struct {
		expectedID  string
		expectedErr error
	}

	type testcase struct {
		relationshipKey string
		relationshipID  string
		expected        expected
	}

	a := makeTestStruct("user_0", "contact_0", "group_3", "1")
	b := makeTestStruct("user_1", "contact_2", "group_2", "2")
	c := makeTestStruct("user_2", "contact_2", "group_1", "3")

	tcs := []testcase{
		{
			relationshipKey: "users",
			relationshipID:  "user_0",
			expected:        expected{expectedID: "00000002"},
		},
		{
			relationshipKey: "contacts",
			relationshipID:  "contact_2",
			expected:        expected{expectedID: "00000000"},
		},
		{
			relationshipKey: "groups",
			relationshipID:  "group_2",
			expected:        expected{expectedID: "00000000"},
		},
	}

	if err = m.Transaction(context.Background(), func(txn *Transaction[*testStruct]) (err error) {
		if _, err = txn.New(&a); err != nil {
			return
		}

		if _, err = txn.New(&b); err != nil {
			return
		}

		if _, err = txn.New(&c); err != nil {
			return
		}

		for i, tc := range tcs {
			var cur filterCursor
			f := filters.InverseMatch(tc.relationshipKey, tc.relationshipID)
			if cur, err = newInverseMatchCursor(txn, f); err != nil {
				return
			}

			exp := tc.expected

			var idBytes []byte
			if idBytes, err = cur.Last(); err != exp.expectedErr {
				err = fmt.Errorf("invalid error, expected <%v> and received <%v> (test case #%d)", exp.expectedErr, err, i)
				return
			}

			if id := string(idBytes); id != exp.expectedID {
				err = fmt.Errorf("invalid ID, expected <%s> and received <%s> (test case #%d)", exp.expectedID, id, i)
				return
			}
		}

		return nil
	}); err != nil {
		t.Fatal(err)
	}
}

func Test_inverseMatchCursor_HasForward(t *testing.T) {
	fn := func(c filterCursor, entryID []byte) (value bool, err error) {
		value, err = c.HasForward(entryID)
		return
	}

	testInverseMatchCursorHas(t, fn)
}

func Test_inverseMatchCursor_HasReverse(t *testing.T) {
	fn := func(c filterCursor, entryID []byte) (value bool, err error) {
		return c.HasReverse(entryID)
	}

	testInverseMatchCursorHas(t, fn)
}

func Test_inverseMatchCursor_ForEach(t *testing.T) {
	var (
		m   *Mojura[*testStruct]
		err error
	)

	if m, err = testInit(); err != nil {
		t.Fatal(err)
	}
	defer testTeardown(m, t)

	type expected struct {
		expectedID string
	}

	type testcase struct {
		relationshipKey string
		relationshipID  string
		expected        []expected
	}

	a := makeTestStruct("user_0", "contact_0", "group_3", "1")
	b := makeTestStruct("user_1", "contact_2", "group_2", "2")
	c := makeTestStruct("user_2", "contact_2", "group_1", "3")

	tcs := []testcase{
		{
			relationshipKey: "users",
			relationshipID:  "user_0",
			expected: []expected{
				{expectedID: "00000001"},
				{expectedID: "00000002"},
			},
		},
		{
			relationshipKey: "contacts",
			relationshipID:  "contact_2",
			expected: []expected{
				{expectedID: "00000000"},
			},
		},
		{
			relationshipKey: "groups",
			relationshipID:  "group_2",
			expected: []expected{
				{expectedID: "00000002"},
				{expectedID: "00000000"},
			},
		},
	}

	if err = m.Transaction(context.Background(), func(txn *Transaction[*testStruct]) (err error) {
		if _, err = txn.New(&a); err != nil {
			return
		}

		if _, err = txn.New(&b); err != nil {
			return
		}

		if _, err = txn.New(&c); err != nil {
			return
		}

		for i, tc := range tcs {
			f := filters.InverseMatch(tc.relationshipKey, tc.relationshipID)
			opts := NewFilteringOpts(f)
			var index int
			if err = txn.ForEach(func(entryID string, val *testStruct) (err error) {
				if index > len(tc.expected) {
					return fmt.Errorf("invalid number of entries, received more than the expected %d", len(tc.expected))
				}

				target := tc.expected[index]

				if target.expectedID != val.GetID() {
					return fmt.Errorf("invalid ID, expected <%s> and received <%s>", target.expectedID, val.GetID())
				}

				index++
				return
			}, opts); err != nil {
				return fmt.Errorf("error encountered for row %d: %v", i, err)
			}

			if index != len(tc.expected) {
				return fmt.Errorf("invalid number of entries, received less than the expected %d for row %d", len(tc.expected), i)
			}
		}

		return nil
	}); err != nil {
		t.Fatal(err)
	}
}

func testInverseMatchCursorHas(t *testing.T, fn func(c filterCursor, entryID []byte) (value bool, err error)) {
	type expected struct {
		value bool
		err   error
	}

	type testcase struct {
		relationshipKey string
		relationshipID  string
		entryID         string
		expected        expected
	}

	tcs := []testcase{
		{
			relationshipKey: "users",
			relationshipID:  "user_1",
			entryID:         "00000001",
			expected:        expected{value: false},
		},
		{
			relationshipKey: "contacts",
			relationshipID:  "contact_0",
			entryID:         "00000000",
			expected:        expected{value: false},
		},
		{
			relationshipKey: "groups",
			relationshipID:  "group_1",
			entryID:         "00000002",
			expected:        expected{value: false},
		},
		{
			relationshipKey: "users",
			relationshipID:  "user_2",
			entryID:         "00000001",
			expected:        expected{value: true},
		},
		{
			relationshipKey: "contacts",
			relationshipID:  "contact_1",
			entryID:         "00000000",
			expected:        expected{value: true},
		},
		{
			relationshipKey: "groups",
			relationshipID:  "group_2",
			entryID:         "00000002",
			expected:        expected{value: true},
		},
	}

	testInverseMatchCursor(t, func(txn *Transaction[*testStruct]) (err error) {
		for i, tc := range tcs {
			var cur filterCursor
			f := filters.InverseMatch(tc.relationshipKey, tc.relationshipID)
			if cur, err = newInverseMatchCursor(txn, f); err != nil {
				return
			}

			exp := tc.expected

			var ok bool
			if ok, err = fn(cur, []byte(tc.entryID)); err != exp.err {
				err = fmt.Errorf("invalid error, expected <%v> and received <%v> (test case #%d)", exp.err, err, i)
				return
			}

			if ok != exp.value {
				err = fmt.Errorf("invalid value, expected <%v> and received <%v> (test case #%d)", exp.value, ok, i)
				return
			}
		}

		return
	})
}

func testInverseMatchCursor(t *testing.T, fn func(*Transaction[*testStruct]) error) {
	var (
		m   *Mojura[*testStruct]
		err error
	)

	if m, err = testInit(); err != nil {
		t.Fatal(err)
	}
	defer testTeardown(m, t)

	a := makeTestStruct("user_0", "contact_0", "group_3", "1")
	b := makeTestStruct("user_1", "contact_2", "group_2", "2")
	c := makeTestStruct("user_2", "contact_2", "group_1", "3")

	if err = m.Transaction(context.Background(), func(txn *Transaction[*testStruct]) (err error) {
		if _, err = txn.New(&a); err != nil {
			return
		}

		if _, err = txn.New(&b); err != nil {
			return
		}

		if _, err = txn.New(&c); err != nil {
			return
		}

		return fn(txn)
	}); err != nil {
		t.Fatal(err)
	}
}

func Test_inverseMatchCursor_Hardening(t *testing.T) {
	t.Run("setCursor reuse, SeekForward overflow, and SeekReverse empty bucket", func(t *testing.T) {
		m := newCursorsTestDB(t)
		seedCursorsTestEntriesWithIDs(t, m,
			[]string{"00000000", "00000001", "00000002", "00000003"},
			[]testStruct{
				makeTestStruct("user_0", "c0", "g0", "v0"),
				makeTestStruct("user_1", "c1", "g1", "v1"),
				makeTestStruct("user_2", "c2", "g2", "v2"),
				makeTestStruct("user_3", "c3", "g3", "v3"),
			},
		)
		deleteCursorsTestEntries(t, m, "00000002")
		ensureEmptySubBuckets(t, m, "users", "user_2")

		err := m.ReadTransaction(context.Background(), func(txn *Transaction[*testStruct]) (err error) {
			var cur *inverseMatchCursor[*testStruct]
			if cur, err = newInverseMatchCursor(txn, filters.InverseMatch("users", "user_9")); err != nil {
				return err
			}
			defer cur.teardown()

			var id []byte
			if id, err = cur.First(); err != nil || string(id) != "00000000" {
				t.Fatalf("First() = (%q, %v), want 00000000", string(id), err)
			}

			// Re-seeking the current relationshipID exercises setCursor's fast-path.
			if id, err = cur.SeekForward([]byte("user_0"), []byte("00000000")); err != nil || string(id) != "00000000" {
				t.Fatalf("SeekForward(user_0) = (%q, %v), want 00000000", string(id), err)
			}

			// SeekForward past all entries in user_1 advances to user_3 (skipping empty user_2).
			if id, err = cur.SeekForward([]byte("user_1"), []byte("99999999")); err != nil || string(id) != "00000003" {
				t.Fatalf("SeekForward(user_1, 99999999) = (%q, %v), want 00000003", string(id), err)
			}

			return nil
		})
		if err != nil {
			t.Fatalf("ReadTransaction() failed: %v", err)
		}

		memDB := newCursorsMemTestDB(t)
		seedCursorsTestEntriesWithIDs(t, memDB,
			[]string{"00000000", "00000001", "00000002", "00000003"},
			[]testStruct{
				makeTestStruct("user_0", "c0", "g0", "v0"),
				makeTestStruct("user_1", "c1", "g1", "v1"),
				makeTestStruct("user_2", "c2", "g2", "v2"),
				makeTestStruct("user_3", "c3", "g3", "v3"),
			},
		)
		deleteCursorsTestEntries(t, memDB, "00000002")
		ensureEmptySubBuckets(t, memDB, "users", "user_2")

		err = memDB.ReadTransaction(context.Background(), func(txn *Transaction[*testStruct]) (err error) {
			var cur *inverseMatchCursor[*testStruct]
			if cur, err = newInverseMatchCursor(txn, filters.InverseMatch("users", "user_9")); err != nil {
				return err
			}
			defer cur.teardown()

			// SeekReverse on empty non-target bucket user_2 falls back via setPrevCursor to user_1.
			var id []byte
			if id, err = cur.SeekReverse([]byte("user_2"), []byte("00000000")); err != nil || string(id) != "00000001" {
				t.Fatalf("SeekReverse(user_2, 00000000) = (%q, %v), want 00000001", string(id), err)
			}

			return nil
		})
		if err != nil {
			t.Fatalf("ReadTransaction(memDB) failed: %v", err)
		}
	})

	t.Run("non-bucket keys return Break across traversal and seek", func(t *testing.T) {
		m := newCursorsMemTestDB(t)
		seedCursorsTestEntriesWithIDs(t, m,
			[]string{"00000001"},
			[]testStruct{makeTestStruct("user_1", "c1", "g1", "v1")},
		)

		err := m.Transaction(context.Background(), func(txn *Transaction[*testStruct]) (err error) {
			relBkt, bktErr := txn.getRelationshipBucket([]byte("users"))
			if bktErr != nil {
				return bktErr
			}

			if putErr := relBkt.Put([]byte("00_leaf"), []byte("v")); putErr != nil {
				return putErr
			}

			if putErr := relBkt.Put([]byte("zz_leaf"), []byte("v")); putErr != nil {
				return putErr
			}

			return nil
		})
		if err != nil {
			t.Fatalf("seed leaf keys failed: %v", err)
		}

		err = m.ReadTransaction(context.Background(), func(txn *Transaction[*testStruct]) (err error) {
			var cur *inverseMatchCursor[*testStruct]
			if cur, err = newInverseMatchCursor(txn, filters.InverseMatch("users", "user_9")); err != nil {
				return err
			}
			defer cur.teardown()

			if _, err = cur.First(); err != Break {
				t.Fatalf("First() on leading leaf key = %v, want Break", err)
			}

			if _, err = cur.Last(); err != Break {
				t.Fatalf("Last() on trailing leaf key = %v, want Break", err)
			}

			if _, err = cur.SeekForward([]byte("00_leaf"), []byte("00000000")); err != Break {
				t.Fatalf("SeekForward(00_leaf) = %v, want Break", err)
			}

			if _, err = cur.SeekReverse([]byte("zz_leaf"), []byte("00000000")); err != Break {
				t.Fatalf("SeekReverse(zz_leaf) = %v, want Break", err)
			}

			var id []byte
			if id, err = cur.SeekForward([]byte("user_1"), []byte("00000000")); err != nil || string(id) != "00000001" {
				t.Fatalf("SeekForward(user_1) = (%q, %v), want 00000001", string(id), err)
			}

			// Advancing Next into zz_leaf hits setNextCursor's nil bucket guard.
			if _, err = cur.Next(); err != Break {
				t.Fatalf("Next() into zz_leaf = %v, want Break", err)
			}

			if id, err = cur.SeekReverse([]byte("user_1"), []byte("00000001")); err != nil || string(id) != "00000001" {
				t.Fatalf("SeekReverse(user_1) = (%q, %v), want 00000001", string(id), err)
			}

			// Stepping Prev into 00_leaf hits setPrevCursor's nil bucket guard.
			if _, err = cur.Prev(); err != Break {
				t.Fatalf("Prev() into 00_leaf = %v, want Break", err)
			}

			return nil
		})
		if err != nil {
			t.Fatalf("ReadTransaction() failed: %v", err)
		}
	})

	t.Run("missing target bucket and empty sub-buckets on mem backend", func(t *testing.T) {
		m := newCursorsMemTestDB(t)
		seedCursorsTestEntriesWithIDs(t, m,
			[]string{"00000001", "00000002", "00000003"},
			[]testStruct{
				makeTestStruct("user_1", "c1", "g1", "v1"),
				makeTestStruct("user_2", "c2", "g2", "v2"),
				makeTestStruct("user_3", "c3", "g3", "v3"),
			},
		)

		err := m.ReadTransaction(context.Background(), func(txn *Transaction[*testStruct]) (err error) {
			var cur *inverseMatchCursor[*testStruct]
			if cur, err = newInverseMatchCursor(txn, filters.InverseMatch("users", "user_missing")); err != nil {
				return err
			}
			defer cur.teardown()

			var ok bool
			if ok, err = cur.HasForward([]byte("00000001")); err != nil || !ok {
				t.Fatalf("HasForward(missing target) = (%v, %v), want (true, nil)", ok, err)
			}

			if ok, err = cur.HasReverse([]byte("00000002")); err != nil || !ok {
				t.Fatalf("HasReverse(missing target) = (%v, %v), want (true, nil)", ok, err)
			}

			return nil
		})
		if err != nil {
			t.Fatalf("ReadTransaction(missing target) failed: %v", err)
		}

		deleteCursorsTestEntries(t, m, "00000001", "00000003")
		ensureEmptySubBuckets(t, m, "users", "user_1", "user_3")

		err = m.ReadTransaction(context.Background(), func(txn *Transaction[*testStruct]) (err error) {
			var cur *inverseMatchCursor[*testStruct]
			if cur, err = newInverseMatchCursor(txn, filters.InverseMatch("users", "user_9")); err != nil {
				return err
			}
			defer cur.teardown()

			var id []byte
			if id, err = cur.First(); err != nil || string(id) != "00000002" {
				t.Fatalf("First() skipping empty sub-bucket = (%q, %v), want 00000002", string(id), err)
			}

			if id, err = cur.Last(); err != nil || string(id) != "00000002" {
				t.Fatalf("Last() skipping empty sub-bucket = (%q, %v), want 00000002", string(id), err)
			}

			return nil
		})
		if err != nil {
			t.Fatalf("ReadTransaction(mixed empty) failed: %v", err)
		}

		deleteCursorsTestEntries(t, m, "00000002")
		ensureEmptySubBuckets(t, m, "users", "user_2")

		err = m.ReadTransaction(context.Background(), func(txn *Transaction[*testStruct]) (err error) {
			var cur *inverseMatchCursor[*testStruct]
			if cur, err = newInverseMatchCursor(txn, filters.InverseMatch("users", "user_9")); err != nil {
				return err
			}
			defer cur.teardown()

			if _, err = cur.First(); err != Break {
				t.Fatalf("First() on all-empty sub-buckets = %v, want Break", err)
			}

			if _, err = cur.Last(); err != Break {
				t.Fatalf("Last() on all-empty sub-buckets = %v, want Break", err)
			}

			return nil
		})
		if err != nil {
			t.Fatalf("ReadTransaction(all-empty) failed: %v", err)
		}
	})
}
