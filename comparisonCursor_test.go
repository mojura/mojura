package mojura

import (
	"context"
	"errors"
	"fmt"
	"testing"

	"github.com/mojura/mojura/filters"
)

func Test_comparisonCursor_SeekForward(t *testing.T) {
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

		isMatch  filters.ComparisonFn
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
			isMatch: func(relationshipID string) (ok bool, err error) {
				ok = relationshipID != "user_2"
				return
			},
			expected: expected{expectedID: "00000000"},
		},
		{
			relationshipKey: "contacts",
			relationshipID:  "contact_2",
			seekID:          "00000001",
			isMatch: func(relationshipID string) (ok bool, err error) {
				ok = relationshipID != "contact_2"
				return
			},
			expected: expected{expectedErr: Break},
		},
		{
			relationshipKey: "groups",
			relationshipID:  "group_1",
			seekID:          "00000002",
			isMatch: func(relationshipID string) (ok bool, err error) {
				ok = relationshipID != "group_2"
				return
			},
			expected: expected{expectedID: "00000002"},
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
			var cur *comparisonCursor[*testStruct]
			f := filters.Comparison(tc.relationshipKey, tc.isMatch)
			if cur, err = newKeyComparisonCursor(txn, f); err != nil {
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

func Test_comparisonCursor_SeekReverse(t *testing.T) {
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

		isMatch  filters.ComparisonFn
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
			isMatch: func(relationshipID string) (ok bool, err error) {
				ok = relationshipID != "user_2"
				return
			},
			expected: expected{expectedID: "00000001"},
		},
		{
			relationshipKey: "contacts",
			relationshipID:  "contact_2",
			seekID:          "00000001",
			isMatch: func(relationshipID string) (ok bool, err error) {
				ok = relationshipID != "contact_2"
				return
			},
			expected: expected{expectedID: "00000000"},
		},
		{
			relationshipKey: "groups",
			relationshipID:  "group_1",
			seekID:          "00000002",
			isMatch: func(relationshipID string) (ok bool, err error) {
				ok = relationshipID != "group_2"
				return
			},
			expected: expected{expectedID: "00000002"},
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
			var cur *comparisonCursor[*testStruct]
			f := filters.Comparison(tc.relationshipKey, tc.isMatch)
			if cur, err = newKeyComparisonCursor(txn, f); err != nil {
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

func Test_comparisonCursor_First(t *testing.T) {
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
		isMatch         filters.ComparisonFn
		expected        expected
	}

	a := makeTestStruct("user_0", "contact_0", "group_3", "1")
	b := makeTestStruct("user_1", "contact_2", "group_2", "2")
	c := makeTestStruct("user_2", "contact_2", "group_1", "3")

	tcs := []testcase{
		{
			relationshipKey: "users",
			isMatch: func(relationshipID string) (ok bool, err error) {
				ok = relationshipID != "user_2"
				return
			},
			expected: expected{expectedID: "00000000"},
		},
		{
			relationshipKey: "contacts",
			isMatch: func(relationshipID string) (ok bool, err error) {
				ok = relationshipID != "contact_2"
				return
			},
			expected: expected{expectedID: "00000000"},
		},
		{
			relationshipKey: "groups",
			isMatch: func(relationshipID string) (ok bool, err error) {
				ok = relationshipID != "group_2"
				return
			},
			expected: expected{expectedID: "00000002"},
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
			var cur *comparisonCursor[*testStruct]
			f := filters.Comparison(tc.relationshipKey, tc.isMatch)
			if cur, err = newKeyComparisonCursor(txn, f); err != nil {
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

func Test_comparisonCursor_First_with_deletion(t *testing.T) {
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
		isMatch         filters.ComparisonFn
		expected        expected
	}

	a := makeTestStruct("user_0", "contact_0", "group_3", "1")
	b := makeTestStruct("user_1", "contact_2", "group_2", "2")
	c := makeTestStruct("user_2", "contact_2", "group_1", "3")

	tcs := []testcase{
		{
			relationshipKey: "users",
			isMatch: func(relationshipID string) (ok bool, err error) {
				ok = relationshipID != "user_2"
				return
			},
			expected: expected{expectedID: "00000001"},
		},
		{
			relationshipKey: "contacts",
			isMatch: func(relationshipID string) (ok bool, err error) {
				ok = relationshipID != "contact_0"
				return
			},
			expected: expected{expectedID: "00000001"},
		},
		{
			relationshipKey: "groups",
			isMatch: func(relationshipID string) (ok bool, err error) {
				ok = relationshipID != "group_2"
				return
			},
			expected: expected{expectedID: "00000002"},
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

		if _, err = txn.Delete("00000000"); err != nil {
			return
		}

		for i, tc := range tcs {
			var cur *comparisonCursor[*testStruct]
			f := filters.Comparison(tc.relationshipKey, tc.isMatch)
			if cur, err = newKeyComparisonCursor(txn, f); err != nil {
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

func Test_comparisonCursor_Next(t *testing.T) {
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
		isMatch         filters.ComparisonFn
		expected        []expected
	}

	a := makeTestStruct("user_0", "contact_0", "group_3", "1")
	b := makeTestStruct("user_1", "contact_2", "group_2", "2")
	c := makeTestStruct("user_2", "contact_2", "group_1", "3")

	tcs := []testcase{
		{
			relationshipKey: "users",
			isMatch: func(relationshipID string) (ok bool, err error) {
				ok = relationshipID != "user_2"
				return
			},
			expected: []expected{
				{expectedID: "00000000"},
				{expectedID: "00000001"},
				{expectedErr: Break},
			},
		},
		{
			relationshipKey: "contacts",
			isMatch: func(relationshipID string) (ok bool, err error) {
				ok = relationshipID != "contact_2"
				return
			},
			expected: []expected{
				{expectedID: "00000000"},
				{expectedErr: Break},
			},
		},
		{
			relationshipKey: "groups",
			isMatch: func(relationshipID string) (ok bool, err error) {
				ok = relationshipID != "group_2"
				return
			},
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
			var cur *comparisonCursor[*testStruct]
			f := filters.Comparison(tc.relationshipKey, tc.isMatch)
			if cur, err = newKeyComparisonCursor(txn, f); err != nil {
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

func Test_comparisonCursor_Prev(t *testing.T) {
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
		isMatch         filters.ComparisonFn
		expected        []expected
	}

	a := makeTestStruct("user_0", "contact_0", "group_3", "1")
	b := makeTestStruct("user_1", "contact_2", "group_2", "2")
	c := makeTestStruct("user_2", "contact_2", "group_1", "3")

	tcs := []testcase{
		{
			relationshipKey: "users",
			isMatch: func(relationshipID string) (ok bool, err error) {
				ok = relationshipID != "user_2"
				return
			},
			expected: []expected{
				{expectedID: "00000001"},
				{expectedID: "00000000"},
				{expectedErr: Break},
			},
		},
		{
			relationshipKey: "contacts",
			isMatch: func(relationshipID string) (ok bool, err error) {
				ok = relationshipID != "contact_2"
				return
			},
			expected: []expected{
				{expectedID: "00000000"},
				{expectedErr: Break},
			},
		},
		{
			relationshipKey: "groups",
			isMatch: func(relationshipID string) (ok bool, err error) {
				ok = relationshipID != "group_2"
				return
			},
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
			var cur *comparisonCursor[*testStruct]
			f := filters.Comparison(tc.relationshipKey, tc.isMatch)
			if cur, err = newKeyComparisonCursor(txn, f); err != nil {
				return
			}

			for j, exp := range tc.expected {
				fn := cur.Prev
				if j == 0 {
					fn = cur.Last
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

func Test_comparisonCursor_Last(t *testing.T) {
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
		isMatch         filters.ComparisonFn
		expected        expected
	}

	a := makeTestStruct("user_0", "contact_0", "group_3", "1")
	b := makeTestStruct("user_1", "contact_2", "group_2", "2")
	c := makeTestStruct("user_2", "contact_2", "group_1", "3")

	tcs := []testcase{
		{
			relationshipKey: "users",
			isMatch: func(relationshipID string) (ok bool, err error) {
				ok = relationshipID != "user_2"
				return
			},
			expected: expected{expectedID: "00000001"},
		},
		{
			relationshipKey: "contacts",
			isMatch: func(relationshipID string) (ok bool, err error) {
				ok = relationshipID != "contact_2"
				return
			},
			expected: expected{expectedID: "00000000"},
		},
		{
			relationshipKey: "groups",
			isMatch: func(relationshipID string) (ok bool, err error) {
				ok = relationshipID != "group_2"
				return
			},
			expected: expected{expectedID: "00000000"},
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
			var cur *comparisonCursor[*testStruct]
			f := filters.Comparison(tc.relationshipKey, tc.isMatch)
			if cur, err = newKeyComparisonCursor(txn, f); err != nil {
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

func Test_comparisonCursor_Last_with_deletion(t *testing.T) {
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
		isMatch         filters.ComparisonFn
		expected        expected
	}

	a := makeTestStruct("user_0", "contact_0", "group_3", "1")
	b := makeTestStruct("user_1", "contact_2", "group_2", "2")
	c := makeTestStruct("user_2", "contact_2", "group_1", "3")

	tcs := []testcase{
		{
			relationshipKey: "users",
			isMatch: func(relationshipID string) (ok bool, err error) {
				ok = relationshipID != "user_2"
				return
			},
			expected: expected{expectedID: "00000000"},
		},
		{
			relationshipKey: "contacts",
			isMatch: func(relationshipID string) (ok bool, err error) {
				ok = relationshipID != "contact_2"
				return
			},
			expected: expected{expectedID: "00000000"},
		},
		{
			relationshipKey: "groups",
			isMatch: func(relationshipID string) (ok bool, err error) {
				ok = relationshipID == "group_2"
				return
			},
			expected: expected{expectedErr: Break},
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

		if _, err = txn.Delete("00000001"); err != nil {
			return
		}

		for i, tc := range tcs {
			var cur *comparisonCursor[*testStruct]
			f := filters.Comparison(tc.relationshipKey, tc.isMatch)
			if cur, err = newKeyComparisonCursor(txn, f); err != nil {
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

func Test_comparisonCursor_HasForward(t *testing.T) {
	fn := func(c *comparisonCursor[*testStruct], entryID []byte) (value bool, err error) {
		return c.HasForward(entryID)
	}

	testComparisonCursorHas(t, fn)
}

func Test_comparisonCursor_HasReverse(t *testing.T) {
	fn := func(c *comparisonCursor[*testStruct], entryID []byte) (value bool, err error) {
		return c.HasReverse(entryID)
	}

	testComparisonCursorHas(t, fn)
}

func testComparisonCursorHas(t *testing.T, fn func(c *comparisonCursor[*testStruct], entryID []byte) (value bool, err error)) {
	type expected struct {
		value bool
		err   error
	}

	type testcase struct {
		relationshipKey string
		isMatch         filters.ComparisonFn
		entryID         string
		expected        expected
	}

	tcs := []testcase{
		{
			relationshipKey: "users",
			isMatch: func(relationshipID string) (ok bool, err error) {
				ok = relationshipID == "user_1"
				return
			},
			entryID:  "00000001",
			expected: expected{value: true},
		},
		{
			relationshipKey: "users",
			isMatch: func(relationshipID string) (ok bool, err error) {
				ok = relationshipID == "user_2"
				return
			},
			entryID:  "00000001",
			expected: expected{value: false},
		},
		{
			relationshipKey: "contacts",
			isMatch: func(relationshipID string) (ok bool, err error) {
				ok = relationshipID == "contact_2"
				return
			},
			entryID:  "00000000",
			expected: expected{value: false},
		},
		{
			relationshipKey: "contacts",
			isMatch: func(relationshipID string) (ok bool, err error) {
				ok = relationshipID == "contact_2"
				return
			},
			entryID:  "00000001",
			expected: expected{value: true},
		},
		{
			relationshipKey: "contacts",
			isMatch: func(relationshipID string) (ok bool, err error) {
				ok = relationshipID == "contact_2"
				return
			},
			entryID:  "00000002",
			expected: expected{value: true},
		},
		{
			relationshipKey: "groups",
			isMatch: func(relationshipID string) (ok bool, err error) {
				ok = relationshipID == "group_1"
				return
			},
			entryID:  "00000002",
			expected: expected{value: true},
		},
		{
			relationshipKey: "groups",
			isMatch: func(relationshipID string) (ok bool, err error) {
				ok = relationshipID == "group_1"
				return
			},
			entryID:  "00000001",
			expected: expected{value: false},
		},
	}

	testComparisonCursor(t, func(txn *Transaction[*testStruct]) (err error) {
		for i, tc := range tcs {
			var cur *comparisonCursor[*testStruct]
			f := filters.Comparison(tc.relationshipKey, tc.isMatch)
			if cur, err = newKeyComparisonCursor(txn, f); err != nil {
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

func testComparisonCursor(t *testing.T, fn func(*Transaction[*testStruct]) error) {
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

func Test_comparisonCursor_Hardening(t *testing.T) {
	t.Run("empty relationship bucket and all-empty sub-buckets", func(t *testing.T) {
		m := newCursorsTestDB(t)
		err := m.ReadTransaction(context.Background(), func(txn *Transaction[*testStruct]) (err error) {
			var cur *comparisonCursor[*testStruct]
			if cur, err = newKeyComparisonCursor(txn, filters.Comparison("users", nil)); err != nil {
				return err
			}
			defer cur.teardown()

			if _, err = cur.First(); err != Break {
				t.Fatalf("First() on empty relationship bucket = %v, want Break", err)
			}

			if _, err = cur.Last(); err != Break {
				t.Fatalf("Last() on empty relationship bucket = %v, want Break", err)
			}

			return nil
		})
		if err != nil {
			t.Fatalf("ReadTransaction(empty) failed: %v", err)
		}

		// Create non-empty entries, delete them, and ensure sub-buckets exist but are all empty.
		seedCursorsTestEntriesWithIDs(t, m,
			[]string{"00000001", "00000002"},
			[]testStruct{
				makeTestStruct("user_1", "c1", "g1", "v1"),
				makeTestStruct("user_2", "c2", "g2", "v2"),
			},
		)
		deleteCursorsTestEntries(t, m, "00000001", "00000002")
		ensureEmptySubBuckets(t, m, "users", "user_1", "user_2")

		err = m.ReadTransaction(context.Background(), func(txn *Transaction[*testStruct]) (err error) {
			var cur *comparisonCursor[*testStruct]
			if cur, err = newKeyComparisonCursor(txn, filters.Comparison("users", nil)); err != nil {
				return err
			}
			defer cur.teardown()

			if _, err = cur.First(); err != Break {
				t.Fatalf("First() on all-empty sub-buckets = %v, want Break", err)
			}

			if _, err = cur.Last(); err != Break {
				t.Fatalf("Last() on all-empty sub-buckets = %v, want Break", err)
			}

			if _, err = cur.SeekReverse([]byte("user_2"), []byte("00000000")); err != Break {
				t.Fatalf("SeekReverse() on all-empty sub-buckets = %v, want Break", err)
			}

			return nil
		})
		if err != nil {
			t.Fatalf("ReadTransaction(all-empty) failed: %v", err)
		}
	})

	t.Run("range boundaries, SeekForward, SeekReverse, nextBucket, prevBucket", func(t *testing.T) {
		m := newCursorsTestDB(t)
		seedCursorsTestEntriesWithIDs(t, m,
			[]string{"00000001", "00000002", "00000003", "00000004"},
			[]testStruct{
				makeTestStruct("user_1", "c1", "g1", "v1"),
				makeTestStruct("user_1", "c1", "g1", "v2"),
				makeTestStruct("user_3", "c3", "g3", "v3"),
				makeTestStruct("user_5", "c5", "g5", "v5"),
			},
		)

		err := m.ReadTransaction(context.Background(), func(txn *Transaction[*testStruct]) (err error) {
			var (
				unbounded *comparisonCursor[*testStruct]
				bounded   *comparisonCursor[*testStruct]
				emptyMid  *comparisonCursor[*testStruct]
				bktKey    []byte
				id        []byte
			)

			if unbounded, err = newKeyComparisonCursor(txn, filters.Comparison("users", nil)); err != nil {
				return err
			}
			defer unbounded.teardown()

			// nextBucket and prevBucket on unpositioned cursor (cur == nil).
			if bktKey, err = unbounded.nextBucket(); err != nil || string(bktKey) != "user_1" {
				t.Fatalf("nextBucket() with nil cur = (%q, %v), want user_1", string(bktKey), err)
			}

			if bktKey, err = unbounded.prevBucket(); err != nil || string(bktKey) != "user_5" {
				t.Fatalf("prevBucket() with nil cur = (%q, %v), want user_5", string(bktKey), err)
			}

			// SeekForward past all entries in last bucket hits setNextCursor Break.
			if _, err = unbounded.SeekForward([]byte("user_5"), []byte("99999999")); err != Break {
				t.Fatalf("SeekForward(user_5, 99999999) = %v, want Break", err)
			}

			// Bounded range [user_2, user_4] contains user_3 only; user_2 and user_4 are absent.
			if bounded, err = newKeyComparisonCursor(txn, filters.Range("users", "user_2", "user_4")); err != nil {
				return err
			}
			defer bounded.teardown()

			// SeekForward for missing user_4 lands via setCursor on user_5 (> rangeEnd) -> Break.
			if _, err = bounded.SeekForward([]byte("user_4"), []byte("00000000")); err != Break {
				t.Fatalf("bounded.SeekForward(user_4) = %v, want Break", err)
			}

			// SeekReverse with relationshipID > rangeEnd falls back to c.last() -> 00000003.
			if id, err = bounded.SeekReverse([]byte("user_9"), []byte("00000000")); err != nil || string(id) != "00000003" {
				t.Fatalf("bounded.SeekReverse(user_9) = (%q, %v), want 00000003", string(id), err)
			}

			// SeekReverse with relationshipID <= rangeEnd (user_4) where setCursor lands on user_5 (> rangeEnd)
			// triggers !c.rangeEndCheck() -> c.last() -> 00000003.
			if id, err = bounded.SeekReverse([]byte("user_4"), []byte("00000000")); err != nil || string(id) != "00000003" {
				t.Fatalf("bounded.SeekReverse(user_4) = (%q, %v), want 00000003", string(id), err)
			}

			// Defensive range check inside next() and prev() when cursor is positioned out of range.
			if err = bounded.setCursor([]byte("user_1")); err != nil {
				return err
			}

			bounded.cur.First()
			if _, err = bounded.next(); err != Break {
				t.Fatalf("next() on out-of-range bucket = %v, want Break", err)
			}

			bounded.cur.Last()
			if _, err = bounded.prev(); err != Break {
				t.Fatalf("prev() on out-of-range bucket = %v, want Break", err)
			}

			// Empty range [user_2, user_2] where user_3 exists.
			if emptyMid, err = newKeyComparisonCursor(txn, filters.Range("users", "user_2", "user_2")); err != nil {
				return err
			}
			defer emptyMid.teardown()

			if _, err = emptyMid.SeekForward([]byte("user_0"), []byte("00000000")); err != Break {
				t.Fatalf("emptyMid.SeekForward(user_0) = %v, want Break", err)
			}

			if _, err = emptyMid.SeekReverse([]byte("user_9"), []byte("00000000")); err != Break {
				t.Fatalf("emptyMid.SeekReverse(user_9) = %v, want Break", err)
			}

			if _, err = emptyMid.SeekReverse([]byte("user_2"), []byte("00000000")); err != Break {
				t.Fatalf("emptyMid.SeekReverse(user_2) = %v, want Break", err)
			}

			return nil
		})
		if err != nil {
			t.Fatalf("ReadTransaction() failed: %v", err)
		}
	})

	t.Run("non-bucket keys return Break", func(t *testing.T) {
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
			var cur *comparisonCursor[*testStruct]
			if cur, err = newKeyComparisonCursor(txn, filters.Comparison("users", nil)); err != nil {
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

			var id []byte
			if id, err = cur.SeekForward([]byte("user_1"), []byte("00000000")); err != nil || string(id) != "00000001" {
				t.Fatalf("SeekForward(user_1) = (%q, %v), want 00000001", string(id), err)
			}

			if _, err = cur.Next(); err != Break {
				t.Fatalf("Next() into zz_leaf = %v, want Break", err)
			}

			if id, err = cur.SeekReverse([]byte("user_1"), []byte("00000001")); err != nil || string(id) != "00000001" {
				t.Fatalf("SeekReverse(user_1) = (%q, %v), want 00000001", string(id), err)
			}

			if _, err = cur.Prev(); err != Break {
				t.Fatalf("Prev() into 00_leaf = %v, want Break", err)
			}

			return nil
		})
		if err != nil {
			t.Fatalf("ReadTransaction() failed: %v", err)
		}
	})

	t.Run("mid-loop context cancel and callback errors", func(t *testing.T) {
		m := newCursorsTestDB(t)
		seedCursorsTestEntriesWithIDs(t, m,
			[]string{"00000000", "00000001", "00000002"},
			[]testStruct{
				makeTestStruct("user_0", "c0", "g0", "v0"),
				makeTestStruct("user_1", "c1", "g1", "v1"),
				makeTestStruct("user_2", "c2", "g2", "v2"),
			},
		)

		err := m.ReadTransaction(context.Background(), func(txn *Transaction[*testStruct]) (err error) {
			// prevUntilMatch mid-loop cancel.
			ctx1, cancel1 := context.WithCancel(context.Background())
			cancelTxn1 := *txn
			cancelTxn1.cc = newContextContainer(ctx1)
			defer cancelTxn1.cc.Close()

			var cur1 *comparisonCursor[*testStruct]
			cur1, err = newKeyComparisonCursor(&cancelTxn1, filters.Comparison("users", func(string) (bool, error) {
				cancel1()
				return false, nil
			}))
			if err != nil {
				return err
			}
			defer cur1.teardown()

			if _, err = cur1.Last(); !errors.Is(err, context.Canceled) {
				t.Fatalf("Last() mid-loop cancel = %v, want context.Canceled", err)
			}

			// hasForward mid-loop cancel.
			ctx2, cancel2 := context.WithCancel(context.Background())
			cancelTxn2 := *txn
			cancelTxn2.cc = newContextContainer(ctx2)
			defer cancelTxn2.cc.Close()

			var cur2 *comparisonCursor[*testStruct]
			cur2, err = newKeyComparisonCursor(&cancelTxn2, filters.Comparison("users", func(string) (bool, error) {
				cancel2()
				return true, nil
			}))
			if err != nil {
				return err
			}
			defer cur2.teardown()

			if _, err = cur2.HasForward([]byte("00000002")); !errors.Is(err, context.Canceled) {
				t.Fatalf("HasForward() mid-loop cancel = %v, want context.Canceled", err)
			}

			// hasReverse mid-loop cancel.
			ctx3, cancel3 := context.WithCancel(context.Background())
			cancelTxn3 := *txn
			cancelTxn3.cc = newContextContainer(ctx3)
			defer cancelTxn3.cc.Close()

			var cur3 *comparisonCursor[*testStruct]
			cur3, err = newKeyComparisonCursor(&cancelTxn3, filters.Comparison("users", func(string) (bool, error) {
				cancel3()
				return true, nil
			}))
			if err != nil {
				return err
			}
			defer cur3.teardown()

			if _, err = cur3.HasReverse([]byte("00000000")); !errors.Is(err, context.Canceled) {
				t.Fatalf("HasReverse() mid-loop cancel = %v, want context.Canceled", err)
			}

			// Callback errors on Next, Prev, SeekForward, SeekReverse.
			var (
				wantErr = errors.New("comparison failed")
				fail    bool
				curErr  *comparisonCursor[*testStruct]
			)

			curErr, err = newKeyComparisonCursor(txn, filters.Comparison("users", func(string) (bool, error) {
				if fail {
					return false, wantErr
				}

				return true, nil
			}))
			if err != nil {
				return err
			}
			defer curErr.teardown()

			if _, err = curErr.First(); err != nil {
				return err
			}

			fail = true
			if _, err = curErr.Next(); !errors.Is(err, wantErr) {
				t.Fatalf("Next() callback err = %v, want %v", err, wantErr)
			}

			fail = false
			if _, err = curErr.Last(); err != nil {
				return err
			}

			fail = true
			if _, err = curErr.Prev(); !errors.Is(err, wantErr) {
				t.Fatalf("Prev() callback err = %v, want %v", err, wantErr)
			}

			if _, err = curErr.SeekForward([]byte("user_0"), []byte("00000000")); !errors.Is(err, wantErr) {
				t.Fatalf("SeekForward() callback err = %v, want %v", err, wantErr)
			}

			if _, err = curErr.SeekReverse([]byte("user_2"), []byte("00000002")); !errors.Is(err, wantErr) {
				t.Fatalf("SeekReverse() callback err = %v, want %v", err, wantErr)
			}

			return nil
		})
		if err != nil {
			t.Fatalf("ReadTransaction() failed: %v", err)
		}
	})

	t.Run("empty sub-buckets and bounded range on mem backend", func(t *testing.T) {
		m := newCursorsMemTestDB(t)
		seedCursorsTestEntriesWithIDs(t, m,
			[]string{"00000001", "00000002"},
			[]testStruct{
				makeTestStruct("user_1", "c1", "g1", "v1"),
				makeTestStruct("user_2", "c2", "g2", "v2"),
			},
		)
		deleteCursorsTestEntries(t, m, "00000001", "00000002")
		ensureEmptySubBuckets(t, m, "users", "user_1", "user_2")

		err := m.ReadTransaction(context.Background(), func(txn *Transaction[*testStruct]) (err error) {
			var cur *comparisonCursor[*testStruct]
			if cur, err = newKeyComparisonCursor(txn, filters.Comparison("users", nil)); err != nil {
				return err
			}
			defer cur.teardown()

			if _, err = cur.First(); err != Break {
				t.Fatalf("First() on all-empty sub-buckets = %v, want Break", err)
			}

			if _, err = cur.Last(); err != Break {
				t.Fatalf("Last() on all-empty sub-buckets = %v, want Break", err)
			}

			if _, err = cur.SeekReverse([]byte("user_2"), []byte("00000000")); err != Break {
				t.Fatalf("SeekReverse() on all-empty sub-buckets = %v, want Break", err)
			}

			return nil
		})
		if err != nil {
			t.Fatalf("ReadTransaction(all-empty) failed: %v", err)
		}

		seedCursorsTestEntriesWithIDs(t, m,
			[]string{"00000001", "00000002", "00000003", "00000004", "00000005"},
			[]testStruct{
				makeTestStruct("user_1", "c1", "g1", "v1"),
				makeTestStruct("user_2", "c2", "g2", "v2"),
				makeTestStruct("user_3", "c3", "g3", "v3"),
				makeTestStruct("user_4", "c4", "g4", "v4"),
				makeTestStruct("user_5", "c5", "g5", "v5"),
			},
		)
		deleteCursorsTestEntries(t, m, "00000002", "00000004")
		ensureEmptySubBuckets(t, m, "users", "user_2", "user_4")

		err = m.ReadTransaction(context.Background(), func(txn *Transaction[*testStruct]) (err error) {
			var (
				unbounded      *comparisonCursor[*testStruct]
				bounded        *comparisonCursor[*testStruct]
				emptyRangeHead *comparisonCursor[*testStruct]
				emptyRangeTail *comparisonCursor[*testStruct]
				id             []byte
			)

			if unbounded, err = newKeyComparisonCursor(txn, filters.Comparison("users", nil)); err != nil {
				return err
			}
			defer unbounded.teardown()

			if id, err = unbounded.SeekForward([]byte("user_2"), []byte("00000000")); err != nil || string(id) != "00000003" {
				t.Fatalf("SeekForward(user_2) = (%q, %v), want 00000003", string(id), err)
			}

			if id, err = unbounded.SeekReverse([]byte("user_4"), []byte("00000000")); err != nil || string(id) != "00000003" {
				t.Fatalf("SeekReverse(user_4) = (%q, %v), want 00000003", string(id), err)
			}

			if bounded, err = newKeyComparisonCursor(txn, filters.Range("users", "user_2", "user_4")); err != nil {
				return err
			}
			defer bounded.teardown()

			if id, err = bounded.First(); err != nil || string(id) != "00000003" {
				t.Fatalf("bounded.First() = (%q, %v), want 00000003", string(id), err)
			}

			if id, err = bounded.Last(); err != nil || string(id) != "00000003" {
				t.Fatalf("bounded.Last() = (%q, %v), want 00000003", string(id), err)
			}

			if emptyRangeHead, err = newKeyComparisonCursor(txn, filters.Range("users", "user_2", "user_2")); err != nil {
				return err
			}
			defer emptyRangeHead.teardown()

			if _, err = emptyRangeHead.First(); err != Break {
				t.Fatalf("emptyRangeHead.First() = %v, want Break", err)
			}

			if emptyRangeTail, err = newKeyComparisonCursor(txn, filters.Range("users", "user_4", "user_4")); err != nil {
				return err
			}
			defer emptyRangeTail.teardown()

			if _, err = emptyRangeTail.Last(); err != Break {
				t.Fatalf("emptyRangeTail.Last() = %v, want Break", err)
			}

			if _, err = emptyRangeTail.SeekReverse([]byte("user_4"), []byte("00000000")); err != Break {
				t.Fatalf("emptyRangeTail.SeekReverse(user_4) = %v, want Break", err)
			}

			return nil
		})
		if err != nil {
			t.Fatalf("ReadTransaction(mixed) failed: %v", err)
		}
	})
}
