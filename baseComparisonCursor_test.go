package mojura

import (
	"context"
	stderrors "errors"
	"fmt"
	"testing"

	"github.com/mojura/mojura/filters"
)

func Test_baseComparisonCursor_SeekForward(t *testing.T) {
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
		relationshipID string
		seekID         string

		isMatch  filters.ComparisonFn
		expected expected
	}

	a := makeTestStruct("user_0", "contact_0", "group_3", "1")
	b := makeTestStruct("user_1", "contact_2", "group_2", "2")
	c := makeTestStruct("user_2", "contact_2", "group_1", "3")

	tcs := []testcase{
		{
			relationshipID: "user_0",
			seekID:         "00000000",
			isMatch: func(relationshipID string) (ok bool, err error) {
				ok = relationshipID != "00000000"
				return
			},
			expected: expected{expectedID: "00000001"},
		},
		{
			relationshipID: "user_0",
			seekID:         "00000000",
			isMatch: func(relationshipID string) (ok bool, err error) {
				ok = relationshipID != "00000001"
				return
			},
			expected: expected{expectedID: "00000000"},
		},
		{
			relationshipID: "user_0",
			seekID:         "00000001",
			isMatch: func(relationshipID string) (ok bool, err error) {
				ok = relationshipID != "00000000"
				return
			},
			expected: expected{expectedID: "00000001"},
		},
		{
			relationshipID: "user_0",
			seekID:         "00000001",
			isMatch: func(relationshipID string) (ok bool, err error) {
				ok = relationshipID != "00000001"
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
			var cur *baseComparisonCursor[*testStruct]
			f := filters.Comparison("", tc.isMatch)
			if cur, err = newBaseComparisonCursor(txn, f); err != nil {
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

func Test_baseComparisonCursor_SeekReverse(t *testing.T) {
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
		seekID string

		isMatch  filters.ComparisonFn
		expected expected
	}

	a := makeTestStruct("user_0", "contact_0", "group_3", "1")
	b := makeTestStruct("user_1", "contact_2", "group_2", "2")
	c := makeTestStruct("user_2", "contact_2", "group_1", "3")

	tcs := []testcase{
		{
			seekID: "00000002",
			isMatch: func(relationshipID string) (ok bool, err error) {
				ok = relationshipID != "00000002"
				return
			},
			expected: expected{expectedID: "00000001"},
		},
		{
			seekID: "00000002",
			isMatch: func(relationshipID string) (ok bool, err error) {
				ok = relationshipID != "00000001"
				return
			},
			expected: expected{expectedID: "00000002"},
		},
		{
			seekID: "00000001",
			isMatch: func(relationshipID string) (ok bool, err error) {
				ok = relationshipID != "00000002"
				return
			},
			expected: expected{expectedID: "00000001"},
		},
		{
			seekID: "00000001",
			isMatch: func(relationshipID string) (ok bool, err error) {
				ok = relationshipID != "00000001"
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
			var cur *baseComparisonCursor[*testStruct]
			f := filters.Comparison("", tc.isMatch)
			if cur, err = newBaseComparisonCursor(txn, f); err != nil {
				return
			}

			exp := tc.expected

			var idBytes []byte
			if idBytes, err = cur.SeekReverse(nil, []byte(tc.seekID)); err != exp.expectedErr {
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

func Test_baseComparisonCursor_First(t *testing.T) {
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
		isMatch  filters.ComparisonFn
		expected expected
	}

	a := makeTestStruct("user_0", "contact_0", "group_3", "1")
	b := makeTestStruct("user_1", "contact_2", "group_2", "2")
	c := makeTestStruct("user_2", "contact_2", "group_1", "3")

	tcs := []testcase{
		{
			isMatch: func(relationshipID string) (ok bool, err error) {
				ok = relationshipID != "00000000"
				return
			},
			expected: expected{expectedID: "00000001"},
		},
		{
			isMatch: func(relationshipID string) (ok bool, err error) {
				ok = relationshipID != "00000001"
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
			var cur *baseComparisonCursor[*testStruct]
			f := filters.Comparison("", tc.isMatch)
			if cur, err = newBaseComparisonCursor(txn, f); err != nil {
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

func Test_baseComparisonCursor_First_with_deletion(t *testing.T) {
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
		isMatch  filters.ComparisonFn
		expected expected
	}

	a := makeTestStruct("user_0", "contact_0", "group_3", "1")
	b := makeTestStruct("user_1", "contact_2", "group_2", "2")
	c := makeTestStruct("user_2", "contact_2", "group_1", "3")

	tcs := []testcase{
		{
			isMatch: func(relationshipID string) (ok bool, err error) {
				ok = relationshipID != "00000000"
				return
			},
			expected: expected{expectedID: "00000001"},
		},
		{
			isMatch: func(relationshipID string) (ok bool, err error) {
				ok = relationshipID != "00000001"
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
			var cur *baseComparisonCursor[*testStruct]
			f := filters.Comparison("", tc.isMatch)
			if cur, err = newBaseComparisonCursor(txn, f); err != nil {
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

func Test_baseComparisonCursor_Next(t *testing.T) {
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
		isMatch  filters.ComparisonFn
		expected []expected
	}

	a := makeTestStruct("user_0", "contact_0", "group_3", "1")
	b := makeTestStruct("user_1", "contact_2", "group_2", "2")
	c := makeTestStruct("user_2", "contact_2", "group_1", "3")

	tcs := []testcase{
		{
			isMatch: func(relationshipID string) (ok bool, err error) {
				ok = relationshipID != ""
				return
			},
			expected: []expected{
				{expectedID: "00000000"},
				{expectedID: "00000001"},
				{expectedID: "00000002"},
				{expectedErr: Break},
			},
		},
		{
			isMatch: func(relationshipID string) (ok bool, err error) {
				ok = relationshipID != "00000000"
				return
			},
			expected: []expected{
				{expectedID: "00000001"},
				{expectedID: "00000002"},
				{expectedErr: Break},
			},
		},
		{
			isMatch: func(relationshipID string) (ok bool, err error) {
				ok = relationshipID != "00000001"
				return
			},
			expected: []expected{
				{expectedID: "00000000"},
				{expectedID: "00000002"},
				{expectedErr: Break},
			},
		},
		{
			isMatch: func(relationshipID string) (ok bool, err error) {
				ok = relationshipID != "00000002"
				return
			},
			expected: []expected{
				{expectedID: "00000000"},
				{expectedID: "00000001"},
				{expectedErr: Break},
			},
		},
		{
			isMatch: func(relationshipID string) (ok bool, err error) {
				ok = relationshipID != "00000000" && relationshipID != "00000002"
				return
			},
			expected: []expected{
				{expectedID: "00000001"},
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
			var cur *baseComparisonCursor[*testStruct]
			f := filters.Comparison("", tc.isMatch)
			if cur, err = newBaseComparisonCursor(txn, f); err != nil {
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

func Test_baseComparisonCursor_Prev(t *testing.T) {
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
		isMatch  filters.ComparisonFn
		expected []expected
	}

	a := makeTestStruct("user_0", "contact_0", "group_3", "1")
	b := makeTestStruct("user_1", "contact_2", "group_2", "2")
	c := makeTestStruct("user_2", "contact_2", "group_1", "3")

	tcs := []testcase{
		{
			isMatch: func(relationshipID string) (ok bool, err error) {
				ok = relationshipID != "00000002"
				return
			},
			expected: []expected{
				{expectedID: "00000001"},
				{expectedID: "00000000"},
				{expectedErr: Break},
			},
		},
		{
			isMatch: func(relationshipID string) (ok bool, err error) {
				ok = relationshipID != "00000001"
				return
			},
			expected: []expected{
				{expectedID: "00000002"},
				{expectedID: "00000000"},
				{expectedErr: Break},
			},
		},
		{
			isMatch: func(relationshipID string) (ok bool, err error) {
				ok = relationshipID != "00000000"
				return
			},
			expected: []expected{
				{expectedID: "00000002"},
				{expectedID: "00000001"},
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
			var cur *baseComparisonCursor[*testStruct]
			f := filters.Comparison("", tc.isMatch)
			if cur, err = newBaseComparisonCursor(txn, f); err != nil {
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

func Test_baseComparisonCursor_Last(t *testing.T) {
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
		isMatch  filters.ComparisonFn
		expected expected
	}

	a := makeTestStruct("user_0", "contact_0", "group_3", "1")
	b := makeTestStruct("user_1", "contact_2", "group_2", "2")
	c := makeTestStruct("user_2", "contact_2", "group_1", "3")

	tcs := []testcase{
		{
			isMatch: func(relationshipID string) (ok bool, err error) {
				ok = relationshipID != "00000002"
				return
			},
			expected: expected{expectedID: "00000001"},
		},
		{
			isMatch: func(relationshipID string) (ok bool, err error) {
				ok = relationshipID != "00000001"
				return
			},
			expected: expected{expectedID: "00000002"},
		},
		{
			isMatch: func(relationshipID string) (ok bool, err error) {
				ok = relationshipID != "00000000"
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
			var cur *baseComparisonCursor[*testStruct]
			f := filters.Comparison("", tc.isMatch)
			if cur, err = newBaseComparisonCursor(txn, f); err != nil {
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

func Test_baseComparisonCursor_Last_with_deletion(t *testing.T) {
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
		isMatch  filters.ComparisonFn
		expected expected
	}

	a := makeTestStruct("user_0", "contact_0", "group_3", "1")
	b := makeTestStruct("user_1", "contact_2", "group_2", "2")
	c := makeTestStruct("user_2", "contact_2", "group_1", "3")

	tcs := []testcase{
		{
			isMatch: func(relationshipID string) (ok bool, err error) {
				ok = relationshipID != "00000002"
				return
			},
			expected: expected{expectedID: "00000000"},
		},
		{
			isMatch: func(relationshipID string) (ok bool, err error) {
				ok = relationshipID != "00000001"
				return
			},
			expected: expected{expectedID: "00000002"},
		},
		{
			isMatch: func(relationshipID string) (ok bool, err error) {
				ok = relationshipID != "00000000"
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

		if _, err = txn.Delete("00000001"); err != nil {
			return
		}

		for i, tc := range tcs {
			var cur *baseComparisonCursor[*testStruct]
			f := filters.Comparison("", tc.isMatch)
			if cur, err = newBaseComparisonCursor(txn, f); err != nil {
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

func Test_baseComparisonCursor_HasForward(t *testing.T) {
	fn := func(c *baseComparisonCursor[*testStruct], entryID []byte) (value bool, err error) {
		return c.HasForward(entryID)
	}

	testBaseComparisonCursorHas(t, fn)
}

func Test_baseComparisonCursor_HasReverse(t *testing.T) {
	fn := func(c *baseComparisonCursor[*testStruct], entryID []byte) (value bool, err error) {
		return c.HasReverse(entryID)
	}

	testBaseComparisonCursorHas(t, fn)
}

func testBaseComparisonCursorHas(t *testing.T, fn func(c *baseComparisonCursor[*testStruct], entryID []byte) (value bool, err error)) {
	type expected struct {
		value bool
		err   error
	}

	type testcase struct {
		isMatch  filters.ComparisonFn
		entryID  string
		expected expected
	}

	tcs := []testcase{
		{
			isMatch: func(relationshipID string) (ok bool, err error) {
				ok = relationshipID == "00000001"
				return
			},
			entryID:  "00000001",
			expected: expected{value: true},
		},
		{
			isMatch: func(relationshipID string) (ok bool, err error) {
				ok = relationshipID == "00000001"
				return
			},
			entryID:  "00000001",
			expected: expected{value: true},
		},
		{
			isMatch: func(relationshipID string) (ok bool, err error) {
				ok = relationshipID == "00000001"
				return
			},
			entryID:  "00000002",
			expected: expected{value: false},
		},
		{
			isMatch: func(relationshipID string) (ok bool, err error) {
				ok = relationshipID == "00000000"
				return
			},
			entryID:  "00000000",
			expected: expected{value: true},
		},
		{
			isMatch: func(relationshipID string) (ok bool, err error) {
				ok = relationshipID == "00000001"
				return
			},
			entryID:  "00000001",
			expected: expected{value: true},
		},
		{
			isMatch: func(relationshipID string) (ok bool, err error) {
				ok = relationshipID == "00000002"
				return
			},
			entryID:  "00000002",
			expected: expected{value: true},
		},
		{
			isMatch: func(relationshipID string) (ok bool, err error) {
				ok = relationshipID == "00000002"
				return
			},
			entryID:  "00000002",
			expected: expected{value: true},
		},
		{
			isMatch: func(relationshipID string) (ok bool, err error) {
				ok = relationshipID == "00000000"
				return
			},
			entryID:  "00000001",
			expected: expected{value: false},
		},
	}

	testBaseComparisonCursor(t, func(txn *Transaction[*testStruct]) (err error) {
		for i, tc := range tcs {
			var cur *baseComparisonCursor[*testStruct]
			f := filters.Comparison("", tc.isMatch)
			if cur, err = newBaseComparisonCursor(txn, f); err != nil {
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

func testBaseComparisonCursor(t *testing.T, fn func(*Transaction[*testStruct]) error) {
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

func Test_baseComparisonCursor_Hardening(t *testing.T) {
	t.Run("newBaseComparisonCursor canceled and nil cur guards", func(t *testing.T) {
		m := newCursorsTestDB(t)
		seedCursorsTestEntriesWithIDs(t, m,
			[]string{"00000001", "00000002"},
			[]testStruct{
				makeTestStruct("user_0", "c0", "g0", "v0"),
				makeTestStruct("user_1", "c1", "g1", "v1"),
			},
		)

		err := m.ReadTransaction(context.Background(), func(txn *Transaction[*testStruct]) (err error) {
			canceledTxn, cleanup := makeCanceledTxn(txn)
			defer cleanup()

			if _, err = newBaseComparisonCursor(canceledTxn, filters.Comparison("", nil)); !stderrors.Is(err, context.Canceled) {
				t.Fatalf("newBaseComparisonCursor(canceled) = %v, want context.Canceled", err)
			}

			var cur *baseComparisonCursor[*testStruct]
			if cur, err = newBaseComparisonCursor(txn, filters.Comparison("", nil)); err != nil {
				return err
			}
			defer cur.teardown()

			cur.cur = nil
			if _, err = cur.next(); err != Break {
				t.Fatalf("next() with nil cur = %v, want Break", err)
			}

			if _, err = cur.prev(); err != Break {
				t.Fatalf("prev() with nil cur = %v, want Break", err)
			}

			return nil
		})
		if err != nil {
			t.Fatalf("ReadTransaction() failed: %v", err)
		}
	})

	t.Run("range boundaries and SeekReverse fallbacks", func(t *testing.T) {
		m := newCursorsTestDB(t)
		seedCursorsTestEntriesWithIDs(t, m,
			[]string{"00000001", "00000005"},
			[]testStruct{
				makeTestStruct("user_0", "c0", "g0", "v0"),
				makeTestStruct("user_1", "c1", "g1", "v1"),
			},
		)

		err := m.ReadTransaction(context.Background(), func(txn *Transaction[*testStruct]) (err error) {
			var (
				unbounded *baseComparisonCursor[*testStruct]
				bounded   *baseComparisonCursor[*testStruct]
				highOnly  *baseComparisonCursor[*testStruct]
				emptyMid  *baseComparisonCursor[*testStruct]
				id        []byte
			)

			if unbounded, err = newBaseComparisonCursor(txn, filters.Comparison("", nil)); err != nil {
				return err
			}
			defer unbounded.teardown()

			// SeekReverse past all keys with no rangeEnd falls back to cur.Last().
			if id, err = unbounded.SeekReverse(nil, []byte("99999999")); err != nil || string(id) != "00000005" {
				t.Fatalf("unbounded.SeekReverse(99999999) = (%q, %v), want 00000005", string(id), err)
			}

			// SeekForward lands on 00000005 (> rangeEnd 00000003) -> Break.
			if bounded, err = newBaseComparisonCursor(txn, filters.Range("", "00000001", "00000003")); err != nil {
				return err
			}
			defer bounded.teardown()

			if _, err = bounded.SeekForward(nil, []byte("00000002")); err != Break {
				t.Fatalf("bounded.SeekForward(00000002) = %v, want Break", err)
			}

			// SeekReverse within range (00000002 <= 00000003) where Seek lands on 00000005 (> rangeEnd) steps Prev to 00000001.
			if id, err = bounded.SeekReverse(nil, []byte("00000002")); err != nil || string(id) != "00000001" {
				t.Fatalf("bounded.SeekReverse(00000002) = (%q, %v), want 00000001", string(id), err)
			}

			// SeekReverse with rangeEnd < all keys where Seek lands on 00000001 (> rangeEnd) steps Prev -> nil -> Break.
			if highOnly, err = newBaseComparisonCursor(txn, filters.Range("", "00000000", "00000000")); err != nil {
				return err
			}
			defer highOnly.teardown()

			if _, err = highOnly.SeekReverse(nil, []byte("00000000")); err != Break {
				t.Fatalf("highOnly.SeekReverse(00000000) = %v, want Break", err)
			}

			// SeekReverse past rangeEnd when the range contains no entries returns Break from c.last().
			if emptyMid, err = newBaseComparisonCursor(txn, filters.Range("", "00000002", "00000004")); err != nil {
				return err
			}
			defer emptyMid.teardown()

			if _, err = emptyMid.SeekReverse(nil, []byte("00000009")); err != Break {
				t.Fatalf("emptyMid.SeekReverse(00000009) = %v, want Break", err)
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
			// nextUntilMatch mid-loop cancel.
			ctx1, cancel1 := context.WithCancel(context.Background())
			cancelTxn1 := *txn
			cancelTxn1.cc = newContextContainer(ctx1)
			defer cancelTxn1.cc.Close()

			var cur1 *baseComparisonCursor[*testStruct]
			cur1, err = newBaseComparisonCursor(&cancelTxn1, filters.Comparison("", func(string) (bool, error) {
				cancel1()
				return false, nil
			}))
			if err != nil {
				return err
			}
			defer cur1.teardown()

			if _, err = cur1.First(); !stderrors.Is(err, context.Canceled) {
				t.Fatalf("First() mid-loop cancel = %v, want context.Canceled", err)
			}

			// hasForward mid-loop cancel.
			ctx2, cancel2 := context.WithCancel(context.Background())
			cancelTxn2 := *txn
			cancelTxn2.cc = newContextContainer(ctx2)
			defer cancelTxn2.cc.Close()

			var cur2 *baseComparisonCursor[*testStruct]
			cur2, err = newBaseComparisonCursor(&cancelTxn2, filters.Comparison("", func(string) (bool, error) {
				cancel2()
				return true, nil
			}))
			if err != nil {
				return err
			}
			defer cur2.teardown()

			if _, err = cur2.HasForward([]byte("00000002")); !stderrors.Is(err, context.Canceled) {
				t.Fatalf("HasForward() mid-loop cancel = %v, want context.Canceled", err)
			}

			// hasReverse mid-loop cancel.
			ctx3, cancel3 := context.WithCancel(context.Background())
			cancelTxn3 := *txn
			cancelTxn3.cc = newContextContainer(ctx3)
			defer cancelTxn3.cc.Close()

			var cur3 *baseComparisonCursor[*testStruct]
			cur3, err = newBaseComparisonCursor(&cancelTxn3, filters.Comparison("", func(string) (bool, error) {
				cancel3()
				return true, nil
			}))
			if err != nil {
				return err
			}
			defer cur3.teardown()

			if _, err = cur3.HasReverse([]byte("00000000")); !stderrors.Is(err, context.Canceled) {
				t.Fatalf("HasReverse() mid-loop cancel = %v, want context.Canceled", err)
			}

			// Callback errors on Next, Prev, SeekForward, SeekReverse.
			var (
				wantErr = stderrors.New("comparison failed")
				fail    bool
				curErr  *baseComparisonCursor[*testStruct]
			)

			curErr, err = newBaseComparisonCursor(txn, filters.Comparison("", func(string) (bool, error) {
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
			if _, err = curErr.Next(); !stderrors.Is(err, wantErr) {
				t.Fatalf("Next() callback err = %v, want %v", err, wantErr)
			}

			fail = false
			if _, err = curErr.Last(); err != nil {
				return err
			}

			fail = true
			if _, err = curErr.Prev(); !stderrors.Is(err, wantErr) {
				t.Fatalf("Prev() callback err = %v, want %v", err, wantErr)
			}

			if _, err = curErr.SeekForward(nil, []byte("00000000")); !stderrors.Is(err, wantErr) {
				t.Fatalf("SeekForward() callback err = %v, want %v", err, wantErr)
			}

			if _, err = curErr.SeekReverse(nil, []byte("00000002")); !stderrors.Is(err, wantErr) {
				t.Fatalf("SeekReverse() callback err = %v, want %v", err, wantErr)
			}

			return nil
		})
		if err != nil {
			t.Fatalf("ReadTransaction() failed: %v", err)
		}
	})
}
