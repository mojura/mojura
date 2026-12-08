package mojura

import (
	"strconv"
	"testing"
)

type benchDBExplicitEntry struct {
	Entry

	UserID string   `json:"userID"`
	OrgID  *string  `json:"orgID,omitempty"`
	Tags   []string `json:"tags,omitempty"`
}

func (e *benchDBExplicitEntry) GetRelationships() (r Relationships) {
	r.Append(e.UserID)

	switch {
	case e.OrgID != nil:
		r.Append(*e.OrgID)
	default:
		r.Append()
	}

	r.Append(append([]string(nil), e.Tags...)...)
	return r
}

type benchDBTagEntry struct {
	Entry

	UserID string   `mojura:"rel:users" json:"userID"`
	OrgID  *string  `mojura:"rel:orgs" json:"orgID,omitempty"`
	Tags   []string `mojura:"rel:tags" json:"tags,omitempty"`
}

func Benchmark_Mojura_Put_Explicit(b *testing.B) {
	opts := MakeOpts("bench", b.TempDir())

	var (
		db  *Mojura[*benchDBExplicitEntry]
		err error
	)

	if db, err = New[*benchDBExplicitEntry](opts, "users", "orgs", "tags"); err != nil {
		b.Fatal(err)
	}

	orgID := "org_1"
	entry := &benchDBExplicitEntry{
		UserID: "user_1",
		OrgID:  &orgID,
		Tags:   []string{"alpha", "beta", "gamma"},
	}

	b.ReportAllocs()
	b.ResetTimer()

	for i := 0; i < b.N; i++ {
		if _, err = db.Put(strconv.Itoa(i), entry); err != nil {
			b.Fatal(err)
		}
	}

	b.StopTimer()
	if err = db.Close(); err != nil {
		b.Fatal(err)
	}
}

func Benchmark_Mojura_Put_Tag(b *testing.B) {
	opts := MakeOpts("bench", b.TempDir())

	var (
		db  *Mojura[*benchDBTagEntry]
		err error
	)

	if db, err = New[*benchDBTagEntry](opts); err != nil {
		b.Fatal(err)
	}

	orgID := "org_1"
	entry := &benchDBTagEntry{
		UserID: "user_1",
		OrgID:  &orgID,
		Tags:   []string{"alpha", "beta", "gamma"},
	}

	b.ReportAllocs()
	b.ResetTimer()

	for i := 0; i < b.N; i++ {
		if _, err = db.Put(strconv.Itoa(i), entry); err != nil {
			b.Fatal(err)
		}
	}

	b.StopTimer()
	if err = db.Close(); err != nil {
		b.Fatal(err)
	}
}

func Benchmark_Mojura_Edit_Explicit(b *testing.B) {
	opts := MakeOpts("bench", b.TempDir())

	var (
		db  *Mojura[*benchDBExplicitEntry]
		err error
	)

	if db, err = New[*benchDBExplicitEntry](opts, "users", "orgs", "tags"); err != nil {
		b.Fatal(err)
	}

	orgA := "org_a"
	orgB := "org_b"
	tagsA := []string{"alpha", "beta", "gamma"}
	tagsB := []string{"delta", "epsilon", "zeta"}

	if _, err = db.Put("entry_1", &benchDBExplicitEntry{
		UserID: "user_a",
		OrgID:  &orgA,
		Tags:   tagsA,
	}); err != nil {
		b.Fatal(err)
	}

	b.ReportAllocs()
	b.ResetTimer()

	for i := 0; i < b.N; i++ {
		if _, err = db.Update("entry_1", func(e *benchDBExplicitEntry) error {
			switch i % 2 {
			case 0:
				e.UserID = "user_b"
				e.OrgID = &orgB
				e.Tags = tagsB
			default:
				e.UserID = "user_a"
				e.OrgID = &orgA
				e.Tags = tagsA
			}

			return nil
		}); err != nil {
			b.Fatal(err)
		}
	}

	b.StopTimer()
	if err = db.Close(); err != nil {
		b.Fatal(err)
	}
}

func Benchmark_Mojura_Edit_Tag(b *testing.B) {
	opts := MakeOpts("bench", b.TempDir())

	var (
		db  *Mojura[*benchDBTagEntry]
		err error
	)

	if db, err = New[*benchDBTagEntry](opts); err != nil {
		b.Fatal(err)
	}

	orgA := "org_a"
	orgB := "org_b"
	tagsA := []string{"alpha", "beta", "gamma"}
	tagsB := []string{"delta", "epsilon", "zeta"}

	if _, err = db.Put("entry_1", &benchDBTagEntry{
		UserID: "user_a",
		OrgID:  &orgA,
		Tags:   tagsA,
	}); err != nil {
		b.Fatal(err)
	}

	b.ReportAllocs()
	b.ResetTimer()

	for i := 0; i < b.N; i++ {
		if _, err = db.Update("entry_1", func(e *benchDBTagEntry) error {
			switch i % 2 {
			case 0:
				e.UserID = "user_b"
				e.OrgID = &orgB
				e.Tags = tagsB
			default:
				e.UserID = "user_a"
				e.OrgID = &orgA
				e.Tags = tagsA
			}

			return nil
		}); err != nil {
			b.Fatal(err)
		}
	}

	b.StopTimer()
	if err = db.Close(); err != nil {
		b.Fatal(err)
	}
}
