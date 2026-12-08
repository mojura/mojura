package mojura_test

import (
	"fmt"
	"os"

	"github.com/mojura/mojura"
	"github.com/mojura/mojura/filters"
)

// Record is an example entry stored in a Mojura database.
type Record struct {
	mojura.Entry
	OwnerID string   `json:"ownerID"`
	Tags    []string `json:"tags"`
	Message string   `json:"message"`
}

// GetRelationships returns the indexed relationships for Record.
func (r *Record) GetRelationships() (relationships mojura.Relationships) {
	relationships.Append(r.OwnerID)
	// Copy the tag IDs so an Update callback cannot mutate the old index snapshot.
	relationships.Append(append([]string(nil), r.Tags...)...)
	return relationships
}

func ExampleNew() {
	var (
		dir string
		err error
	)
	if dir, err = os.MkdirTemp("", "mojura-example-"); err != nil {
		fmt.Println("create directory:", err)
		return
	}

	defer func() {
		if removeErr := os.RemoveAll(dir); removeErr != nil {
			fmt.Println("remove directory:", removeErr)
		}
	}()

	// Entry itself satisfies Value when no relationship indexes are needed.
	var db *mojura.Mojura[*mojura.Entry]
	opts := mojura.MakeOpts("entries", dir)
	if db, err = mojura.New[*mojura.Entry](opts); err != nil {
		fmt.Println("open database:", err)
		return
	}

	defer func() {
		if closeErr := db.Close(); closeErr != nil {
			fmt.Println("close database:", closeErr)
		}
	}()

	var created *mojura.Entry
	if created, err = db.New(&mojura.Entry{}); err != nil {
		fmt.Println("create entry:", err)
		return
	}

	fmt.Println("Created", created.ID)
	// Output: Created 00000000
}

func ExampleMojura_New() {
	var (
		dir     string
		db      *mojura.Mojura[*Record]
		created *Record
		err     error
	)

	if dir, err = os.MkdirTemp("", "mojura-example-"); err != nil {
		fmt.Println(err)
		return
	}
	defer os.RemoveAll(dir)

	if db, err = mojura.New[*Record](mojura.MakeOpts("messages", dir), "owners", "tags"); err != nil {
		fmt.Println(err)
		return
	}
	defer db.Close()

	if created, err = db.New(&Record{
		OwnerID: "user_1",
		Tags:    []string{"go", "databases"},
		Message: "Hello, Mojura!",
	}); err != nil {
		fmt.Println(err)
		return
	}

	fmt.Printf("Created %s\n", created.ID)
	// Output: Created 00000000
}

func ExampleMojura_Get() {
	var (
		dir     string
		db      *mojura.Mojura[*Record]
		created *Record
		fetched *Record
		err     error
	)

	if dir, err = os.MkdirTemp("", "mojura-example-"); err != nil {
		fmt.Println(err)
		return
	}
	defer os.RemoveAll(dir)

	if db, err = mojura.New[*Record](mojura.MakeOpts("messages", dir), "owners", "tags"); err != nil {
		fmt.Println(err)
		return
	}
	defer db.Close()

	if created, err = db.New(&Record{
		OwnerID: "user_1",
		Tags:    []string{"go", "databases"},
		Message: "Hello, Mojura!",
	}); err != nil {
		fmt.Println(err)
		return
	}

	if fetched, err = db.Get(created.ID); err != nil {
		fmt.Println(err)
		return
	}

	fmt.Printf("Read: %s\n", fetched.Message)
	// Output: Read: Hello, Mojura!
}

func ExampleMojura_GetFiltered() {
	var (
		dir     string
		db      *mojura.Mojura[*Record]
		matches []*Record
		err     error
	)

	if dir, err = os.MkdirTemp("", "mojura-example-"); err != nil {
		fmt.Println(err)
		return
	}
	defer os.RemoveAll(dir)

	if db, err = mojura.New[*Record](mojura.MakeOpts("messages", dir), "owners", "tags"); err != nil {
		fmt.Println(err)
		return
	}
	defer db.Close()

	if _, err = db.New(&Record{
		OwnerID: "user_1",
		Tags:    []string{"go", "databases"},
		Message: "Hello, Mojura!",
	}); err != nil {
		fmt.Println(err)
		return
	}

	query := mojura.NewFilteringOpts(filters.Match("owners", "user_1"))
	if matches, _, err = db.GetFiltered(query); err != nil {
		fmt.Println(err)
		return
	}

	fmt.Printf("Owner matches: %d\n", len(matches))
	// Output: Owner matches: 1
}

func ExampleMojura_ForEach() {
	var (
		dir string
		db  *mojura.Mojura[*Record]
		err error
	)

	if dir, err = os.MkdirTemp("", "mojura-example-"); err != nil {
		fmt.Println(err)
		return
	}
	defer os.RemoveAll(dir)

	if db, err = mojura.New[*Record](mojura.MakeOpts("messages", dir), "owners", "tags"); err != nil {
		fmt.Println(err)
		return
	}
	defer db.Close()

	if _, err = db.New(&Record{
		OwnerID: "user_1",
		Tags:    []string{"go", "databases"},
		Message: "Hello, Mojura!",
	}); err != nil {
		fmt.Println(err)
		return
	}

	if err = db.ForEach(func(id string, value *Record) error {
		fmt.Printf("Iterated %s: %s\n", id, value.Message)
		return nil
	}, nil); err != nil {
		fmt.Println(err)
		return
	}
	// Output: Iterated 00000000: Hello, Mojura!
}

func ExampleMojura_Update() {
	var (
		dir     string
		db      *mojura.Mojura[*Record]
		created *Record
		updated *Record
		err     error
	)

	if dir, err = os.MkdirTemp("", "mojura-example-"); err != nil {
		fmt.Println(err)
		return
	}
	defer os.RemoveAll(dir)

	if db, err = mojura.New[*Record](mojura.MakeOpts("messages", dir), "owners", "tags"); err != nil {
		fmt.Println(err)
		return
	}
	defer db.Close()

	if created, err = db.New(&Record{
		OwnerID: "user_1",
		Tags:    []string{"go", "databases"},
		Message: "Hello, Mojura!",
	}); err != nil {
		fmt.Println(err)
		return
	}

	if updated, err = db.Update(created.ID, func(value *Record) error {
		value.Message = "Updated message"
		return nil
	}); err != nil {
		fmt.Println(err)
		return
	}

	fmt.Printf("Updated: %s\n", updated.Message)
	// Output: Updated: Updated message
}

func ExampleMojura_Put() {
	var (
		dir      string
		db       *mojura.Mojura[*Record]
		created  *Record
		replaced *Record
		err      error
	)

	if dir, err = os.MkdirTemp("", "mojura-example-"); err != nil {
		fmt.Println(err)
		return
	}
	defer os.RemoveAll(dir)

	if db, err = mojura.New[*Record](mojura.MakeOpts("messages", dir), "owners", "tags"); err != nil {
		fmt.Println(err)
		return
	}
	defer db.Close()

	if created, err = db.New(&Record{
		OwnerID: "user_1",
		Tags:    []string{"go", "databases"},
		Message: "Hello, Mojura!",
	}); err != nil {
		fmt.Println(err)
		return
	}

	created.Message = "Replaced message"
	if replaced, err = db.Put(created.ID, created); err != nil {
		fmt.Println(err)
		return
	}

	fmt.Printf("Put: %s\n", replaced.Message)
	// Output: Put: Replaced message
}

func ExampleMojura_Delete() {
	var (
		dir     string
		db      *mojura.Mojura[*Record]
		created *Record
		deleted *Record
		err     error
	)

	if dir, err = os.MkdirTemp("", "mojura-example-"); err != nil {
		fmt.Println(err)
		return
	}
	defer os.RemoveAll(dir)

	if db, err = mojura.New[*Record](mojura.MakeOpts("messages", dir), "owners", "tags"); err != nil {
		fmt.Println(err)
		return
	}
	defer db.Close()

	if created, err = db.New(&Record{
		OwnerID: "user_1",
		Tags:    []string{"go", "databases"},
		Message: "Hello, Mojura!",
	}); err != nil {
		fmt.Println(err)
		return
	}

	if deleted, err = db.Delete(created.ID); err != nil {
		fmt.Println(err)
		return
	}

	fmt.Printf("Deleted %s\n", deleted.ID)
	// Output: Deleted 00000000
}

func ExampleMojura_Exists() {
	var (
		dir     string
		db      *mojura.Mojura[*Record]
		created *Record
		exists  bool
		err     error
	)

	if dir, err = os.MkdirTemp("", "mojura-example-"); err != nil {
		fmt.Println(err)
		return
	}
	defer os.RemoveAll(dir)

	if db, err = mojura.New[*Record](mojura.MakeOpts("messages", dir), "owners", "tags"); err != nil {
		fmt.Println(err)
		return
	}
	defer db.Close()

	if created, err = db.New(&Record{
		OwnerID: "user_1",
		Tags:    []string{"go", "databases"},
		Message: "Hello, Mojura!",
	}); err != nil {
		fmt.Println(err)
		return
	}

	if exists, err = db.Exists(created.ID); err != nil {
		fmt.Println(err)
		return
	}

	fmt.Printf("Exists: %t\n", exists)
	// Output: Exists: true
}
