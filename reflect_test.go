package mojura

import "testing"

func Test_Reflect_makeType(t *testing.T) {
	type sample struct {
		Name string
	}

	t.Run("struct value", func(t *testing.T) {
		fn := makeType[sample]()
		got := fn()
		if got.Name != "" {
			t.Fatalf("got Name = %q, want empty", got.Name)
		}
	})

	t.Run("pointer", func(t *testing.T) {
		fn := makeType[*sample]()
		first := fn()
		second := fn()
		if first == nil || second == nil {
			t.Fatal("makeType[*sample]() returned nil pointer")
		}

		if first == second {
			t.Fatal("makeType[*sample]() returned same pointer across calls")
		}
	})

	t.Run("nested pointer", func(t *testing.T) {
		fn := makeType[**sample]()
		got := fn()
		if got == nil {
			t.Fatal("makeType[**sample]() returned nil outer pointer")
		}

		if *got == nil {
			t.Fatal("makeType[**sample]() returned nil inner pointer")
		}
	})

	t.Run("interface", func(t *testing.T) {
		fn := makeType[Value]()
		got := fn()
		if got != nil {
			t.Fatalf("makeType[Value]() = %v, want nil", got)
		}
	})
}
