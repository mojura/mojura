package action

import "testing"

func Test_Type_Validate(t *testing.T) {
	type testcase struct {
		name    string
		t       Type
		wantErr string
	}

	var tests = []testcase{
		{
			name:    "unset",
			t:       TypeUnset,
			wantErr: "invalid type, <0> is not supported",
		},
		{
			name: "write",
			t:    TypeWrite,
		},
		{
			name: "delete",
			t:    TypeDelete,
		},
		{
			name: "comment",
			t:    TypeComment,
		},
		{
			name:    "out of range 4",
			t:       Type(4),
			wantErr: "invalid type, <4> is not supported",
		},
		{
			name:    "out of range 255",
			t:       Type(255),
			wantErr: "invalid type, <255> is not supported",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			err := tt.t.Validate()
			switch tt.wantErr {
			case "":
				if err != nil {
					t.Fatalf("unexpected error: %v", err)
				}

			default:
				if err == nil {
					t.Fatalf("expected error %q, got nil", tt.wantErr)
				}

				if err.Error() != tt.wantErr {
					t.Fatalf("got error %q, want %q", err.Error(), tt.wantErr)
				}
			}
		})
	}
}

func Test_Type_String(t *testing.T) {
	type testcase struct {
		name string
		t    Type
		want string
	}

	var tests = []testcase{
		{
			name: "unset",
			t:    TypeUnset,
			want: "unset",
		},
		{
			name: "write",
			t:    TypeWrite,
			want: "write",
		},
		{
			name: "delete",
			t:    TypeDelete,
			want: "delete",
		},
		{
			name: "comment",
			t:    TypeComment,
			want: "comment",
		},
		{
			name: "out of range 4",
			t:    Type(4),
			want: "invalid",
		},
		{
			name: "out of range 255",
			t:    Type(255),
			want: "invalid",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if got := tt.t.String(); got != tt.want {
				t.Fatalf("got %q, want %q", got, tt.want)
			}
		})
	}
}
