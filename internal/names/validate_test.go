package names

import (
	"testing"
	"unicode"
	"unicode/utf8"
)

func TestTrimWireMatchesNative(t *testing.T) {
	// Exact laravel_trim set from Native Server 3.35.0, commit
	// c2403cd39d50d05b7c083ebb3afa68610b81702e, rust/src/runtime/laravel_validation.rs.
	trimmed := []rune{
		0x0000, 0x0009, 0x000a, 0x000b, 0x000c, 0x000d, 0x0020, 0x0085,
		0x00a0, 0x00ad, 0x034f, 0x061c, 0x115f, 0x1160, 0x1680, 0x17b4,
		0x17b5, 0x180e, 0x2000, 0x2001, 0x2002, 0x2003, 0x2004, 0x2005,
		0x2006, 0x2007, 0x2008, 0x2009, 0x200a, 0x200b, 0x200c, 0x200d,
		0x200e, 0x200f, 0x2028, 0x2029, 0x202f, 0x205f, 0x2060, 0x2061,
		0x2062, 0x2063, 0x2064, 0x2065, 0x206a, 0x206b, 0x206c, 0x206d,
		0x206e, 0x206f, 0x2800, 0x3000, 0x3164, 0xfeff, 0xffa0, 0x1d159,
		0x1d173, 0x1d174, 0x1d175, 0x1d176, 0x1d177, 0x1d178, 0x1d179, 0x1d17a,
		0xe0020,
	}
	want := make(map[rune]bool, len(trimmed))
	for _, ch := range trimmed {
		want[ch] = true
	}
	for ch := rune(0); ch <= unicode.MaxRune; ch++ {
		if !utf8.ValidRune(ch) {
			continue
		}
		got := TrimWire(string(ch)) == ""
		if got != want[ch] {
			t.Fatalf("trim %U = %t, Server = %t", ch, got, want[ch])
		}
	}
	const middle = "ready\u200bfor review"
	if got := TrimWire("\u00a0\x00" + middle + "\u2065\u202f"); got != middle {
		t.Errorf("trim changed the interior: %q", got)
	}
}
