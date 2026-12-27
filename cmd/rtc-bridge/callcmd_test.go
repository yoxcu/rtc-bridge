package main

import "testing"

func TestNormalizeNumber(t *testing.T) {
	for _, c := range []struct{ in, want string }{
		{"+4917312345678", "+4917312345678"},
		{"+49 173 1234567", "+491731234567"},
		{"  +49 (173) 123-45.67 ", "+491731234567"},
		{"+49/173/1234567", "+491731234567"},
		{"004917312345678", "+4917312345678"},
		{"‪+49 173 1234567‬", "+491731234567"},  // LRE … PDF from a pasted contact
		{"⁦+49 173 1234567⁩", "+491731234567"},  // isolates, NBSP, narrow NBSP
		{"+49‑173–1234567", "+491731234567"},    // non-breaking hyphen, en dash
		{"+1​2025550123", "+12025550123"},       // ZWSP
		{"+49 (0)173 1234567", "+491731234567"}, // the trunk 0 of the written form
	} {
		if got, err := normalizeNumber(c.in); err != nil || got != c.want {
			t.Errorf("normalizeNumber(%q) = %q, %v; want %q", c.in, got, err, c.want)
		}
	}
	for _, in := range []string{
		"",
		"0173 1234567",    // national, no country code
		"+49 173 12a4567", // garbage
		"hello",
		"+123456",           // 6 digits
		"+1234567890123456", // 16 digits
		"+49 ١٧٣ 1234567",   // non-ASCII digits
		"++4917312345678",
		"+49+17312345678",
		"+0049 173 1234567", // both prefixes: no country code starts with 0
		"(0)173 1234567",    // national, with the trunk group
	} {
		if got, err := normalizeNumber(in); err == nil {
			t.Errorf("normalizeNumber(%q) = %q, want an error", in, got)
		}
	}
}

func TestParseCall(t *testing.T) {
	for _, c := range []struct{ body, want string }{
		{"!call +49 173 1234567", "+491731234567"},
		{"  !call   +49 173 1234567  ", "+491731234567"},
		{"!Call +49 173 1234567", "+491731234567"}, // a keyboard's capital
		{"!CALL 0049 173 1234567", "+491731234567"},
		{"!call\t+49-173-1234567", "+491731234567"},
		{"!call \u202a+49 173 1234567\u202c", "+491731234567"}, // LRE … PDF from a pasted contact
		{"!call +49\u00a0173\u00a01234567", "+491731234567"},   // NBSP-separated digits
		{`\!call \+49 173 1234567`, "+491731234567"},           // rich-text mode's Markdown escapes
		{`!call \(0049\) 173\-123\-4567`, "+491731234567"},
	} {
		got, isCall, err := parseCall(c.body)
		if !isCall || err != nil || got != c.want {
			t.Errorf("parseCall(%q) = %q, %v, %v; want %q", c.body, got, isCall, err, c.want)
		}
	}
	for _, body := range []string{
		"!call",
		"!call ",
		"!call 0173 1234567", // national: no country code
		"!call hello",
		"!call +49 173 1234567 now",
		"!call +49 173\n1234567 x",
	} {
		if got, isCall, err := parseCall(body); !isCall || err == nil {
			t.Errorf("parseCall(%q) = %q, %v, %v; want the usage", body, got, isCall, err)
		}
	}
	for _, body := range []string{
		"", "hi", "call +49 173 1234567", "!callme +49 173 1234567", "!calls", "please !call +49 173 1234567",
		"* !call +49 173 1234567",             // an edit's fallback body
		"> <@alice:hs> !call +49 173 1234567", // an old reply fallback
		`\\!call +49 173 1234567`,             // an escaped backslash stays: "\!call"
	} {
		if got, isCall, err := parseCall(body); isCall {
			t.Errorf("parseCall(%q) = %q, %v, %v; want no command", body, got, isCall, err)
		}
	}
}
