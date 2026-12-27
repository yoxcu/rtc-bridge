package main

import (
	"errors"
	"strings"
	"unicode"

	"github.com/yoxcu/rtc-bridge/internal/mxbot"
)

// numberUsage is the number format !call and wa-test -dial take.
const numberUsage = "+<country code><number>"

// callUsage is the notice for a !call without a valid number.
const callUsage = "Usage: !call " + numberUsage + ", e.g. !call +49 173 1234567"

// parseCall reads a message body as a !call command (m4-plan §1 step 1). isCall is
// false for any other message, which is ignored silently; err is set for a !call
// without a valid number (the caller replies with callUsage). The command word and its
// escapes follow mxbot.CommandArgs.
func parseCall(body string) (number string, isCall bool, err error) {
	rest, isCall := mxbot.CommandArgs(body, "!call")
	if !isCall {
		return "", false, nil
	}
	number, err = normalizeNumber(rest)
	return number, true, err
}

// normalizeNumber turns a phone number as people type or paste it into E.164
// ("+<digits>"), for !call and wa-test -dial alike (m4-plan §1). It drops every Unicode
// space (also U+00A0, U+202F), format character (direction marks, ZWSP) and dash, and
// . / ( ), and the trunk group "(0)" of "+49 (0)173 …"; a leading 00 becomes +. Numbers
// copied from Android's Contacts or dialer carry such characters. The result must be
// + and 7-15 ASCII digits, the first not 0 (no country code starts with 0): a national
// number without a country code is an error.
func normalizeNumber(s string) (string, error) {
	s = strings.ReplaceAll(s, "(0)", "")
	n := strings.Map(func(r rune) rune {
		switch {
		case unicode.IsSpace(r), unicode.In(r, unicode.Cf, unicode.Pd), strings.ContainsRune("./()", r):
			return -1
		}
		return r
	}, s)
	if rest, ok := strings.CutPrefix(n, "00"); ok {
		n = "+" + rest
	}
	digits, ok := strings.CutPrefix(n, "+")
	if !ok || len(digits) < 7 || len(digits) > 15 || digits[0] == '0' || strings.ContainsFunc(digits, func(r rune) bool { return r < '0' || r > '9' }) {
		return "", errors.New("not a phone number in international format " + numberUsage)
	}
	return n, nil
}
