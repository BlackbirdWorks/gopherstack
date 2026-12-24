package s3

import (
	"bytes"
	"regexp"
	"strconv"
	"strings"
)

// encoding/xml rejects references to characters outside the XML 1.0 Char range, yet
// S3 clients send them for keys holding control characters (e.g. &#x1;). The C0
// controls are masked onto the 32 noncharacters U+FDD0..U+FDEF before decoding and
// restored afterwards.
const maskBase = 0xFDD0

var charRefRe = regexp.MustCompile(`&#(?:[xX]([0-9A-Fa-f]{1,6})|([0-9]{1,7}));`)

// maskControlRefs rewrites numeric references to forbidden C0 controls; ok is false
// (and raw returned as is) when the body already holds a noncharacter in the mask range.
func maskControlRefs(raw []byte) ([]byte, bool) {
	if !bytes.Contains(raw, []byte("&#")) || hasMaskRange(raw) {
		return raw, false
	}

	return charRefRe.ReplaceAllFunc(raw, func(m []byte) []byte {
		sub := charRefRe.FindSubmatch(m)

		var (
			n   uint64
			err error
		)

		if len(sub[1]) > 0 {
			n, err = strconv.ParseUint(string(sub[1]), 16, 32)
		} else {
			n, err = strconv.ParseUint(string(sub[2]), 10, 32)
		}

		if err != nil || n >= ' ' || n == '\t' || n == '\n' || n == '\r' {
			return m
		}

		return []byte(string(rune(maskBase + n)))
	}), true
}

// hasMaskRange reports whether raw contains UTF-8 for U+FDD0..U+FDEF (EF B7 90..AF).
func hasMaskRange(raw []byte) bool {
	for i := 0; i+2 < len(raw); i++ {
		if raw[i] == 0xEF && raw[i+1] == 0xB7 && raw[i+2] >= 0x90 && raw[i+2] <= 0xAF {
			return true
		}
	}

	return false
}

func unmaskControl(s string) string {
	if !strings.ContainsFunc(s, isMaskRune) {
		return s
	}

	return strings.Map(func(r rune) rune {
		if isMaskRune(r) {
			return r - maskBase
		}

		return r
	}, s)
}

func isMaskRune(r rune) bool { return r >= maskBase && r < maskBase+' ' }
