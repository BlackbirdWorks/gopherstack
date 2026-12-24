package xmlappend

import (
	"encoding/xml"
	"strconv"
	"strings"
	"unicode/utf8"
)

// Text is a string that encodes like a plain string, except characters
// outside the XML 1.0 Char range become numeric character references instead
// of encoding/xml's U+FFFD, so clients can recover the original text.
type Text string

// MarshalXML implements xml.Marshaler.
func (t Text) MarshalXML(e *xml.Encoder, start xml.StartElement) error {
	return e.EncodeElement(rawInner{Inner: string(AppendText(nil, string(t)))}, start)
}

type rawInner struct {
	Inner string `xml:",innerxml"`
}

// AppendText appends s escaped like [Escaped], but writes each character
// outside the XML 1.0 Char range (C0 controls other than tab, LF and CR;
// U+FFFE; U+FFFF) as a numeric reference such as &#x1;. Invalid UTF-8 bytes
// still become U+FFFD.
func AppendText(buf []byte, s string) []byte {
	start := 0

	for i := 0; i < len(s); {
		c := s[i]
		width := 1
		esc := ""

		if c < utf8.RuneSelf {
			esc = escapeSeq(c)
			if esc == "" && c < ' ' && c != '\t' && c != '\n' && c != '\r' {
				esc = Reference(rune(c))
			}
		} else {
			var r rune

			r, width = utf8.DecodeRuneInString(s[i:])

			switch {
			case r == utf8.RuneError && width == 1:
				esc = string(utf8.RuneError)
			case r == 0xFFFE || r == 0xFFFF:
				esc = Reference(r)
			}
		}

		if esc != "" {
			buf = append(buf, s[start:i]...)
			buf = append(buf, esc...)
			start = i + width
		}

		i += width
	}

	return append(buf, s[start:]...)
}

// Reference returns r as an uppercase-hex numeric character reference.
func Reference(r rune) string {
	return "&#x" + strings.ToUpper(strconv.FormatInt(int64(r), 16)) + ";"
}
