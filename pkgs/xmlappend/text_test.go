package xmlappend_test

import (
	"encoding/xml"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/gopherstack/pkgs/xmlappend"
)

func TestAppendText(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name string
		in   string
		want string
	}{
		{name: "plain", in: "a/b.txt", want: "a/b.txt"},
		{name: "c0", in: "a\x01b", want: "a&#x1;b"},
		{name: "nul", in: "\x00", want: "&#x0;"},
		{name: "upper hex", in: "\x1f", want: "&#x1F;"},
		{name: "whitespace refs", in: "\t\n\r", want: "&#x9;&#xA;&#xD;"},
		{name: "specials", in: `<&>"'`, want: "&lt;&amp;&gt;&#34;&#39;"},
		{name: "del and c1 raw", in: "\x7f\u0085", want: "\x7f\u0085"},
		{name: "unicode", in: "é世\U0001F600", want: "é世\U0001F600"},
		{name: "fffe", in: "a￾b￿", want: "a&#xFFFE;b&#xFFFF;"},
		{name: "bad utf8", in: "a\xffb", want: "a�b"},
		{name: "mixed", in: "\x01<\xc3\xa9\x02", want: "&#x1;&lt;é&#x2;"},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			assert.Equal(t, tt.want, string(xmlappend.AppendText(nil, tt.in)))
		})
	}
}

func TestTextMarshalMatchesEscapedForValidChars(t *testing.T) {
	t.Parallel()

	type doc struct {
		XMLName xml.Name       `xml:"R"`
		V       xmlappend.Text `xml:"V"`
		O       xmlappend.Text `xml:"O,omitempty"`
	}

	tests := []struct {
		name string
		in   string
		want string
	}{
		{name: "plain", in: "a<b>&\"'\t\n", want: "<R><V>a&lt;b&gt;&amp;&#34;&#39;&#x9;&#xA;</V></R>"},
		{name: "control", in: "a\x01b", want: "<R><V>a&#x1;b</V></R>"},
		{name: "empty", in: "", want: "<R><V></V></R>"},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			out, err := xml.Marshal(doc{V: xmlappend.Text(tt.in)})
			require.NoError(t, err)
			assert.Equal(t, tt.want, string(out))
		})
	}
}
