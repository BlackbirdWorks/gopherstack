package dataplane_test

import (
	"bytes"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/gopherstack/services/dax/dataplane"
)

func TestNestingDepthIsBounded(t *testing.T) {
	t.Parallel()

	const depth = 200000

	tests := []struct {
		name   string
		unit   []byte
		decode bool
	}{
		{name: "skip arrays", unit: []byte{0x81}},
		{name: "skip maps", unit: []byte{0xa1, 0x61, 'a'}},
		{name: "skip tags", unit: []byte{0xc1}},
		{name: "decode arrays", unit: []byte{0x81}, decode: true},
		{name: "decode maps", unit: []byte{0xa1, 0x61, 'a'}, decode: true},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			data := append(bytes.Repeat(tt.unit, depth), 0x00)
			r := dataplane.NewTestReader(bytes.NewReader(data))

			var err error
			if tt.decode {
				_, err = dataplane.DecodeAttributeValueForTest(r)
			} else {
				err = dataplane.SkipForTest(r)
			}

			require.Error(t, err)
			assert.ErrorContains(t, err, "nesting too deep")
		})
	}
}

func TestNestingWithinLimitSkips(t *testing.T) {
	t.Parallel()

	data := append(bytes.Repeat([]byte{0x81}, 30), 0x00)
	require.NoError(t, dataplane.SkipForTest(dataplane.NewTestReader(bytes.NewReader(data))))
}

func TestHugeDeclaredCountsFailWithoutAllocating(t *testing.T) {
	t.Parallel()

	huge := []byte{0x1a, 0x3f, 0xff, 0xff, 0xff}

	tests := []struct {
		run  func(r *dataplane.TestReader) error
		name string
		data []byte
	}{
		{
			name: "list attribute",
			data: append([]byte{0x9a, 0x3f, 0xff, 0xff, 0xff}, 0x00),
			run: func(r *dataplane.TestReader) error {
				_, err := dataplane.DecodeAttributeValueForTest(r)

				return err
			},
		},
		{
			name: "map attribute",
			data: []byte{0xba, 0x3f, 0xff, 0xff, 0xff, 0x61, 'a', 0x00},
			run: func(r *dataplane.TestReader) error {
				_, err := dataplane.DecodeAttributeValueForTest(r)

				return err
			},
		},
		{
			name: "huge byte string",
			data: []byte{0x5a, 0x3f, 0xff, 0xff, 0xff, 0x01},
			run: func(r *dataplane.TestReader) error {
				_, err := dataplane.ReadBytesForTest(r)

				return err
			},
		},
		{
			name: "count above api limit",
			data: append([]byte{0x9a, 0x00, 0x00, 0x00, 0x65}, huge...),
			run: func(r *dataplane.TestReader) error {
				_, err := dataplane.ReadArrayLengthMaxForTest(r, 100)

				return err
			},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			require.Error(t, tt.run(dataplane.NewTestReader(bytes.NewReader(tt.data))))
		})
	}
}
