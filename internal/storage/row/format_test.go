package row

import (
	"bytes"
	"encoding/binary"
	"testing"

	"github.com/stretchr/testify/require"
)

// appendV2 encodes r in version 2, the format before the cellLive flag.
func appendV2(r *Row) []byte { return appendOld(r, 2) }

// appendV3 encodes r in version 3, the format before the valueDropped bit.
func appendV3(r *Row) []byte { return appendOld(r, 3) }

func appendOld(r *Row, ver byte) []byte {
	flags := byte(0)
	if !r.Deletion.IsLive() {
		flags |= flagHasDeletion
	}
	dst := []byte{ver, flags}
	if flags&flagHasDeletion != 0 {
		dst = binary.AppendVarint(dst, r.Deletion.MarkedForDeleteAt)
		dst = binary.AppendVarint(dst, r.Deletion.LocalDeletionTime)
	}
	dst = binary.AppendUvarint(dst, uint64(len(r.Cells)))
	for i := range r.Cells {
		c := &r.Cells[i]
		f := uint64(0)
		if c.Path != nil {
			f |= cellHasPath
		}
		if c.Counter {
			f |= cellCounter
		}
		if c.ComplexDeletion {
			f |= cellComplexDeletion
		}
		live := ver == 3 && c.LocalDeletionTime == NoDeletionTime && c.TTL == 0
		if ver == 2 {
			dst = binary.AppendUvarint(dst, uint64(c.Column)<<3|f)
		} else {
			if live {
				f |= cellLive
			}
			dst = binary.AppendUvarint(dst, uint64(c.Column)<<4|f)
		}
		if c.Path != nil {
			dst = binary.AppendUvarint(dst, uint64(len(c.Path)))
			dst = append(dst, c.Path...)
		}
		dst = binary.AppendVarint(dst, c.Timestamp)
		if !live {
			dst = binary.AppendVarint(dst, c.LocalDeletionTime)
			dst = binary.AppendUvarint(dst, uint64(c.TTL))
		}
		if !c.IsTombstone() {
			dst = binary.AppendUvarint(dst, uint64(len(c.Value)))
			dst = append(dst, c.Value...)
		}
	}
	return dst
}

func formatRow() *Row {
	return &Row{
		Deletion: Deletion{MarkedForDeleteAt: 5, LocalDeletionTime: 100},
		Cells: []Cell{
			live(1, 10, "a"),
			tombstone(2, 11, 200),
			expiring(3, 12, 300, 60, "c"),
			{Column: 4, ComplexDeletion: true, Timestamp: 13, LocalDeletionTime: 400},
			{Column: 4, Path: []byte{1}, Timestamp: 14, LocalDeletionTime: NoDeletionTime, Value: []byte("e1")},
			{Column: 4, Path: []byte{2}, Timestamp: 15, LocalDeletionTime: 500, TTL: 9, Value: []byte("e2")},
			live(1<<20, 17, "wide column id"),
		},
	}
}

// TestFormatV4 checks that version 4 round-trips every kind of cell, that
// versions 2 and 3 values still decode and merge, and that live cells lose
// their deletion time and TTL.
func TestFormatV4(t *testing.T) {
	r := formatRow()
	v4, v3, v2 := Append(nil, r), appendV3(r), appendV2(r)
	require.Equal(t, byte(4), v4[0])
	// Version 4 differs from version 3 only in the TTL field.
	got, err := Decode(v3)
	require.NoError(t, err)
	require.Equal(t, r, got)
	m, err := Merge(nil, v3, v3)
	require.NoError(t, err)
	require.Equal(t, v4, m)
	v3 = v4
	for _, v := range [][]byte{v3, v2} {
		got, err := Decode(v)
		require.NoError(t, err)
		require.Equal(t, r, got)
	}
	// Three live cells without TTL (columns 1, 4 element 1, 1<<20): 10
	// bytes of local deletion time and 1 of TTL each.
	require.Equal(t, len(v2)-3*11, len(v3))

	// A counter (a row deletion deletes counters, so in a row without).
	counter := &Row{Deletion: Deletion{MarkedForDeleteAt: NoTimestamp}, Cells: []Cell{
		{Column: 5, Counter: true, Timestamp: 16, LocalDeletionTime: NoDeletionTime, Value: bytes.Repeat([]byte{7}, counterShardSize)},
	}}
	for _, v := range [][]byte{Append(nil, counter), appendV2(counter), appendV3(counter)} {
		got, err := Decode(v)
		require.NoError(t, err)
		require.Equal(t, counter, got)
	}

	// Merging a version 2 value gives the current encoding.
	other := Append(nil, &Row{Deletion: Deletion{MarkedForDeleteAt: NoTimestamp}, Cells: []Cell{live(2, 20, "b")}})
	m2, err := Merge(nil, v2, other)
	require.NoError(t, err)
	m3, err := Merge(nil, v3, other)
	require.NoError(t, err)
	require.Equal(t, m3, m2)
	m2, err = Merge(nil, v2, v2)
	require.NoError(t, err)
	require.Equal(t, v3, m2)

	// Version 2 statistics and purging read the same values.
	s2, err := Summarize(v2, nil)
	require.NoError(t, err)
	s3, err := Summarize(v3, nil)
	require.NoError(t, err)
	require.Equal(t, s3, s2)

	_, err = Decode([]byte{5, 0, 0})
	require.ErrorIs(t, err, ErrCorrupt)
}

// TestFormatValueDropped checks that a cell whose value was dropped
// round-trips without its value, and that the flag on a cell without TTL is
// rejected.
func TestFormatValueDropped(t *testing.T) {
	c := expiring(3, 12, 300, 60, "")
	c.dropValue()
	r := &Row{Deletion: Deletion{MarkedForDeleteAt: NoTimestamp}, Cells: []Cell{c}}
	v := Append(nil, r)
	got, err := Decode(v)
	require.NoError(t, err)
	require.Equal(t, r, got)
	kept := Append(nil, &Row{Deletion: Deletion{MarkedForDeleteAt: NoTimestamp}, Cells: []Cell{expiring(3, 12, 300, 60, "")}})
	require.Equal(t, len(kept)-1, len(v), "no value length")

	bad := Append(nil, &Row{Deletion: Deletion{MarkedForDeleteAt: NoTimestamp}, Cells: []Cell{tombstone(2, 11, 200)}})
	bad[len(bad)-1] |= ttlValueDropped // a tombstone ends with its TTL
	_, err = Decode(bad)
	require.ErrorIs(t, err, ErrCorrupt)
}
