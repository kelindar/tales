package buffer

import (
	"bytes"
	"strings"
	"testing"
	"time"

	"github.com/kelindar/roaring"
	"github.com/kelindar/tales/internal/codec"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestBatchSnapshot(t *testing.T) {
	c, err := codec.NewCodec()
	require.NoError(t, err)
	defer c.Close()
	buf := New(2, c)
	day := time.Date(2026, 7, 19, 0, 0, 0, 0, time.UTC)
	first, _ := codec.NewLogEntry(10, "a", []uint32{9, 1})
	second, _ := codec.NewLogEntry(10, "b", []uint32{1})
	assert.Zero(t, cap(buf.data))
	assert.Error(t, buf.Add(day, first[:len(first)-1]))
	assert.Error(t, buf.Add(day, append(first, 0)))
	assert.Zero(t, buf.Size())
	require.NoError(t, buf.Add(day, first))
	require.Equal(t, day, buf.Day())
	require.Positive(t, buf.Bytes())
	require.NoError(t, buf.Add(day, second))
	require.Error(t, buf.Add(day, first))

	_, snapshot, count := buf.Snapshot()
	assert.Same(t, &snapshot[0], &buf.data[0])
	assert.Equal(t, len(snapshot), cap(snapshot))
	require.Equal(t, uint32(2), count)

	batch, err := buf.Take()
	require.NoError(t, err)
	require.Equal(t, uint32(2), batch.Entries)
	require.Equal(t, [2]uint32{10, 10}, batch.Time)
	assert.Zero(t, batch.Actors[1].Offset)
	assert.Equal(t, batch.Actors[1].Size, batch.Actors[9].Offset)
	bitmap, err := roaring.ReadFrom(bytes.NewReader(batch.Payload[:batch.Actors[1].Size]))
	require.NoError(t, err)
	require.True(t, bitmap.Contains(0))
	require.True(t, bitmap.Contains(1))
	require.Zero(t, buf.Size())
	require.Zero(t, buf.Bytes())
	require.True(t, buf.Day().IsZero())
	assert.Same(t, &snapshot[0], &batch.Raw[0])
	require.NoError(t, buf.Add(day, second))
	assert.Equal(t, []byte(first), snapshot[:len(first)])

	raw, err := c.Decompress(batch.Payload[batch.BitmapSize:])
	require.NoError(t, err)
	_, err = codec.ValidateEntries(raw, 2)
	require.NoError(t, err)
}

func TestBlockBoundaries(t *testing.T) {
	c, err := codec.NewCodec()
	require.NoError(t, err)
	defer c.Close()
	day := time.Date(2026, 7, 10, 0, 0, 0, 0, time.UTC)
	for _, sizes := range [][]int{{65535}, {65535, 65535, 65535, 65535, 12}, {65535, 65535, 65535, 65535, 12, 12}} {
		buf := New(len(sizes), c)
		for _, size := range sizes {
			entry, err := codec.NewLogEntry(0, strings.Repeat("x", size-12), []uint32{1})
			require.NoError(t, err)
			require.NoError(t, buf.Add(day, entry))
		}
		batch, err := buf.Take()
		require.NoError(t, err)
		require.NoError(t, codec.ValidateBlocks(1, batch.Blocks, batch.Entries, int64(len(batch.Payload[batch.BitmapSize:]))))
		var rebuilt []byte
		for _, block := range batch.Blocks {
			assert.Equal(t, &[2]uint32{0, 0}, block.Time)
			raw, err := c.Decompress(batch.Payload[batch.BitmapSize:][block.Offset : block.Offset+block.Size])
			require.NoError(t, err)
			assert.LessOrEqual(t, len(raw), 256<<10)
			_, err = codec.ValidateEntries(raw, block.Entries)
			require.NoError(t, err)
			rebuilt = append(rebuilt, raw...)
		}
		assert.Equal(t, batch.Raw, rebuilt)
		empty, err := buf.Take()
		require.NoError(t, err)
		assert.Nil(t, empty)
	}

	t.Run("exact fit", func(t *testing.T) {
		buf := New(6, c)
		for _, size := range []int{65532, 65532, 65532, 65532, 16, 12} {
			entry, err := codec.NewLogEntry(0, strings.Repeat("x", size-12), []uint32{1})
			require.NoError(t, err)
			require.NoError(t, buf.Add(day, entry))
		}
		batch, err := buf.Take()
		require.NoError(t, err)
		require.Len(t, batch.Blocks, 2)
		assert.Equal(t, uint32(5), batch.Blocks[0].Entries)
		assert.Equal(t, uint32(5), batch.Blocks[1].First)
	})

	t.Run("malformed frame", func(t *testing.T) {
		buf := New(1, c)
		err := buf.Add(day, []byte{1})
		assert.Error(t, err)
	})

	t.Run("clock rollback", func(t *testing.T) {
		buf := New(3, c)
		for _, millis := range []uint32{30, 0, 10} {
			entry, err := codec.NewLogEntry(millis, "event", []uint32{1})
			require.NoError(t, err)
			require.NoError(t, buf.Add(day, entry))
		}
		batch, err := buf.Take()
		require.NoError(t, err)
		require.Len(t, batch.Blocks, 1)
		assert.Equal(t, &[2]uint32{0, 30}, batch.Blocks[0].Time)
	})
}

func TestBufferDayGuard(t *testing.T) {
	c, _ := codec.NewCodec()
	defer c.Close()
	buf := New(2, c)
	entry, _ := codec.NewLogEntry(0, "x", []uint32{1})
	day := time.Date(2026, 7, 19, 0, 0, 0, 0, time.UTC)
	require.NoError(t, buf.Add(day, entry))
	require.Error(t, buf.Add(day.AddDate(0, 0, 1), entry))
}

func BenchmarkBatch(b *testing.B) {
	c, err := codec.NewCodec()
	require.NoError(b, err)
	defer c.Close()
	day := time.Now().UTC()
	entry, err := codec.NewLogEntry(1, strings.Repeat("x", 1012), []uint32{1})
	require.NoError(b, err)
	buf := New(8192, c)
	b.ReportAllocs()
	for b.Loop() {
		for range 8192 {
			if err := buf.Add(day, entry); err != nil {
				b.Fatal(err)
			}
		}
		if _, err := buf.Take(); err != nil {
			b.Fatal(err)
		}
	}
}
