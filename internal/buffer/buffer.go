package buffer

import (
	"bytes"
	"fmt"
	"maps"
	"math"
	"slices"
	"time"

	"github.com/kelindar/roaring"
	"github.com/kelindar/tales/internal/codec"
)

type Buffer struct {
	codec  *codec.Codec
	data   []byte
	hint   int
	index  map[uint32]*roaring.Bitmap
	count  int
	max    int
	day    time.Time
	blocks []codec.Block
}

func New(maxEntries int, c *codec.Codec) *Buffer {
	return &Buffer{codec: c, index: make(map[uint32]*roaring.Bitmap), max: maxEntries}
}

func (b *Buffer) Size() int      { return b.count }
func (b *Buffer) Bytes() int     { return len(b.data) }
func (b *Buffer) Day() time.Time { return b.day }

func (b *Buffer) Add(day time.Time, entry codec.LogEntry) error {
	if b.count >= b.max {
		return fmt.Errorf("event buffer full")
	}
	if b.count > 0 && !b.day.Equal(day) {
		return fmt.Errorf("event day changed")
	}
	if _, size, err := codec.ValidateEntry(entry); err != nil {
		return err
	} else if size != len(entry) {
		return fmt.Errorf("trailing event bytes")
	}

	const target = 256 << 10
	millis := entry.Millis()
	ordinal := uint32(b.count)
	b.day = day

	// Size tracks raw bytes until Take replaces it with the compressed size.
	if len(b.blocks) == 0 || b.blocks[len(b.blocks)-1].Size+int64(len(entry)) > target {
		b.blocks = append(b.blocks, codec.Block{First: ordinal, Time: &[2]uint32{millis, millis}})
	}
	block := &b.blocks[len(b.blocks)-1]
	block.Entries++
	block.Size += int64(len(entry))
	block.Time[0] = min(block.Time[0], millis)
	block.Time[1] = max(block.Time[1], millis)

	if needed := len(b.data) + len(entry); needed > cap(b.data) {
		// Allocate lazily. Repeated batches usually fit their predecessor.
		growth := min(2*cap(b.data), codec.ChunkTarget+math.MaxUint16)
		data := make([]byte, len(b.data), max(needed, b.hint, growth))
		copy(data, b.data)
		b.data = data
	}
	b.data = append(b.data, entry...)
	b.count++
	for actor := range entry.Actors() {
		bm := b.index[actor]
		if bm == nil {
			bm = roaring.New()
			b.index[actor] = bm
		}
		bm.Set(ordinal)
	}
	return nil
}

type Batch struct {
	codec.ChunkEntry
	Day     time.Time
	Raw     []byte
	Payload []byte
}

func (b *Buffer) Take() (*Batch, error) {
	if b.count == 0 {
		return nil, nil
	}

	var buf bytes.Buffer
	actors := make(map[uint32]codec.Range, len(b.index))
	for _, actor := range slices.Sorted(maps.Keys(b.index)) {
		start := int64(buf.Len())
		size, err := b.index[actor].WriteTo(&buf)
		if err != nil {
			return nil, err
		}
		actors[actor] = codec.Range{Offset: start, Size: size}
	}

	meta := codec.ChunkEntry{
		Version: 1, Blocks: b.blocks, Entries: uint32(b.count), Time: *b.blocks[0].Time,
		Actors: actors, BitmapSize: int64(buf.Len()),
	}
	payload := buf.Bytes()
	raw := b.data
	for i := range b.blocks {
		block := &b.blocks[i]
		start := int64(len(payload))
		payload = b.codec.Append(payload, raw[:block.Size])
		raw = raw[block.Size:]
		block.Offset = start - meta.BitmapSize
		block.Size = int64(len(payload)) - start
		meta.Time[0] = min(meta.Time[0], block.Time[0])
		meta.Time[1] = max(meta.Time[1], block.Time[1])
	}
	meta.Size = int64(len(payload))
	meta.Data = codec.Range{Offset: meta.BitmapSize, Size: meta.Size - meta.BitmapSize}
	batch := &Batch{ChunkEntry: meta, Day: b.day, Raw: b.data, Payload: payload}

	// Snapshots can outlive the batch, so never reuse its backing array.
	clear(b.index)
	*b = Buffer{codec: b.codec, index: b.index, max: b.max, hint: len(b.data)}
	return batch, nil
}

// Snapshot returns a read-only prefix that remains valid across Add and Take.
func (b *Buffer) Snapshot() (time.Time, []byte, uint32) {
	return b.day, slices.Clip(b.data), uint32(b.count)
}
