package tales

import (
	"context"
	"fmt"
	"io"

	"github.com/kelindar/tales/internal/codec"
)

// queryPayload coalesces nearby selected frames into one range request.
func (l *Service) queryPayload(ctx context.Context, payload codec.ObjectRange, blocks []codec.Block, entries uint32, q frameQuery, wanted []uint32, found *eventSelection) error {
	if len(blocks) == 0 {
		blocks = []codec.Block{{Entries: entries, Size: payload.Size}}
	}
	fromMillis, toMillis := queryMillis(q.day, q.from, q.to)
	dayMillis := q.day.UnixMilli()
	wanted, matches := q.selectBlocks(blocks, wanted, fromMillis, toMillis)
	if matches == 0 {
		return nil
	}
	found.reserve(matches)
	start, stop, step := 0, len(blocks), 1
	if found.limit > 0 && !found.ascending {
		start, stop, step = len(blocks)-1, -1, -1
	}
	for i := start; i != stop; {
		if err := ctx.Err(); err != nil {
			return err
		}
		if wanted[i] == 0 || found.skipBlock(blocks[i], dayMillis, q.writer, q.base) {
			i += step
			continue
		}
		need := found.blockLimit(blocks[i], dayMillis, fromMillis, toMillis)
		last, end := found.rangeEnd(blocks, wanted, q, i, stop, step, need)
		low, high := min(i, last), max(i, last)
		if err := l.readPayload(ctx, payload, blocks[low:high+1], wanted[low:high+1], q, found); err != nil {
			return err
		}
		i = end
	}
	return nil
}

func (found *eventSelection) rangeEnd(blocks []codec.Block, wanted []uint32, q frameQuery, i, stop, step, need int) (int, int) {
	last, count := i, wanted[i]
	end := i + step

	// Bridge small compressed gaps, but never decode skipped frames.
	const gapBudget = 4 << 10
	var gaps int64
	for end != stop && (need == 0 || int(count) < need) {
		if wanted[end] == 0 || found.skipBlock(blocks[end], q.day.UnixMilli(), q.writer, q.base) {
			gaps += blocks[end].Size
			if gaps > gapBudget {
				break
			}
		} else {
			last = end
			count += wanted[end]
		}
		end += step
	}
	return last, end
}

func (s *eventSelection) index(i, n int) int {
	if s.limit > 0 && !s.ascending {
		return n - 1 - i
	}
	return i
}

func (q frameQuery) selectBlocks(blocks []codec.Block, wanted []uint32, fromMillis, toMillis uint32) ([]uint32, int) {
	switch {
	case q.dense:
		wanted = make([]uint32, len(blocks))
		for i := range blocks {
			wanted[i] = blocks[i].Entries
		}
	case wanted == nil:
		var counts blockCounts
		q.selected.Range(func(value uint32) bool {
			counts.add(blocks, value)
			return true
		})
		wanted = counts.wanted
		if wanted == nil {
			return nil, 0
		}
	}
	var matches int
	for i, block := range blocks {
		if block.Time != nil && (block.Time[0] > toMillis || block.Time[1] < fromMillis) {
			wanted[i] = 0
		}
		matches += int(wanted[i])
	}
	return wanted, matches
}

type blockCounts struct {
	wanted []uint32
	index  int
}

// add receives ascending ordinals within a single source. Legacy payloads
// without a directory are one block.
func (c *blockCounts) add(blocks []codec.Block, ordinal uint32) {
	if c.wanted == nil {
		c.wanted = make([]uint32, max(1, len(blocks)))
	}
	for c.index+1 < len(blocks) && ordinal >= blocks[c.index+1].First {
		c.index++
	}
	c.wanted[c.index]++
}

func (l *Service) readPayload(ctx context.Context, payload codec.ObjectRange, blocks []codec.Block, wanted []uint32, q frameQuery, found *eventSelection) error {
	last := blocks[len(blocks)-1]
	size := last.Offset + last.Size - blocks[0].Offset
	data, err := l.s3Client.DownloadRange(ctx, payload.Key, payload.ETag, payload.Offset+blocks[0].Offset, size)
	switch {
	case err != nil:
		return err
	case int64(len(data)) != size:
		return fmt.Errorf("read payload blocks: %w", io.ErrUnexpectedEOF)
	}
	for i := range blocks {
		index := found.index(i, len(blocks))
		block := blocks[index]
		if wanted[index] == 0 || found.skipBlock(block, q.day.UnixMilli(), q.writer, q.base) {
			continue
		}
		offset := block.Offset - blocks[0].Offset
		raw, err := l.codec.Decompress(data[offset : offset+block.Size])
		if err != nil {
			return fmt.Errorf("decompress payload block: %w", err)
		}
		if err := found.collectFrames(raw, block.Entries, block.First, q); err != nil {
			return err
		}
	}
	return nil
}
