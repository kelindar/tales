// Copyright (c) Roman Atachiants and contributors. All rights reserved.
// Licensed under the MIT license. See LICENSE file in the project root

package tales

import (
	"bytes"
	"cmp"
	"context"
	"errors"
	"fmt"
	"path"
	"slices"
	"sort"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/kelindar/async"
	"github.com/kelindar/roaring"
	"github.com/kelindar/tales/internal/codec"
	"github.com/kelindar/tales/internal/s3"
)

type discoveryCache struct {
	at        time.Time
	manifests []*codec.Manifest
}

type writerCutoff struct {
	sequence  uint64
	committed bool
}

type localChunk struct {
	day      time.Time
	sequence uint64
	base     uint64
	entries  uint32
	raw      []byte
}

type querySnapshot struct {
	local   []localChunk
	cutoffs map[string]writerCutoff
}

type eventRef struct {
	event    Event
	millis   int64
	writer   uint64
	position uint64
}

type invalidBitmapError struct{ err error }

func (e invalidBitmapError) Error() string { return e.err.Error() }
func (e invalidBitmapError) Unwrap() error { return e.err }

// Page returns at most limit matching events from one inclusive bound toward
// the other, ascending when from <= to and descending otherwise. The cursor is
// exclusive; an empty next cursor ends iteration.
func (l *Service) Page(ctx context.Context, from, to time.Time, cursor Cursor, limit int, actors ...uint32) ([]Event, Cursor, error) {
	if err := validatePage(ctx, limit, actors); err != nil {
		return nil, Zero, err
	}
	position, err := decodeCursor(cursor)
	if err != nil {
		return nil, Zero, err
	}
	window := newWindow(from.UTC(), to.UTC())
	if position != nil {
		at := time.UnixMilli(position.millis)
		if at.Before(window.lower) || at.After(window.upper) {
			return nil, Zero, fmt.Errorf("cursor timestamp outside query range")
		}
		if window.ascending {
			window.lower = at
		} else {
			window.upper = at
		}
		window.position = position
	}
	if err := l.begin(); err != nil {
		return nil, Zero, err
	}
	defer l.active.Done()

	snapshot, err := l.acquireSnapshot(ctx)
	if err != nil {
		return nil, Zero, err
	}
	events := make([]Event, 0, limit)
	var more bool
	var last eventRef
	err = l.scan(ctx, snapshot, window, actors, limit+1, func(ref eventRef) bool {
		if len(events) == limit {
			more = true
			return false
		}
		events = append(events, ref.event)
		last = ref
		return true
	})
	if err != nil {
		return nil, Zero, err
	}
	if !more {
		return events, Zero, nil
	}
	next, err := encodeCursor(last)
	if err != nil {
		return nil, Zero, err
	}
	return events, next, nil
}

func validatePage(ctx context.Context, limit int, actors []uint32) error {
	switch {
	case ctx == nil:
		return fmt.Errorf("nil context")
	case ctx.Err() != nil:
		return ctx.Err()
	case len(actors) == 0:
		return fmt.Errorf("no actors specified")
	case limit < 1:
		return fmt.Errorf("limit must be at least 1")
	case limit > 1000:
		return fmt.Errorf("limit exceeds maximum of 1000")
	}
	return nil
}

type queryWindow struct {
	lower, upper time.Time
	ascending    bool
	position     *cursorPosition
}

func newWindow(from, to time.Time) queryWindow {
	if from.After(to) {
		return queryWindow{lower: to, upper: from}
	}
	return queryWindow{lower: from, upper: to, ascending: true}
}

func (l *Service) scan(ctx context.Context, snapshot querySnapshot, window queryWindow, actors []uint32, limit int, yield func(eventRef) bool) error {
	actors = uniqueActors(actors)
	first, last, step := dayOf(window.lower), dayOf(window.upper), 1
	if !window.ascending {
		first, last, step = last, first, -1
	}
	for day := first; ; day = day.AddDate(0, 0, step) {
		if err := ctx.Err(); err != nil {
			return err
		}
		found := eventSelection{limit: limit, ascending: window.ascending, position: window.position}
		if err := l.queryDay(ctx, snapshot, day, window.lower, window.upper, actors, &found); err != nil {
			return err
		}
		sortEventRefs(found.refs, window.ascending)
		for _, ref := range found.refs {
			if !yield(ref) {
				return nil
			}
		}
		if day.Equal(last) {
			return nil
		}
		if limit > 0 {
			limit -= len(found.refs)
		}
	}
}

func skipBeforeCursor(ref eventRef, position *cursorPosition, ascending bool) bool {
	if position == nil {
		return false
	}
	order := ref.key().compare(*position)
	return ascending && order <= 0 || !ascending && order >= 0
}

func (r *eventRef) key() cursorPosition { return cursorPosition{r.millis, r.writer, r.position} }

func compareEventRefs(a, b eventRef) int { return a.key().compare(b.key()) }

func (a cursorPosition) compare(b cursorPosition) int {
	if a.millis != b.millis {
		return cmp.Compare(a.millis, b.millis)
	}
	if a.writer != b.writer {
		return cmp.Compare(a.writer, b.writer)
	}
	return cmp.Compare(a.position, b.position)
}

func sortEventRefs(refs []eventRef, ascending bool) {
	slices.SortFunc(refs, compareEventRefs)
	if !ascending {
		slices.Reverse(refs)
	}
}

func (l *Service) queryDay(ctx context.Context, snapshot querySnapshot, day, from, to time.Time, actors []uint32, found *eventSelection) error {
	key := dayKey(day)
	meta, compact, err := l.compactMetadata(ctx, key)
	if err != nil {
		return err
	}
	if compact {
		err = l.queryCompactDay(ctx, snapshot, day, from, to, actors, meta, found)
		var invalid invalidBitmapError
		switch {
		case s3.IsNoSuchKey(err) || errors.As(err, &invalid):
			l.cacheMu.Lock()
			delete(l.compactMeta, key)
			l.cacheMu.Unlock()
			clear(found.refs)
			found.refs = found.refs[:0]
			err = l.queryWriterDay(ctx, snapshot, day, from, to, actors, nil, found)
		case err == nil:
			// Compaction covers a prefix of each writer's manifest. Include
			// chunks committed after that snapshot, even during publication.
			err = l.queryWriterDay(ctx, snapshot, day, from, to, actors, meta.Sources, found)
		}
	} else {
		err = l.queryWriterDay(ctx, snapshot, day, from, to, actors, nil, found)
	}
	if err != nil {
		return err
	}
	for _, local := range snapshot.local {
		if local.day.Equal(day) {
			found.reserve(int(local.entries))
			writer, err := strconv.ParseUint(l.config.WriterID, 16, 64)
			if err != nil {
				return err
			}
			if err := found.collectFrames(local.raw, local.entries, 0, frameQuery{day: day, from: from, to: to, actors: actors, writer: writer, base: local.base}); err != nil {
				return fmt.Errorf("query local snapshot: %w", err)
			}
		}
	}
	return nil
}

func (l *Service) queryWriterDay(ctx context.Context, snapshot querySnapshot, day, from, to time.Time, actors []uint32, covered []codec.CompactSource, found *eventSelection) error {
	manifests, err := l.discoverManifests(ctx, day)
	if err != nil {
		return err
	}
	for _, m := range manifests {
		last := sort.Search(len(covered), func(i int) bool { return covered[i].Writer > m.Writer }) - 1
		var first uint64
		if last >= 0 && covered[last].Writer == m.Writer {
			first = uint64(covered[last].Sequence) + 1
		}
		if first >= uint64(len(m.Chunks)) {
			continue
		}
		writer, err := strconv.ParseUint(m.Writer, 16, 64)
		if err != nil {
			return fmt.Errorf("invalid writer ID %q", m.Writer)
		}
		q := frameQuery{day: day, from: from, to: to, writer: writer, actors: actors}
		if err := l.queryManifest(ctx, snapshot, m, int(first), q, found); err != nil {
			return err
		}
	}
	return nil
}

func (l *Service) queryManifest(ctx context.Context, snapshot querySnapshot, m *codec.Manifest, first int, q frameQuery, found *eventSelection) error {
	low, high := queryMillis(q.day, q.from, q.to)
	reverse := found.limit > 0 && !found.ascending
	var base uint64
	if reverse {
		base = manifestEntries(m)
	} else {
		for i := range first {
			base += uint64(m.Chunks[i].Entries)
		}
	}
	chunks := m.Chunks[first:]
	for i := range chunks {
		chunk := &chunks[found.index(i, len(chunks))]
		if reverse {
			base -= uint64(chunk.Entries)
		}
		q.base = base
		if !reverse {
			base += uint64(chunk.Entries)
		}
		seq := uint64(chunk.Sequence)
		if !chunk.Between(low, high) || l.skipSnapshot(snapshot, m.Day, m.Writer, seq) {
			continue
		}
		if found.skipChunk(q, chunk.Time, chunk.Entries) {
			continue
		}
		key := keyOfChunk(m.Day, m.Writer, seq)
		selected, err := l.chunkOrdinals(ctx, key, chunk.ETag, chunk.Actors, uint64(chunk.Entries), q.actors)
		if err != nil {
			return err
		}
		if selected == nil {
			continue
		}
		q.selected = selected
		q.dense = selected.Count() == int(chunk.Entries)
		payload := codec.ObjectRange{Key: key, ETag: chunk.ETag, Offset: chunk.Data.Offset, Size: chunk.Data.Size}
		if err := l.queryPayload(ctx, payload, chunk.Blocks, chunk.Entries, q, nil, found); err != nil {
			return err
		}
	}
	return nil
}

func (l *Service) skipSnapshot(snapshot querySnapshot, day, writer string, sequence uint64) bool {
	if writer != l.config.WriterID {
		return false
	}
	cutoff, ok := snapshot.cutoffs[day]
	return ok && (!cutoff.committed || sequence > cutoff.sequence)
}

func (l *Service) queryCompactDay(ctx context.Context, snapshot querySnapshot, day, from, to time.Time, actors []uint32, meta *codec.CompactMetadata, found *eventSelection) error {
	selected, err := l.chunkOrdinals(ctx, meta.Index.Key, meta.Index.ETag, meta.Actors, compactEntries(meta), actors)
	if err != nil || selected == nil {
		return err
	}

	counts := compactCounts(meta, selected)
	low, high := queryMillis(day, from, to)
	q := frameQuery{day: day, from: from, to: to, selected: selected, dense: counts == nil}
	var writer string
	for i := range meta.Sources {
		i = found.index(i, len(meta.Sources))
		src := &meta.Sources[i]
		if src.Writer != writer {
			writer = src.Writer
			q.writer, err = strconv.ParseUint(src.Writer, 16, 64)
			if err != nil {
				return fmt.Errorf("invalid writer ID %q", src.Writer)
			}
		}

		// Validated sources are contiguous and start at sequence zero per writer.
		q.base = src.Base - meta.Sources[i-int(src.Sequence)].Base
		q.indexBase = uint32(src.Base)
		if src.Time[0] > high || src.Time[1] < low || l.skipSnapshot(snapshot, meta.Day, src.Writer, uint64(src.Sequence)) {
			continue
		}
		if found.skipChunk(q, src.Time, src.Entries) {
			continue
		}
		var wanted []uint32
		if counts != nil {
			wanted = counts[i].wanted
			if wanted == nil {
				continue
			}
		}
		if err := l.queryPayload(ctx, src.Payload, src.Blocks, src.Entries, q, wanted, found); err != nil {
			return err
		}
	}
	return nil
}

func compactCounts(meta *codec.CompactMetadata, selected *roaring.Bitmap) []blockCounts {
	// Count matches once in global ordinal order. Keep the original bitmap
	// for frame membership, including sources belonging to different writers.
	var counts []blockCounts
	if uint64(selected.Count()) != compactEntries(meta) {
		counts = make([]blockCounts, len(meta.Sources))
		i := 0
		selected.Range(func(value uint32) bool {
			for i+1 < len(meta.Sources) && uint64(value) >= meta.Sources[i+1].Base {
				i++
			}
			src := &meta.Sources[i]
			counts[i].add(src.Blocks, value-uint32(src.Base))
			return true
		})
	}
	return counts
}

func (l *Service) chunkOrdinals(ctx context.Context, key, etag string, indexes map[uint32]codec.Range, entries uint64, actors []uint32) (*roaring.Bitmap, error) {
	for _, actor := range actors {
		if _, ok := indexes[actor]; !ok {
			return nil, nil
		}
	}

	var selected *roaring.Bitmap
	for _, actor := range actors {
		r := indexes[actor]
		data, err := l.s3Client.DownloadRange(ctx, key, etag, r.Offset, r.Size)
		if err != nil {
			return nil, err
		}
		bitmap, err := decodeBitmap(data, entries)
		if err != nil {
			return nil, invalidBitmapError{err: fmt.Errorf("decode actor %d bitmap: %w", actor, err)}
		}
		if selected == nil {
			selected = bitmap
		} else {
			selected.And(bitmap)
		}
		if selected.Count() == 0 {
			return nil, nil
		}
	}
	return selected, nil
}

type frameQuery struct {
	day, from, to time.Time
	writer, base  uint64
	indexBase     uint32 // Compact ordinals span writers. Cursor positions restart for each writer.
	selected      *roaring.Bitmap
	dense         bool
	actors        []uint32
}

func (s *eventSelection) collectFrames(raw []byte, expected, first uint32, q frameQuery) error {
	start, end := q.from.Sub(q.day), q.to.Sub(q.day)
	dayMillis := q.day.UnixMilli()
	var count uint32
	for len(raw) > 0 {
		if count >= expected {
			return fmt.Errorf("entry count exceeds expected %d", expected)
		}
		entry, size, err := codec.ValidateEntry(raw)
		if err != nil {
			return fmt.Errorf("event %d: %w", count, err)
		}
		ordinal := first + count
		count++
		raw = raw[size:]
		switch {
		case q.selected != nil && !q.selected.Contains(q.indexBase+ordinal):
			continue
		case q.selected == nil && !containsActors(entry, q.actors):
			continue
		}
		millis := entry.Millis()
		if offset := time.Duration(millis) * time.Millisecond; offset < start || offset > end {
			continue
		}
		s.add(eventRef{event: codec.NewEvent(q.day, entry), millis: dayMillis + int64(millis), writer: q.writer, position: q.base + uint64(ordinal)})
	}
	if count != expected {
		return fmt.Errorf("entry count mismatch: got %d, want %d", count, expected)
	}
	return nil
}

func (l *Service) discoverManifests(ctx context.Context, day time.Time) ([]*codec.Manifest, error) {
	key := dayKey(day)
	now := l.config.now().UTC()
	l.cacheMu.Lock()
	cached, ok := l.discovery[key]
	epoch := l.discoveryEpoch
	l.cacheMu.Unlock()
	if ok && now.Sub(cached.at) < l.config.ChunkInterval {
		return cached.manifests, nil
	}

	prefix := key + "/writers"
	var writers []string
	for object, err := range l.s3Client.List(ctx, prefix) {
		if err != nil {
			return nil, err
		}
		if object.Dir {
			writer := path.Base(object.Key)
			if len(writer) == 16 {
				writers = append(writers, writer)
			}
		} else if strings.HasSuffix(object.Key, "/manifest.json") {
			writers = append(writers, path.Base(path.Dir(object.Key)))
		}
	}
	slices.Sort(writers)
	writers = slices.Compact(writers)
	manifests := make([]*codec.Manifest, len(writers))
	tasks := make([]async.Task[struct{}], len(writers))
	errs := make([]error, len(writers))
	for i, writer := range writers {
		tasks[i] = async.NewTask(func(taskCtx context.Context) (struct{}, error) {
			manifests[i], errs[i] = l.downloadManifest(taskCtx, key, writer)
			return struct{}{}, nil
		})
	}
	if err := async.InvokeAll(ctx, 8, tasks).Wait(); err != nil {
		return nil, err
	}
	if err := errors.Join(errs...); err != nil {
		return nil, err
	}

	// Don't repopulate a cache invalidated while these downloads were in flight.
	l.cacheMu.Lock()
	if epoch == l.discoveryEpoch {
		l.discovery[key] = discoveryCache{at: now, manifests: manifests}
	}
	l.cacheMu.Unlock()
	return manifests, nil
}

func (l *Service) compactMetadata(ctx context.Context, day string) (*codec.CompactMetadata, bool, error) {
	now := l.config.now().UTC()
	l.cacheMu.Lock()
	cached := l.compactMeta[day]
	missAt, missed := l.compactMiss[day]
	l.cacheMu.Unlock()
	if cached != nil {
		return cached, true, nil
	}
	if missed && now.Sub(missAt) < l.config.ChunkInterval {
		return nil, false, nil
	}
	data, err := l.s3Client.Download(ctx, keyOfCompactMeta(day))
	switch {
	case s3.IsNoSuchKey(err):
		l.rememberCompactMiss(day, now)
		return nil, false, nil
	case err != nil:
		return nil, false, err
	}
	meta, err := codec.Decode[codec.CompactMetadata](data)
	if err != nil || codec.ValidateCompact(meta, day) != nil {
		l.rememberCompactMiss(day, now)
		return nil, false, nil
	}
	index, err := l.s3Client.Stat(ctx, meta.Index.Key)
	switch {
	case s3.IsNoSuchKey(err):
		l.rememberCompactMiss(day, now)
		return nil, false, nil
	case err != nil:
		return nil, false, err
	case index.Size != meta.Index.Size || index.ETag != meta.Index.ETag:
		l.rememberCompactMiss(day, now)
		return nil, false, nil
	}
	l.cacheMu.Lock()
	l.compactMeta[day] = meta
	delete(l.compactMiss, day)
	l.cacheMu.Unlock()
	return meta, true, nil
}

func (l *Service) rememberCompactMiss(day string, at time.Time) {
	l.cacheMu.Lock()
	l.compactMiss[day] = at
	l.cacheMu.Unlock()
}

func decodeBitmap(data []byte, entries uint64) (*roaring.Bitmap, error) {
	bitmap := roaring.New()
	reader := bitmapReaderPool.Get().(*bytes.Reader)
	reader.Reset(data)
	n, err := bitmap.ReadFrom(reader)
	bitmapReaderPool.Put(reader)
	switch {
	case err != nil:
		return nil, err
	case n != int64(len(data)):
		return nil, fmt.Errorf("trailing bitmap bytes")
	}
	if max, ok := bitmap.Max(); ok && (entries == 0 || uint64(max) >= entries) {
		return nil, fmt.Errorf("bitmap ordinal %d exceeds entry count %d", max, entries)
	}
	return bitmap, nil
}

var bitmapReaderPool = sync.Pool{New: func() any { return new(bytes.Reader) }}

func uniqueActors(actors []uint32) []uint32 {
	if len(actors) < 2 {
		return actors
	}
	actors = slices.Clone(actors)
	slices.Sort(actors)
	return slices.Compact(actors)
}

func containsActors(entry codec.LogEntry, actors []uint32) bool {
	if len(actors) == 0 {
		return false
	}
	// ponytail: nested scans avoid a map allocation for unsynced events;
	// add a reusable set if large actor lists become a measured hot path.
	for _, wanted := range actors {
		found := false
		for actor := range entry.Actors() {
			if actor == wanted {
				found = true
				break
			}
		}
		if !found {
			return false
		}
	}
	return true
}

func queryMillis(day, from, to time.Time) (uint32, uint32) {
	start := max(time.Duration(0), from.Sub(day))
	end := min(24*time.Hour-time.Millisecond, to.Sub(day))
	return uint32(start / time.Millisecond), uint32(max(time.Duration(0), end) / time.Millisecond)
}

func compactEntries(meta *codec.CompactMetadata) uint64 {
	if len(meta.Sources) == 0 {
		return 0
	}
	last := meta.Sources[len(meta.Sources)-1]
	return last.Base + uint64(last.Entries)
}
