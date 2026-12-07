package sstables

import (
	"fmt"
	"os"
	"path/filepath"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"github.com/thomasjungblut/go-sstables/skiplist"
	"github.com/thomasjungblut/go-sstables/sstables/proto"
)

type getCountingSSTableReader struct {
	SSTableReaderI
	getCalls int
}

func (r *getCountingSSTableReader) Get(key []byte) ([]byte, error) {
	r.getCalls++
	return r.SSTableReaderI.Get(key)
}

type rangeCountingSSTableReader struct {
	metadata *proto.MetaData
	values   map[string][]byte
	getCalls int
}

func (r *rangeCountingSSTableReader) MetaData() *proto.MetaData {
	return r.metadata
}

func (r *rangeCountingSSTableReader) BasePath() string {
	return "range-counting-reader"
}

func (r *rangeCountingSSTableReader) Close() error {
	return nil
}

func (r *rangeCountingSSTableReader) Contains(key []byte) (bool, error) {
	_, ok := r.values[string(key)]
	return ok, nil
}

func (r *rangeCountingSSTableReader) Get(key []byte) ([]byte, error) {
	r.getCalls++
	if value, ok := r.values[string(key)]; ok {
		return append([]byte(nil), value...), nil
	}
	return nil, NotFound
}

func (r *rangeCountingSSTableReader) Scan() (SSTableIteratorI, error) {
	return EmptySSTableIterator{}, nil
}

func (r *rangeCountingSSTableReader) ScanStartingAt(_ []byte) (SSTableIteratorI, error) {
	return EmptySSTableIterator{}, nil
}

func (r *rangeCountingSSTableReader) ScanRange(_ []byte, _ []byte) (SSTableIteratorI, error) {
	return EmptySSTableIterator{}, nil
}

func writeSingleKeySSTableForFilterTest(t *testing.T, dir string, key int) SSTableReaderI {
	t.Helper()

	path := filepath.Join(dir, fmt.Sprintf("table_%d", key))
	require.NoError(t, os.MkdirAll(path, 0o700))

	writer, err := NewSSTableSimpleWriter(
		WriteBasePath(path),
		WithKeyComparator(skiplist.BytesComparator{}),
	)
	require.NoError(t, err)

	keyBytes := intToByteSlice(key)
	valueBytes := intToByteSlice(key + 1)
	keyValues := skiplist.NewSkipListMap[[]byte, []byte](skiplist.BytesComparator{})
	keyValues.Insert(keyBytes, valueBytes)
	require.NoError(t, writer.WriteSkipListMap(keyValues))

	reader, err := NewSSTableReader(
		ReadBasePath(path),
		ReadWithKeyComparator(skiplist.BytesComparator{}),
	)
	require.NoError(t, err)
	return reader
}

func TestSuperGetTouchesOnlyOnePossibleTable(t *testing.T) {
	dir := t.TempDir()
	readers := make([]SSTableReaderI, 0, 3)
	counters := make([]*getCountingSSTableReader, 0, 3)

	for _, key := range []int{1, 2, 3} {
		reader := writeSingleKeySSTableForFilterTest(t, dir, key)
		counter := &getCountingSSTableReader{SSTableReaderI: reader}
		counters = append(counters, counter)
		readers = append(readers, counter)
	}

	superReader := NewSuperSSTableReader(readers, skiplist.BytesComparator{})
	t.Cleanup(func() { _ = superReader.Close() })

	value, err := superReader.Get(intToByteSlice(1))
	require.NoError(t, err)
	assert.Equal(t, intToByteSlice(2), value)

	assert.Equal(t, 1, counters[0].getCalls)
	assert.Zero(t, counters[1].getCalls)
	assert.Zero(t, counters[2].getCalls)
	assert.Equal(t, 1, counters[0].getCalls+counters[1].getCalls+counters[2].getCalls)
}

func TestSuperGetNewestCandidateWinsWithOverlappingBounds(t *testing.T) {
	key := []byte("shared-key")
	oldest := &rangeCountingSSTableReader{
		metadata: &proto.MetaData{MinKey: key, MaxKey: key},
		values:   map[string][]byte{string(key): []byte("old-value")},
	}
	middle := &rangeCountingSSTableReader{
		metadata: &proto.MetaData{MinKey: key, MaxKey: key},
		values:   map[string][]byte{string(key): []byte("middle-value")},
	}
	newest := &rangeCountingSSTableReader{
		metadata: &proto.MetaData{MinKey: key, MaxKey: key},
		values:   map[string][]byte{string(key): []byte("new-value")},
	}

	superReader := NewSuperSSTableReader(
		[]SSTableReaderI{oldest, middle, newest},
		skiplist.BytesComparator{},
	)

	value, err := superReader.Get(key)
	require.NoError(t, err)
	assert.Equal(t, "new-value", string(value))

	assert.Zero(t, oldest.getCalls)
	assert.Zero(t, middle.getCalls)
	assert.Equal(t, 1, newest.getCalls)
}

func TestSuperGetIncludesLegacyTableWithoutBounds(t *testing.T) {
	key := []byte("key-legacy")
	legacy := &rangeCountingSSTableReader{
		metadata: &proto.MetaData{},
		values:   map[string][]byte{string(key): []byte("legacy-value")},
	}
	middle := &rangeCountingSSTableReader{
		metadata: &proto.MetaData{MinKey: []byte("key-a"), MaxKey: []byte("key-c")},
		values:   map[string][]byte{},
	}
	newest := &rangeCountingSSTableReader{
		metadata: &proto.MetaData{MinKey: []byte("key-z"), MaxKey: []byte("key-z")},
		values:   map[string][]byte{},
	}

	superReader := NewSuperSSTableReader(
		[]SSTableReaderI{legacy, middle, newest},
		skiplist.BytesComparator{},
	)

	value, err := superReader.Get(key)
	require.NoError(t, err)
	assert.Equal(t, "legacy-value", string(value))

	assert.Equal(t, 1, legacy.getCalls)
	assert.Zero(t, middle.getCalls)
	assert.Zero(t, newest.getCalls)
}

func TestSuperGetSkipsTablesOutsideAllBounds(t *testing.T) {
	readers := []*rangeCountingSSTableReader{
		{metadata: &proto.MetaData{MinKey: []byte("a"), MaxKey: []byte("c")}},
		{metadata: &proto.MetaData{MinKey: []byte("d"), MaxKey: []byte("f")}},
		{metadata: &proto.MetaData{MinKey: []byte("g"), MaxKey: []byte("i")}},
	}

	superReader := NewSuperSSTableReader(
		[]SSTableReaderI{readers[0], readers[1], readers[2]},
		skiplist.BytesComparator{},
	)

	_, err := superReader.Get([]byte("z"))
	require.ErrorIs(t, err, NotFound)

	for _, reader := range readers {
		assert.Zero(t, reader.getCalls)
	}
}

func TestKeyMayExistInMetadataUsesInclusiveBoundsAndMissingBounds(t *testing.T) {
	comparator := skiplist.BytesComparator{}
	metadata := &proto.MetaData{MinKey: []byte("a"), MaxKey: []byte("z")}

	for _, key := range [][]byte{[]byte("a"), []byte("m"), []byte("z")} {
		assert.True(t, keyMayExistInMetadata(key, metadata, comparator))
	}

	for _, key := range [][]byte{[]byte("0"), []byte("A"), []byte("{"), []byte("zz")} {
		assert.False(t, keyMayExistInMetadata(key, metadata, comparator))
	}

	for _, metadata := range []*proto.MetaData{
		nil,
		{},
		{MinKey: []byte("a")},
		{MaxKey: []byte("z")},
	} {
		assert.True(t, keyMayExistInMetadata([]byte("any-key"), metadata, comparator))
	}
}
