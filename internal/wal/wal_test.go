package wal_test

import (
	"fmt"
	"os"
	"testing"
	"time"

	"github.com/levii0203/time-series-database/internal/wal"
)

func TestAppend(t *testing.T) {
	w, err := wal.New(wal.Config{
		WALPath: fmt.Sprintf("../../storage"),
		SyncInterval: 100 * time.Millisecond,
		SegmentSize: 1 << 5,
	})
	if err != nil {
		t.Fatal(err)
	}
	val := make([]byte, 1 << 10)

	for i := 0; i < 2000; i++ {
		ts := time.Now().Add(time.Duration(i * 100) * time.Millisecond)
		w.Append(uint32(i), uint64(ts.UnixNano()), val)
	}
	
	for i := 0; i < 2000; i++ {
		ts := time.Now().Add(time.Duration(i * 100) * time.Millisecond)
		w.Append(uint32(i), uint64(ts.UnixNano()), val)
	}
	
	buf := make([]byte, 16)
	f, _ := os.OpenFile(
		fmt.Sprintf("%s/wal-%06d-meta.bin", w.WALPath, 1),
		os.O_CREATE | os.O_APPEND | os.O_RDWR,
		0644,
	)
	defer f.Close()

	_,err = f.Read(buf)
	t.Logf("seq_buf (meta - 000001): %v\n", buf)
}