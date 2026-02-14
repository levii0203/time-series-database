package mem

import (
	"bufio"
	"encoding/binary"
	"fmt"
	"os"
	"path/filepath"
	"sync"
)

type snapShot struct {
	mu 			sync.Mutex
	w           *bufio.Writer
	f 			*os.File
}

func newSnapShot(path string) *snapShot {
	f, err := os.OpenFile(
		filepath.Join(path, fmt.Sprintf("snapshot-%06%d.log", 0)),
		os.O_RDWR|os.O_CREATE|os.O_APPEND,
		0644,
	)
	if err != nil {
		panic(err)
	}

	w := bufio.NewWriter(f)
	s := &snapShot{
		mu: sync.Mutex{},
		f: f,
		w: w,
	}

	return s
}

func(s *snapShot) Close() {
	if err := s.f.Close(); err != nil {
		panic(err)
	}
}


func(mt *MemTable) takeSnapShot() {
	if mt.snapShot == nil || mt.snapShot.f == nil ||
	mt.SnapShotOffset == 0 {
		return
	}
	var (
		err error 
		off = 0
	)
	seriesIDBuff := make([]byte, 4)
	val := make([]byte, 0, 4 << 20)

	
	mt.mu.Lock()
	defer mt.mu.Unlock()

	for series, table := range mt.records {
		// Putting series ID first
		binary.BigEndian.PutUint32(seriesIDBuff, series)
		off = 0
		for i := uint(0); i < mt.SnapShotThreshold; i++ {
			binary.BigEndian.PutUint64(val[off:off+8], table.timeStamps[i])
			off += 8;
		}
		// compressing
		mt.snapShot.w.Write(val)
		err = mt.snapShot.w.Flush()
		if err != nil {
			panic(err)
		}
		val = val[:0]
	}
}

func(mt *MemTable) readFromSnapShot() (Record, error) {
	if mt.snapShot == nil || mt.snapShot.f == nil ||
	mt.SnapShotOffset == 0 {
		return Record{}, nil
	}


	
	return Record{}, nil
}
