package wal

import (
	"encoding/binary"
	"fmt"
	"hash/crc32"
	"os"
	"sync"
	"time"
	"log"
)

const (
	DefaultSyncInterval = 10 * time.Millisecond
	DefaultSegmentSize = 5 << 20
)

type Config struct {
	WALPath 		string
	SyncInterval 	time.Duration
	SegmentSize		uint64
	CurrentSequence uint64
}

type row struct {
	seriesID uint32
	timeStamp uint64
	value []byte
}

type WAL struct {
	Config
	mu 		sync.Mutex
	buffer 	[]row
	close 	chan bool
	fileOffset uint64
	Offset 	uint64
	f 		*os.File
	
	bufferPool sync.Pool
}

func New(cfg Config) (*WAL, error) {
	file, err := os.OpenFile(
		fmt.Sprintf("%s/wal-%06d.bin", cfg.WALPath, 1),
		os.O_CREATE | os.O_APPEND | os.O_RDWR,
		0644,
	)
	if err != nil {
		return nil, err
	}

	if cfg.SyncInterval == 0 {
		cfg.SyncInterval = DefaultSyncInterval
	}
	if cfg.SegmentSize == 0 {
		cfg.SegmentSize = DefaultSegmentSize
	}
	if cfg.CurrentSequence == 1 {
		cfg.CurrentSequence = 1
	}

	w := &WAL{
		Config: cfg,
		mu: sync.Mutex{},
		f: file, 
		Offset: 0,
		fileOffset: 1,
		close: make(chan bool, 1),
		bufferPool: sync.Pool{
			New: func() any {
				return make([]byte, 0, 64<<20)
			},
		},
		buffer: make([]row, 0, 1000),
	}

	go w.FlushLoop()
	return w, nil
}

func(w *WAL) Append(seriesID uint32, timeStamp uint64, value []byte) {
	w.mu.Lock()
	defer w.mu.Unlock()

	if len(w.buffer) + 1 == 1000 {
		// no issues if wal size exceeds segment size
		w.writeToDisk(
			w.buffer[0].seriesID, 
			w.buffer[0].timeStamp,
			w.buffer[0].value,
		)
		w.buffer = w.buffer[1:]
	}
	w.buffer = append(w.buffer,  row{
		seriesID,
		timeStamp,
		value,
	})
}

func(w *WAL) FlushLoop() {
	ticker := time.NewTicker(10 * time.Millisecond)
	defer ticker.Stop()

	for {
		select {
		case <-w.close:
			w.mu.Lock()
			defer w.mu.Unlock()

			w.f.Sync()
			w.f.Close()
			return

		case <-ticker.C:
			w.mu.Lock()
			j := 0
			for _, r := range w.buffer {
				w.writeToDisk(
					r.seriesID,
					r.timeStamp,
					r.value,
				)

				if w.Offset >= w.SegmentSize {
					break
				}
				j++
			}
			if j==len(w.buffer) {
				w.buffer = w.buffer[:0]
			} else {
				w.buffer = w.buffer[j:]
			}

			if err := w.f.Sync(); err != nil {
				panic(err)
			}
			if w.Offset >= w.SegmentSize {
				w.buildWAL()
			}
			w.mu.Unlock()
		}
	}
}

func(w *WAL) buildWAL() {
	file, err := os.OpenFile(
		fmt.Sprintf("%s/wal-%06d.bin", w.WALPath, w.fileOffset),
		os.O_CREATE | os.O_APPEND | os.O_RDWR,
		0644,
	)
	if err != nil {
		log.Fatal(err)
	}
	// -Building Meta File 
	buf := make([]byte, 12)
	if _, err = w.f.Read(buf); err != nil {
		panic(err)
	}
	metaFile, err := os.OpenFile(
		fmt.Sprintf("%s/wal-%06d-meta.bin", w.WALPath, w.fileOffset),
		os.O_CREATE | os.O_APPEND | os.O_RDWR,
		0644,
	)
	if err != nil {
		panic(err)
	}
	
	var val [16]byte
	copy(val[0:8], buf)
	binary.BigEndian.PutUint64(val[8:16], w.CurrentSequence)

	_, err = metaFile.Write(buf[4:12])
	if err != nil {
		panic(err)
	}
	if err = metaFile.Sync(); err != nil {
		panic(err)
	}

	// CLosing all opened files
	err = metaFile.Close()
	if err = w.f.Close(); err != nil {
		panic(err)
	}

	w.f = file
	w.Offset = 0
	w.fileOffset++
}

func(w *WAL) writeToDisk(seriesID uint32, timeStamp uint64, value []byte) {
	// payload for wal
	val := w.bufferPool.Get().([]byte)
	if cap(val) < 20 + len(value) {
		val = make([]byte, 24 + len(value))
	}
	// seriesID + timestamp + value + checksum
	binary.BigEndian.PutUint32(val[0:4], uint32(8 + 4 + 8 + len(value) + 4))
	binary.BigEndian.PutUint64(val[4:12], w.CurrentSequence)
	binary.BigEndian.PutUint32(val[12:16], seriesID)
	binary.BigEndian.PutUint64(val[16:24], timeStamp)
	
	//copy(val[16:], value)
	val = append(val, value...)

	// checksum (that does nothing!!)
	crc := crc32.ChecksumIEEE(value)
	var crcBuf [4]byte
	binary.BigEndian.PutUint32(crcBuf[:], crc)

	for i := 0; i < 4; i++ {
		val = append(val, crcBuf[i])
	}

	_, err := w.f.Write(val)
	if err != nil {
		panic(err)
	}

	w.Offset += uint64(len(val))
	w.bufferPool.Put(val[:0])
	w.CurrentSequence++
}

func(w *WAL) Close() {
	close(w.close)
}
