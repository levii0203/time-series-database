package mem

import (
	"bufio"
	"context"
	"encoding/binary"
	"fmt"
	"os"
	"path/filepath"
	"sync"
	"time"
)

const (
	DefaultInterval 	= 100 * time.Millisecond
	SleepFor 			= 2 * time.Second 
)

type Config struct {
	SnapShotPath    string
	SnapShotOffset  uint64
	SnapShotThreshold uint
	Offset			uint64
	WALPath			string
	Interval		uint64
}

type walInfo struct {
	walFileOffset		uint64
	walPointer          uint64
}

type seriesBuffer struct {
	lastTs 		uint64
	timeStamps []uint64
	values	   []float64
}

func newSeriesBuffer(threshold uint) *seriesBuffer {
	return &seriesBuffer{
		timeStamps: make([]uint64, 0, threshold),

	}
}


type Record struct {
	ts uint64
	val []byte
	crc [4]byte
}

type MemTable struct {
	Config
	records				map[uint32]*seriesBuffer
	mu 					sync.RWMutex
	ts                  uint64
	*snapShot
	walInfo

	pool 				sync.Pool
}

func New(ctx context.Context, cfg Config) *MemTable {
	if cfg.WALPath == "" {
		panic(fmt.Errorf("wal path must be provided!"))
	}
	if cfg.Interval == 0 {
		cfg.Interval = uint64(DefaultInterval)
	}

	mt := &MemTable{
		mu:	sync.RWMutex{},
		Config: cfg,
		records: make(map[uint32]*seriesBuffer),
		pool: sync.Pool{
			New: func() any {
				return make([]byte, 64 * 1024)
			},
		},
		walInfo: walInfo{
			walFileOffset: cfg.Offset,
			walPointer: 0,
		},
		ts: 0,
	}

	return mt
}

func(mt *MemTable) Replay(ctx context.Context) error {
	for {
		select {
		case <-ctx.Done():
			return nil
		default:
		}

		wal_f, err := os.OpenFile(
			filepath.Join(mt.WALPath, fmt.Sprintf("wal-%06d.log", mt.walFileOffset)),
			os.O_RDONLY,
			0644,
		)
		if err != nil {
			if err == os.ErrNotExist {
				return nil
			}
			return err
		}	
		
		wal_info, err := wal_f.Stat()
		if err != nil {
			return err
		}
		if wal_info.Size() == 0 {
			break
		}
		mt.walPointer = 0

		buf := mt.pool.Get().([]byte)
		r := bufio.NewReader(wal_f)

		for {
			_, err = r.Read(buf)
			if err != nil {
				break
			}
			size := binary.BigEndian.Uint32(buf[0:4])
			if int(size) >= len(buf) {
				buf = make([]byte, size)
			}
			//	series ID
			seriesID := binary.BigEndian.Uint32(buf[4:8])
			// time stamp
			ts := binary.BigEndian.Uint64(buf[8:16])
			//value
			val := buf[16:size-4]
			// checksum
			var crc [4]byte 
			copy(crc[:], buf[uint64(size-4):size])
		
			err = mt.Append(seriesID, ts, val, crc)
			if err != nil {
				return err
			}
			
			mt.walPointer += uint64(size)
		}
		mt.walFileOffset++
		wal_f.Close()
	}
	return nil
}

func(mt *MemTable) Read(seriesID uint32, ts uint64) (Record, error)  {
	mt.mu.RLock()
	defer mt.mu.RUnlock()

	buf, ok := mt.records[seriesID]
	if !ok {
		return Record{}, fmt.Errorf("invalid seriesID")
	}

	i_ts := buf.timeStamps[0]

	if ts == i_ts {
		return Record{
			ts: i_ts,
		}, nil
	}
	for i := 1; i < len(buf.timeStamps); i++ {
		if buf.timeStamps[i] == ts {
			return Record{
				ts: ts,
			}, nil
		}
	}
	
	return Record{}, nil
}

func(mt *MemTable) Append(seriesID uint32, ts uint64, val []byte, crc [4]byte) error {
	mt.mu.Lock()
	defer mt.mu.Unlock()

	table, ok := mt.records[seriesID]
	if !ok {
		mt.records[seriesID] = newSeriesBuffer(mt.SnapShotThreshold)
		table, _ = mt.records[seriesID]
	}
	if table.lastTs > ts {
		return fmt.Errorf("invalid record")
	}
	
	if len(table.timeStamps) == 0 {
		table.timeStamps = append(table.timeStamps, ts)
	} else if len(table.timeStamps) == int(mt.SnapShotThreshold) {
		go mt.takeSnapShot()
	} else {
		table.timeStamps = append(table.timeStamps, ts - table.lastTs)
		// compressed value
		table.values = append(table.values,)
	}
	table.lastTs = ts
	return nil
}
