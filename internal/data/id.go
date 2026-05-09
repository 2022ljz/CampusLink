package data

import (
	"sync/atomic"
	"time"
)

type idGenerator struct {
	seq atomic.Int64
}

func (g *idGenerator) Next() int64 {
	n := g.seq.Add(1) & 0x3ff
	return time.Now().UnixMilli()*1000 + n
}
