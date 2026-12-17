package memoscache

import (
	"container/list"
	"sync"
	"time"
)

var shardcount int = 16    // no. of shards in sharded map
var max_entries int = 1000 // max no. of entries per shard

type item struct {
	value string
	ttl   time.Time
}

type shard struct {
	mu    sync.RWMutex
	store map[string]item
	lru   *list.List
	index map[string]*list.Element
}

type shardedMap []*shard

type Options struct {
	TTl int64
}

func newshard() *shardedMap { // create a new sharded map with 10 sec interval
	return NewKacheWithJanitorInterval(10 * time.Second)
}

func NewKache() *shardedMap {
	return newshard()
}

func NewKacheWithJanitorInterval(d time.Duration) *shardedMap {
	shards := make(shardedMap, shardcount)
	for i := range shards {
		shards[i] = &shard{
			store: make(map[string]item),
			lru:   list.New(),
			index: make(map[string]*list.Element),
		}
	}
	go startmonitoring(d, &shards)
	return &shards
}
