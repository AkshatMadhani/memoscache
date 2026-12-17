package memoscache

import (
	"container/list"
	"time"
)

func (shardmap *shardedMap) Set(key, value string, Options Options) {
	main := getshard(key, *shardmap)
	main.mu.Lock()
	defer main.mu.Unlock()

	ttl := time.Now().Add(time.Duration(Options.TTl) * time.Second)
	if Options.TTl <= 0 {
		ttl = time.Time{}
	}

	if item, exists := main.store[key]; exists { //to check if key already exists
		if elem, ok := main.index[key]; ok { //if key exists in index, move it to front of lru
			main.lru.MoveToFront(elem)
		} else {
			main.index[key] = main.lru.PushFront(key) // if key not exist , put key in front and update its index
		}

		item.value = value
		item.ttl = ttl
		main.store[key] = item
		return
	}

	if len(main.store) >= max_entries { // if len exceeds max entries
		lruElement := main.lru.Back() // we get least element used
		if lruElement != nil {        //if it exist
			lruKey := lruElement.Value.(string) //we get keys value in string format
			main.evict(lruKey)                  // remove that value from sharded map
		}
	}

	main.index[key] = main.lru.PushFront(key) // update new value index

	main.store[key] = item{ // update value in store key
		value: value,
		ttl:   ttl,
	}
}

func (shardmap *shardedMap) Get(key string) (string, bool) {
	main := getshard(key, *shardmap)
	main.mu.Lock()
	defer main.mu.Unlock()

	item, ok := main.store[key] // check if key exist in store
	if !ok {                    // not exist return flase
		return "", false
	}

	if item.ttl.IsZero() { // if ttl is zero
		if elem, ok := main.index[key]; ok { // and index present, move it to front of lru
			main.lru.MoveToFront(elem)
		}
		return item.value, true
	}

	if time.Now().After(item.ttl) { // if ttl expire, we evict that key from sharded map
		main.evict(key)
		return "", false
	}

	if elem, ok := main.index[key]; ok {
		main.lru.MoveToFront(elem)
	}

	return item.value, true
}

func (shardmap *shardedMap) Delete(key string) {
	main := getshard(key, *shardmap)
	main.mu.Lock()
	defer main.mu.Unlock()

	if _, ok := main.index[key]; !ok { // check key , if not exist return
		return
	}
	main.evict(key) // exist, then remove it
}

func (shardmap *shardedMap) Exists(key string) bool {
	main := getshard(key, *shardmap)
	main.mu.Lock()
	defer main.mu.Unlock()

	item, ok := main.store[key] // check if key exist
	if !ok {                    // not exist return false
		return false
	}

	if item.ttl.IsZero() { //edge case, if ttl is zero, we move it to front of lru and return true
		if elem, ok := main.index[key]; ok {
			main.lru.MoveToFront(elem)
		}
		return true
	}

	if time.Now().After(item.ttl) { // if ttl expire, we evict that key from sharded map and return false
		main.evict(key)
		return false
	}

	if elem, ok := main.index[key]; ok { // if key exist in index, we move it to front of lru and return true
		main.lru.MoveToFront(elem)
	}

	return true
}

func (shardmap *shardedMap) Flush() { // removes all the keys from the sharded map,start with empty
	for _, shard := range *shardmap {
		shard.mu.Lock()
		shard.store = make(map[string]item)
		shard.lru = list.New()
		shard.index = make(map[string]*list.Element)
		shard.mu.Unlock()
	}
}
