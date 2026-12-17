package memoscache

import "time"

func startmonitoring(interval time.Duration, sm *shardedMap) { // Start a goroutine for each shard to run the janitor
	for _, shard := range *sm {
		go runJanitor(interval, shard)
	}
}

func runJanitor(interval time.Duration, s *shard) {
	ticker := time.NewTicker(interval) // run a ticker to periodically check for expired items in the shard
	defer ticker.Stop()                //
	for range ticker.C {               // for each tick, check for expired items in the shard
		s.mu.Lock()                      // lock the shard to avaoid dirty reads issue
		now := time.Now()                // get the current time
		for key, item := range s.store { // iterate over all items in the shard
			if item.ttl.IsZero() { // edge case, if ttl is zero, we skip it and continue to the next item
				continue
			}
			if now.After(item.ttl) { // if the current time is after the item's ttl, we evict that key from the shard
				s.evict(key)
			}
		}
		s.mu.Unlock() // unlock the shard after checking for expired items
	}
}
