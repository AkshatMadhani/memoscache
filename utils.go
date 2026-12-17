package memoscache

func (s *shard) evict(key string) {
	delete(s.store, key)              // remove the key from the store
	if elem, ok := s.index[key]; ok { // check if the key exists in the index
		s.lru.Remove(elem)   // remove the key from the lru list
		delete(s.index, key) // remove the key from the index
	}
}
