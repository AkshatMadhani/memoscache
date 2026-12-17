package memoscache

import "crypto/sha1"

func getshardindex(key string, sm shardedMap) int { // get the shard index for a given key using sha1 hash
	checksum := sha1.Sum([]byte(key))
	num := int(checksum[15])
	return num % len(sm)
}

func getshard(key string, sm shardedMap) *shard {
	idx := getshardindex(key, sm)
	return sm[idx]

}
