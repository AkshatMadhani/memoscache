package memoscache_test

import (
	"fmt"
	"math/rand"
	"memoscache"
	"strconv"
	"testing"
	"time"
)

func TestKache(t *testing.T) {
	t.Run("Set and Get", func(t *testing.T) {
		main := memoscache.NewKache()
		main.Set("key1", "value1", memoscache.Options{TTl: 10})

		value, exists := main.Get("key1")
		if !exists || value != "value1" {
			t.Errorf("Expected value1, got %s", value)
		}
	})
	t.Run("Get Non-Existent Key", func(t *testing.T) {
		main := memoscache.NewKache()
		_, exists := main.Get("nonexistent")
		if exists {
			t.Error("Expected key to not exist")
		}
	})
	t.Run("Delete Key", func(t *testing.T) {
		main := memoscache.NewKache()
		main.Set("key1", "value1", memoscache.Options{TTl: 10})
		main.Delete("key1")

		_, exists := main.Get("key1")
		if exists {
			t.Error("Expected key to be deleted")
		}
	})
	t.Run("Exists Key", func(t *testing.T) {
		main := memoscache.NewKache()
		main.Set("key1", "value1", memoscache.Options{TTl: 10})

		if !main.Exists("key1") {
			t.Error("Expected key to exist")
		}
		if main.Exists("nonexistent") {
			t.Error("Expected key to not exist")
		}
	})
	t.Run("Flush Kache", func(t *testing.T) {
		main := memoscache.NewKache()
		main.Set("key1", "value1", memoscache.Options{TTl: 10})
		main.Set("key2", "value2", memoscache.Options{TTl: 10})
		main.Flush()
		if main.Exists("key1") || main.Exists("key2") {
			t.Error("Expected kache to be empty after flush")
		}
	})
	t.Run("Time-to-Live (TTL)", func(t *testing.T) {
		main := memoscache.NewKache()
		main.Set("key1", "value1", memoscache.Options{TTl: 1})

		value, exists := main.Get("key1")
		if !exists || value != "value1" {
			t.Errorf("Expected value1, got %s", value)
		}
		time.Sleep(2 * time.Second)
		_, exists = main.Get("key1")
		if exists {
			t.Error("Expected key to be expired after TTL")
		}
	})

	t.Run("Janitor", func(t *testing.T) {
		// Use a short janitor interval for a fast, reliable test.
		main := memoscache.NewKacheWithJanitorInterval(100 * time.Millisecond)
		main.Set("key1", "value1", memoscache.Options{TTl: 1})
		main.Set("key21", "value21", memoscache.Options{}) // no TTL -> never expires

		fmt.Println("Waiting for janitor to clean up expired items...")
		time.Sleep(1500 * time.Millisecond)

		_, exists := main.Get("key1")
		if exists {
			t.Error("Expected key is not cleaned up by janitor")
		}

		value, exists := main.Get("key21")
		if !exists || value != "value21" {
			t.Errorf("Expected value21, got %s", value)
		}
	})
}

func BenchmarkKacheSet(b *testing.B) {
	main := memoscache.NewKache()
	for i := 0; i < b.N; i++ {
		main.Set("key"+strconv.Itoa(i), "value"+strconv.Itoa(i), memoscache.Options{TTl: 10})
	}
}
func BenchmarkKacheGet(b *testing.B) {
	main := memoscache.NewKache()
	for i := 0; i < b.N; i++ {
		main.Set("key"+strconv.Itoa(i), "value"+strconv.Itoa(i), memoscache.Options{TTl: 10})
	}
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		main.Get("key" + strconv.Itoa(i))
	}
}
func BenchmarkKacheDelete(b *testing.B) {
	main := memoscache.NewKache()
	for i := 0; i < b.N; i++ {
		main.Set("key"+strconv.Itoa(i), "value"+strconv.Itoa(i), memoscache.Options{TTl: 10})
	}
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		main.Delete("key" + strconv.Itoa(i))
	}
}
func BenchmarkKacheExists(b *testing.B) {
	main := memoscache.NewKache()
	for i := 0; i < b.N; i++ {
		main.Set("key"+strconv.Itoa(i), "value"+strconv.Itoa(i), memoscache.Options{TTl: 10})
	}
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		main.Exists("key" + strconv.Itoa(i))
	}
}
func BenchmarkKacheFlush(b *testing.B) {
	main := memoscache.NewKache()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		b.StopTimer()
		main.Set("key"+strconv.Itoa(i), "value"+strconv.Itoa(i), memoscache.Options{TTl: 10})
		b.StartTimer()
		main.Flush()
	}
}

func BenchmarkKacheConcurrentSet(b *testing.B) {
	main := memoscache.NewKache()
	b.RunParallel(func(pb *testing.PB) {
		for pb.Next() {
			key := "key" + strconv.Itoa(rand.Intn(10000))
			value := "value" + strconv.Itoa(rand.Intn(10000))
			main.Set(key, value, memoscache.Options{TTl: 10})
		}
	})
}

func BenchmarkKacheConcurrentGet(b *testing.B) {
	main := memoscache.NewKache()
	for i := 0; i < b.N; i++ {
		main.Set("key"+strconv.Itoa(i), "value"+strconv.Itoa(i), memoscache.Options{TTl: 10})
	}
	b.ResetTimer()
	b.RunParallel(func(pb *testing.PB) {
		for pb.Next() {
			key := "key" + strconv.Itoa(rand.Intn(10000))
			main.Get(key)
		}
	})
}

func BenchmarkKacheConcurrentDelete(b *testing.B) {
	main := memoscache.NewKache()
	for i := 0; i < b.N; i++ {
		main.Set("key"+strconv.Itoa(i), "value"+strconv.Itoa(i), memoscache.Options{TTl: 10})
	}
	b.ResetTimer()
	b.RunParallel(func(pb *testing.PB) {
		for pb.Next() {
			key := "key" + strconv.Itoa(rand.Intn(10000))
			main.Delete(key)
		}
	})
}

func BenchmarkKacheConcurrentExists(b *testing.B) {
	main := memoscache.NewKache()
	for i := 0; i < b.N; i++ {
		main.Set("key"+strconv.Itoa(i), "value"+strconv.Itoa(i), memoscache.Options{TTl: 10})
	}
	b.ResetTimer()
	b.RunParallel(func(pb *testing.PB) {
		for pb.Next() {
			key := "key" + strconv.Itoa(rand.Intn(10000))
			main.Exists(key)
		}
	})
}

func BenchmarkKacheConcurrentFlush(b *testing.B) {
	main := memoscache.NewKache()
	b.ResetTimer()
	b.RunParallel(func(pb *testing.PB) {
		for pb.Next() {
			main.Set("k", "v", memoscache.Options{TTl: 10})
			main.Flush()
		}
	})
}
