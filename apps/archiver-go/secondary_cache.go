package main

import (
	"container/list"
	"io"
	"sync"

	"github.com/cloud4-final/jammy-application/apps/archiver-go/internal/pq"
)

type cachedArchive struct {
	object pq.ReplicaObject
	data   []byte
}

type archiveCache struct {
	mu          sync.Mutex
	limit, size int64
	recent      list.List
	entries     map[pq.ReplicaObject]*list.Element
}

func (c *archiveCache) put(object pq.ReplicaObject, src io.ReaderAt) error {
	if src == nil || object.Size > c.limit {
		return nil
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	if entry := c.entries[object]; entry != nil {
		c.recent.MoveToFront(entry)
		return nil
	}
	for c.size > c.limit-object.Size {
		old := c.recent.Back()
		evicted := old.Value.(cachedArchive)
		delete(c.entries, evicted.object)
		c.recent.Remove(old)
		c.size -= int64(len(evicted.data))
	}
	data := make([]byte, object.Size)
	if _, err := io.ReadFull(io.NewSectionReader(src, 0, object.Size), data); err != nil {
		return err
	}
	c.size += object.Size
	c.entries[object] = c.recent.PushFront(cachedArchive{object, data})
	return nil
}

func (c *archiveCache) get(object pq.ReplicaObject) []byte {
	c.mu.Lock()
	defer c.mu.Unlock()
	if entry := c.entries[object]; entry != nil {
		c.recent.MoveToFront(entry)
		return entry.Value.(cachedArchive).data
	}
	return nil
}
