package store

import "context"

func InboxWaiting(s *Store) int {
	s.inbox.lock.mu.Lock()
	defer s.inbox.lock.mu.Unlock()
	return len(s.inbox.lock.waiters)
}

func InboxLock(s *Store) func() {
	s.inbox.lock.lockUncancellable()
	return s.inbox.lock.unlock
}

func InboxPID(s *Store) uint32 {
	s.inbox.lock.lockUncancellable()
	defer s.inbox.lock.unlock()
	if s.inbox.conn == nil || s.inbox.conn.IsClosed() {
		return 0
	}
	return s.inbox.conn.PgConn().PID()
}

func EncodePlaintext(bucket string, name, value []byte) []byte {
	return encodePlaintext(bucket, name, value)
}

func DecodePlaintext(pt []byte) (string, []byte, []byte, error) {
	return decodePlaintext(pt)
}

func (k *KV) LookupKeyForTest(bucket string, name []byte) []byte {
	return k.sealer.LookupKey(bucket, name)
}

func AuxPID(s *Store) uint32 {
	s.aux.lock.lockUncancellable()
	defer s.aux.lock.unlock()
	if s.aux.conn == nil || s.aux.conn.IsClosed() {
		return 0
	}
	return s.aux.conn.PgConn().PID()
}

func ClassifyConnect(ctx context.Context, err error) error {
	return classifyConnect(ctx, err)
}
