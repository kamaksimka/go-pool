package pool

import "sync"

// workQueue — потокобезопасная очередь задач с пакетным забором:
// popBatch за один захват мьютекса снимает до len(dst) задач.
type workQueue struct {
	mu     sync.Mutex
	items  []func()
	closed bool
	cond   *sync.Cond
}

func newWorkQueue(prealloc int) *workQueue {
	q := &workQueue{items: make([]func(), 0, prealloc)}
	q.cond = sync.NewCond(&q.mu)
	return q
}

func (q *workQueue) push(t func()) {
	q.mu.Lock()
	q.items = append(q.items, t)
	q.cond.Signal()
	q.mu.Unlock()
}

// popBatch забирает до len(dst) задач без блокировки.
// Возвращает (n, closed): closed == true только если очередь пуста И закрыта.
func (q *workQueue) popBatch(dst []func()) (int, bool) {
	q.mu.Lock()
	n := len(q.items)
	if n > len(dst) {
		n = len(dst)
	}
	for i := 0; i < n; i++ {
		dst[i] = q.items[i]
	}
	q.items = append(q.items[:0], q.items[n:]...)
	closed := q.closed
	q.mu.Unlock()
	if n == 0 && closed {
		return 0, true
	}
	return n, false
}

// popBlocking блокируется на Cond до непустой очереди, стопа или закрытия.
// Возвращает (n, closed): closed == true — выходим из пула.
func (q *workQueue) popBlocking(dst []func(), stop <-chan struct{}) (int, bool) {
	q.mu.Lock()
	for len(q.items) == 0 && !q.closed {
		select {
		case <-stop:
			q.mu.Unlock()
			return 0, true
		default:
		}
		q.cond.Wait()
	}
	if len(q.items) == 0 {
		q.mu.Unlock()
		return 0, true // закрыта и пуста — drain завершён
	}
	n := len(dst)
	if n > len(q.items) {
		n = len(q.items)
	}
	copy(dst, q.items[:n])
	q.items = append(q.items[:0], q.items[n:]...)
	q.mu.Unlock()
	return n, false
}

func (q *workQueue) len() int {
	q.mu.Lock()
	n := len(q.items)
	q.mu.Unlock()
	return n
}

// wake разбуждает одного ожидающего (для остановки лишнего воркера).
func (q *workQueue) wake() {
	q.mu.Lock()
	q.cond.Signal()
	q.mu.Unlock()
}

func (q *workQueue) close() {
	q.mu.Lock()
	q.closed = true
	q.cond.Broadcast()
	q.mu.Unlock()
}