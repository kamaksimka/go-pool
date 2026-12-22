package pool

import "sync"

// workQueue хранит задачи в порядке поступления. Один мьютекс защищает
// очередь и число воркеров, чтобы сокращение не нарушало границы пула.
type workQueue struct {
	mu      sync.Mutex
	cond    *sync.Cond
	items   []func()
	head    int // индекс первой ожидающей задачи
	closed  bool
	workers int
	retire  int // сколько свободных воркеров могут выйти
}

func newWorkQueue(prealloc int) *workQueue {
	q := &workQueue{items: make([]func(), 0, prealloc)}
	q.cond = sync.NewCond(&q.mu)
	return q
}

// pending вызывается под q.mu.
func (q *workQueue) pending() int { return len(q.items) - q.head }

func (q *workQueue) push(t func()) {
	q.mu.Lock()
	defer q.mu.Unlock()
	if q.closed {
		panic("pool: Enqueue after Shutdown")
	}
	q.retire = 0
	// Сдвигаем хвост только при нехватке места и после освобождения
	// хотя бы половины буфера. Так не приходится копировать его при каждом чтении.
	if len(q.items) == cap(q.items) && q.head > 0 && q.head >= q.pending() {
		n := copy(q.items, q.items[q.head:])
		clear(q.items[n:])
		q.items = q.items[:n]
		q.head = 0
	}
	q.items = append(q.items, t)
	q.cond.Signal()
}

// popBatch забирает задачи или ждёт их, если wait=true.
// Второй результат сообщает воркеру, что пора выйти.
func (q *workQueue) popBatch(dst []func(), wait bool) (int, bool) {
	q.mu.Lock()
	defer q.mu.Unlock()
	for q.pending() == 0 {
		if q.closed || q.retire > 0 {
			if q.retire > 0 {
				q.retire--
			}
			q.workers--
			return 0, true
		}
		if !wait {
			return 0, false
		}
		q.cond.Wait()
	}
	// Маленькую очередь делим между воркерами, чтобы один воркер
	// не забрал сразу все задачи, пока остальные ждут.
	limit := min(len(dst), 1+(q.pending()-1)/q.workers)
	n := copy(dst[:limit], q.items[q.head:])
	clear(q.items[q.head : q.head+n])
	q.head += n
	if q.head == len(q.items) {
		q.head = 0
		q.items = q.items[:0]
	}
	return n, false
}

func (q *workQueue) close() {
	q.mu.Lock()
	q.closed = true
	q.cond.Broadcast()
	q.mu.Unlock()
}
