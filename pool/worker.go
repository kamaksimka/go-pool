package pool

import (
	"runtime"
	"time"
)

// worker — одна горутина-исполнитель.
type worker struct {
	stop chan struct{} // закрытие = мягкая остановка воркера
}

func (p *Pool) startWorker() {
	w := &worker{stop: make(chan struct{})}
	p.workersMu.Lock()
	p.workers = append(p.workers, w)
	p.workersMu.Unlock()
	p.started.Add(1)
	p.wg.Add(1)
	go p.workerLoop(w)
}

// removeWorker убирает воркера из реестра (вызывается при выходе).
func (p *Pool) removeWorker(w *worker) {
	p.workersMu.Lock()
	for i, x := range p.workers {
		if x == w {
			p.workers = append(p.workers[:i], p.workers[i+1:]...)
			break
		}
	}
	p.workersMu.Unlock()
	p.stopped.Add(1)
}

func (p *Pool) workerCount() int {
	p.workersMu.Lock()
	n := len(p.workers)
	p.workersMu.Unlock()
	return n
}

// workerLoop — цикл воркера: попытка → спин → блокировка.
// Задачи забираются пачками (до batchSize): один захват мьютекса очереди
// амортизируется на несколько задач.
func (p *Pool) workerLoop(w *worker) {
	defer func() {
		p.wg.Done()
		p.removeWorker(w)
	}()
	var buf [batchSize]func()
	for {
		// Мягкая остановка (менеджер сократил пул)?
		select {
		case <-w.stop:
			return
		default:
		}
		// 1. Задачи уже ждут? Забрать пачку без блокировки.
		if n, closed := p.q.popBatch(buf[:]); closed {
			return
		} else if n > 0 {
			p.runBatch(buf[:n])
			clear(buf[:n])
			continue
		}
		// 2. Короткий спин: микровсплески бурста без системных вызовов.
		spun := false
		for i := 0; i < p.spin; i++ {
			select {
			case <-w.stop:
				return
			default:
			}
			runtime.Gosched()
			if n, closed := p.q.popBatch(buf[:]); closed {
				return
			} else if n > 0 {
				p.runBatch(buf[:n])
				clear(buf[:n])
				spun = true
				break
			}
		}
		if spun {
			continue
		}
		// 3. Полноценная блокировка: Cond до непустой очереди,
		// стопа или закрытия.
		n, closed := p.q.popBlocking(buf[:], w.stop)
		if closed {
			return
		}
		p.runBatch(buf[:n])
		clear(buf[:n])
	}
}

// runBatch выполняет пачку задач подряд.
func (p *Pool) runBatch(tasks []func()) {
	for _, t := range tasks {
		p.run(t)
	}
}

// run выполняет задачу: учёт параллелизма, погашение panic, метрики.
func (p *Pool) run(t func()) {
	p.lastActivity.Store(time.Now().UnixNano())
	n := p.running.Add(1)
	for {
		m := p.maxParallel.Load()
		if n <= m || p.maxParallel.CompareAndSwap(m, n) {
			break
		}
	}
	defer func() {
		if r := recover(); r != nil {
			p.recovered.Add(1)
		}
		p.running.Add(-1)
		p.completed.Add(1)
	}()
	t()
}