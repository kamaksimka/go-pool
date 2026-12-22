package pool

import "runtime"

// startWorkerLocked вызывается при создании пула или под мьютексом очереди.
func (p *Pool) startWorkerLocked() {
	p.q.workers++
	p.started.Add(1)
	p.wg.Add(1)
	go p.workerLoop()
}

func (p *Pool) workerLoop() {
	defer p.wg.Done()
	defer p.stopped.Add(1)
	var buf [batchSize]func()
	for {
		n, stop := p.q.popBatch(buf[:], false)
		// Перед блокировкой даём отправителям возможность пополнить очередь.
		for i := 0; n == 0 && !stop && i < p.spin; i++ {
			runtime.Gosched()
			n, stop = p.q.popBatch(buf[:], false)
		}
		if n == 0 && !stop {
			n, stop = p.q.popBatch(buf[:], true)
		}
		if stop {
			return
		}
		for i, task := range buf[:n] {
			p.run(task)
			buf[i] = nil
		}
	}
}

// run перехватывает панику отдельной задачи, чтобы продолжить обработку пачки.
func (p *Pool) run(t func()) {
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
