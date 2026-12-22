package pool

import (
	"runtime"
	"time"
)

// manage — менеджер количества воркеров: периодический тик
// (time.Ticker, аналог System.Threading.Timer) с проверкой adjust.
func (p *Pool) manage() {
	t := time.NewTicker(p.tick)
	defer t.Stop()
	for {
		select {
		case <-t.C:
			p.adjust()
		case <-p.done:
			return
		}
	}
}

// adjust — одна периодическая проверка: рост по backlog, сокращение по простою.
func (p *Pool) adjust() {
	qlen := p.q.len()
	now := time.Now().UnixNano()
	if qlen > 0 {
		p.lastActivity.Store(now)
	}
	n := p.workerCount()

	// Рост: бэклог должен держаться УСТОЙЧИВО (p.streak тиков подряд),
	// иначе короткий всплеск из микротасок накрутит лишние воркеры,
	// которые будут только конкурировать за общую очередь.
	if n < p.max {
		cpus := runtime.NumCPU()
		if qlen > n*2 || (qlen > cpus && qlen > n) {
			p.backlogStreak++
		} else {
			p.backlogStreak = 0
		}
		if p.backlogStreak >= p.streak {
			add := p.max - n
			if add > growBatchPerTick {
				add = growBatchPerTick
			}
			for i := 0; i < add; i++ {
				p.startWorker()
			}
		}
	} else {
		p.backlogStreak = 0
	}

	// Сокращение: очередь пуста и простои дольше idleTimeout —
	// останавливаем часть лишних воркеров (постепенно, пачками).
	idleNs := now - p.lastActivity.Load()
	if n > p.min && qlen == 0 && idleNs >= int64(p.idle) {
		p.stopExtra(shrinkBatchPerTick)
	}
}

// stopExtra останавливает до n лишних воркеров (сверх min), начиная с
// самых старых в реестре.
func (p *Pool) stopExtra(n int) {
	p.workersMu.Lock()
	canStop := len(p.workers) - p.min
	if n > canStop {
		n = canStop
	}
	victims := make([]*worker, n)
	copy(victims, p.workers[:n])
	p.workers = p.workers[n:]
	p.workersMu.Unlock()
	for _, w := range victims {
		select {
		case <-w.stop:
		default:
			close(w.stop)
		}
		p.q.wake() // разбудить возможного блокированного жертву
	}
}