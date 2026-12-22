package pool

import (
	"runtime"
	"time"
)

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

// adjust проверяет нагрузку один раз за тик.
func (p *Pool) adjust() {
	q := p.q
	q.mu.Lock()
	defer q.mu.Unlock()
	if q.closed {
		return
	}

	n, pending := q.workers, q.pending()
	active, completed := p.running.Load(), p.completed.Load()
	progress := completed - p.lastCompleted
	p.lastCompleted = completed

	// Если очередь удаётся обработать за один интервал, рост не нужен.
	// При отсутствии прогресса даже одна ожидающая задача важна.
	busy := active >= int64(min(n, runtime.GOMAXPROCS(0)))
	if n < p.max && busy && int64(pending) > progress {
		p.backlogStreak++
		if p.backlogStreak >= p.streak {
			for range min(growBatchPerTick, p.max-n, pending) {
				p.startWorkerLocked()
			}
		}
	} else {
		p.backlogStreak = 0
	}

	// Одна только пустая очередь не означает простой — у воркеров
	// могут оставаться задачи в уже полученных пачках.
	if pending > 0 || active > 0 || progress > 0 {
		p.idleSince = time.Time{}
		return
	}
	if p.idleSince.IsZero() {
		p.idleSince = time.Now()
	}
	if n > p.min && time.Since(p.idleSince) >= p.idle {
		q.retire = min(shrinkBatchPerTick, n-p.min)
		q.cond.Broadcast()
	}
}
