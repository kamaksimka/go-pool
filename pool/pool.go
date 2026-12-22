// Package pool реализует пул горутин с общей очередью и динамическим
// числом воркеров. Для создания пула используйте New.
package pool

import (
	"sync"
	"sync/atomic"
	"time"
)

// Pool — пул горутин.
type Pool struct {
	q         *workQueue
	min       int
	max       int
	idle      time.Duration
	tick      time.Duration
	spin      int
	queueSize int
	streak    int // число проверок подряд перед ростом

	// Эти поля изменяет только менеджер.
	backlogStreak int
	lastCompleted int64
	idleSince     time.Time

	running     atomic.Int64 // воркеров сейчас занято задачами
	maxParallel atomic.Int64 // максимальный уровень параллелизма
	completed   atomic.Int64 // завершено задач, включая вызвавшие panic
	started     atomic.Int64 // воркеров запущено всего
	stopped     atomic.Int64 // воркеров остановлено всего
	recovered   atomic.Int64 // перехвачено паник

	wg           sync.WaitGroup // живые воркеры + менеджер
	done         chan struct{}  // закрывается при Shutdown (менеджер)
	shutdownOnce sync.Once
}

// New создаёт пул и сразу запускает minWorkers воркеров.
// Нижняя граница minWorkers равна 1, а maxWorkers — minWorkers.
// При недопустимом значении опции New вызывает panic.
func New(minWorkers, maxWorkers int, opts ...Option) *Pool {
	if minWorkers < 1 {
		minWorkers = 1
	}
	if maxWorkers < minWorkers {
		maxWorkers = minWorkers
	}
	p := &Pool{
		min:       minWorkers,
		max:       maxWorkers,
		idle:      defaultIdleTimeout,
		tick:      defaultTickInterval,
		spin:      defaultSpinAttempts,
		queueSize: defaultQueueSize,
		streak:    defaultBacklogStreak,
		done:      make(chan struct{}),
	}
	for _, o := range opts {
		o(p)
	}
	if p.tick <= 0 || p.idle < 0 || p.spin < 0 || p.queueSize < 0 || p.streak < 1 {
		panic("pool: invalid option")
	}
	p.q = newWorkQueue(p.queueSize)

	p.q.mu.Lock()
	for range p.min {
		p.startWorkerLocked()
	}
	p.q.mu.Unlock()

	p.wg.Add(1)
	go func() {
		defer p.wg.Done()
		p.manage()
	}()
	return p
}

// Enqueue добавляет задачу в очередь без ограничения длины.
// Если очередь уже закрыта вызовом Shutdown, Enqueue вызывает panic.
func (p *Pool) Enqueue(task func()) {
	p.q.push(task)
}

// Shutdown прекращает приём задач и ждёт выполнения всех принятых задач
// и выхода воркеров. Повторные и одновременные вызовы безопасны.
// Не вызывайте Shutdown из задачи этого пула — она будет ждать саму себя.
func (p *Pool) Shutdown() {
	p.shutdownOnce.Do(func() {
		p.q.close()
		close(p.done)
		p.wg.Wait()
	})
}

// Stats — снимок статистики пула.
type Stats struct {
	MinWorkers      int
	MaxWorkers      int
	Workers         int   // сейчас живых воркеров
	ActiveWorkers   int64 // занято задачами прямо сейчас
	MaxParallelism  int64 // максимум одновременно выполнявшихся задач
	QueueLen        int   // задач, ещё не взятых воркерами
	Completed       int64 // завершено задач, включая вызвавшие panic
	StartedWorkers  int64 // воркеров запущено всего
	StoppedWorkers  int64 // воркеров остановлено всего
	RecoveredPanics int64 // перехвачено паник
	IdleTimeout     time.Duration
}

// Stats возвращает статистику пула. Во время работы значения счётчиков
// могут меняться между чтениями.
func (p *Pool) Stats() Stats {
	p.q.mu.Lock()
	defer p.q.mu.Unlock()
	return Stats{
		MinWorkers:      p.min,
		MaxWorkers:      p.max,
		Workers:         p.q.workers,
		ActiveWorkers:   p.running.Load(),
		MaxParallelism:  p.maxParallel.Load(),
		QueueLen:        p.q.pending(),
		Completed:       p.completed.Load(),
		StartedWorkers:  p.started.Load(),
		StoppedWorkers:  p.stopped.Load(),
		RecoveredPanics: p.recovered.Load(),
		IdleTimeout:     p.idle,
	}
}
