// Package pool — пул горутин с фиксированным минимумом воркеров,
// запускаемых при инициализации, блокировкой/пробуждением на общей очереди,
// ростом до max под нагрузкой и сокращением лишних воркеров после простоя.
//
// Архитектура (три компонента):
//
//  1. Общая очередь задач (queue.go) — мьютекс + слайс + sync.Cond,
//     с пакетным забором: один захват мьютекса снимает до 8 задач
//     (амортизация синхронизации на микротасках).
//  2. Воркеры (worker.go, горутины) — цикл: забрать пачку (сначала без
//     блокировки, затем короткий спин, затем блокировка на Cond) →
//     выполнить.
//  3. Менеджер (manager.go) — time.Ticker: смотрит на длину очереди и
//     время простоя, запускает новых воркеров (рост) или останавливает
//     лишние (сокращение).
//
// Файлы: pool.go (ядро + публичный API), options.go (опции New),
// queue.go (очередь), worker.go (воркеры), manager.go (рост/сокращение),
// pool_test.go (тесты).
//
// Запреты (по ТЗ): внутри пула нет готовых пулов и «go на каждую задачу»;
// runtime.NumCPU/Gosched — только эвристики.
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
	streak    int // порог устойчивого бэклога (тиков подряд) для роста

	workersMu     sync.Mutex
	workers       []*worker
	backlogStreak int // сколько тиков подряд очередь была забита

	running      atomic.Int64 // воркеров сейчас занято задачами
	maxParallel  atomic.Int64 // максимальный уровень параллелизма
	completed    atomic.Int64 // задач завершено (в т.ч. упавших в panic)
	started      atomic.Int64 // воркеров запущено всего
	stopped      atomic.Int64 // воркеров остановлено всего
	recovered    atomic.Int64 //_panics, погашенных recover
	lastActivity atomic.Int64 // unixnano последнего получения/завершения задачи

	wg           sync.WaitGroup   // живые воркеры + менеджер
	done         chan struct{}    // закрывается при Shutdown (менеджер)
	shutdownOnce sync.Once
	closed       atomic.Bool // задачи больше не принимаются
}

// New создаёт пул и сразу запускает minWorkers воркеров.
// minWorkers >= 1; maxWorkers подтягивается до minWorkers, если меньше.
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
	p.q = newWorkQueue(p.queueSize)
	p.lastActivity.Store(time.Now().UnixNano())

	// Фаза 1: все минимальные воркеры — сразу при инициализации.
	for i := 0; i < p.min; i++ {
		p.startWorker()
	}

	// Менеджер количества воркеров.
	p.wg.Add(1)
	go func() {
		defer p.wg.Done()
		p.manage()
	}()
	return p
}

// Enqueue планит задачу в пул. Очередь не ограничена сверху
// (предвыделенный буфер — только оптимизация аллокации);
// обратная связь естественная: память под миллион ссылок — мегабайты.
func (p *Pool) Enqueue(task func()) {
	if p.closed.Load() {
		panic("pool: Enqueue after Shutdown")
	}
	p.q.push(task)
}

// Shutdown корректно завершает пул: закрывает очередь, воркеры добирают
// остаток и выходят, менеджер останавливается; ждёт всех воркеров.
func (p *Pool) Shutdown() {
	p.shutdownOnce.Do(func() {
		p.closed.Store(true)
		p.q.close() // воркеры: drain → пусто+closed → выход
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
	MaxParallelism  int64 // достигнутый пик параллелизма
	QueueLen        int   // задач в очереди сейчас
	Completed       int64 // задач завершено
	StartedWorkers  int64 // воркеров запущено всего
	StoppedWorkers  int64 // воркеров остановлено всего
	RecoveredPanics int64 // погашенных panic
	IdleTimeout     time.Duration
}

// Stats возвращает снимок состояния пула.
func (p *Pool) Stats() Stats {
	return Stats{
		MinWorkers:      p.min,
		MaxWorkers:      p.max,
		Workers:         p.workerCount(),
		ActiveWorkers:   p.running.Load(),
		MaxParallelism:  p.maxParallel.Load(),
		QueueLen:        p.q.len(),
		Completed:       p.completed.Load(),
		StartedWorkers:  p.started.Load(),
		StoppedWorkers:  p.stopped.Load(),
		RecoveredPanics: p.recovered.Load(),
		IdleTimeout:     p.idle,
	}
}