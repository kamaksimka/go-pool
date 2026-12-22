package pool

import "time"

// Значения по умолчанию и ограничения на размер пачек.
const (
	defaultIdleTimeout   = 2 * time.Second
	defaultTickInterval  = 100 * time.Millisecond
	defaultSpinAttempts  = 16
	defaultQueueSize     = 4096
	defaultBacklogStreak = 3 // проверок подряд перед ростом
	batchSize            = 8 // задач за один захват очереди
	growBatchPerTick     = 2 // пакетный рост: максимум новых воркеров за тик
	shrinkBatchPerTick   = 2 // постепенное сокращение: максимум остановок за тик
)

// Option — необязательный параметр конструктора New.
type Option func(*Pool)

// WithIdleTimeout задаёт период простоя, после которого лишние воркеры
// (сверх MinWorkers) останавливаются. По умолчанию 2 секунды.
func WithIdleTimeout(d time.Duration) Option { return func(p *Pool) { p.idle = d } }

// WithTickInterval задаёт положительный интервал между проверками нагрузки. По умолчанию 100 мс.
func WithTickInterval(d time.Duration) Option { return func(p *Pool) { p.tick = d } }

// WithSpinAttempts задаёт число повторных проверок очереди перед блокировкой.
// Ноль отключает повторные проверки. По умолчанию их 16.
func WithSpinAttempts(n int) Option { return func(p *Pool) { p.spin = n } }

// WithQueueSize задаёт стартовую ёмкость предвыделенного буфера очереди.
// Очередь растёт по мере необходимости. По умолчанию выделено 4096 мест.
func WithQueueSize(n int) Option { return func(p *Pool) { p.queueSize = n } }

// WithBacklogStreak задаёт число последовательных проверок, при которых
// нагрузка должна превышать порог роста. Минимум 1, по умолчанию 3.
func WithBacklogStreak(n int) Option { return func(p *Pool) { p.streak = n } }
