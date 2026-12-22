package pool

import "time"

// Defaults для необязательных параметров.
const (
	defaultIdleTimeout   = 2 * time.Second
	defaultTickInterval  = 100 * time.Millisecond
	defaultSpinAttempts  = 16 // ~ десятки–сотни микросекунд
	defaultQueueSize     = 4096
	defaultBacklogStreak = 3 // тиков подряд с бэклогом перед ростом
	batchSize            = 8 // задач за один захват очереди (амортизация)
	growBatchPerTick     = 2 // пакетный рост: максимум новых воркеров за тик
	shrinkBatchPerTick   = 2 // постепенное сокращение: максимум остановок за тик
)

// Option — необязательный параметр конструктора New.
type Option func(*Pool)

// WithIdleTimeout задаёт период простоя, после которого лишние воркеры
// (сверх MinWorkers) останавливаются. По умолчанию 2 секунды.
func WithIdleTimeout(d time.Duration) Option { return func(p *Pool) { p.idle = d } }

// WithTickInterval задаёт период проверки менеджера. По умолчанию 100 мс.
func WithTickInterval(d time.Duration) Option { return func(p *Pool) { p.tick = d } }

// WithSpinAttempts задаёт число спин-проб перед блокировкой воркера.
func WithSpinAttempts(n int) Option { return func(p *Pool) { p.spin = n } }

// WithQueueSize задаёт стартовую ёмкость предвыделенного буфера очереди.
// Сами задачи сверху не ограничиваются — это только оптимизация аллокации.
func WithQueueSize(n int) Option { return func(p *Pool) { p.queueSize = n } }

// WithBacklogStreak задаёт, сколько тиков подряд должна держаться
// забитая очередь, прежде чем менеджер начнёт растить воркеров.
// Защита от ложного роста на коротких всплесках (миллион микротасок).
// По умолчанию 3.
func WithBacklogStreak(n int) Option { return func(p *Pool) { p.streak = n } }