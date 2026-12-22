package pool

import (
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

// ---------------------------------------------------------------------------
// 1. Сквозной тест: 1 000 000 задач, все выполнены ровно по одному разу.
// ---------------------------------------------------------------------------

func TestMillionTasks(t *testing.T) {
	const n = 1_000_000
	p := New(4, 16)
	var done atomic.Int64
	var wg sync.WaitGroup
	wg.Add(n)
	for i := 0; i < n; i++ {
		p.Enqueue(func() {
			done.Add(1)
			wg.Done()
		})
	}
	wg.Wait()
	if got := done.Load(); got != n {
		t.Fatalf("done = %d, want %d", got, n)
	}
	if got := p.Stats().Completed; got != n {
		t.Fatalf("completed = %d, want %d", got, n)
	}
	p.Shutdown()
}

// ---------------------------------------------------------------------------
// 2. Повторное пробуждение: пул простаивал (воркеры в блокировке),
//    новая партия задач — те же воркеры проснулись, новых не родилось.
// ---------------------------------------------------------------------------

func TestWakeAfterIdle(t *testing.T) {
	p := New(2, 2, WithIdleTimeout(300*time.Millisecond), WithTickInterval(50*time.Millisecond))

	var wg sync.WaitGroup
	wg.Add(10)
	for i := 0; i < 10; i++ {
		p.Enqueue(wg.Done)
	}
	wg.Wait()

	// Пауза дольше idle: воркеры гарантированно уснули.
	time.Sleep(500 * time.Millisecond)

	var wg2 sync.WaitGroup
	wg2.Add(10)
	for i := 0; i < 10; i++ {
		p.Enqueue(wg2.Done)
	}
	wg2.Wait()

	st := p.Stats()
	if st.Completed != 20 {
		t.Fatalf("completed = %d, want 20", st.Completed)
	}
	if st.StartedWorkers != 2 {
		t.Fatalf("started = %d, want 2 (пробуждение тех же воркеров)", st.StartedWorkers)
	}
	p.Shutdown()
}

// ---------------------------------------------------------------------------
// 3. Конкурентная отправка: несколько горутин-отправителей — ни потерь, ни дублей.
// ---------------------------------------------------------------------------

func TestConcurrentEnqueue(t *testing.T) {
	const producers = 8
	const perProducer = 12_500
	p := New(2, 8)
	var counters [producers]atomic.Int64
	var wg sync.WaitGroup
	wg.Add(producers * perProducer)
	for i := 0; i < producers; i++ {
		go func(i int) {
			for j := 0; j < perProducer; j++ {
				p.Enqueue(func() {
					counters[i].Add(1)
					wg.Done()
				})
			}
		}(i)
	}
	wg.Wait()
	total := int64(0)
	for i := 0; i < producers; i++ {
		total += counters[i].Load()
		if counters[i].Load() != perProducer {
			t.Fatalf("producer %d = %d, want %d", i, counters[i].Load(), perProducer)
		}
	}
	if total != producers*perProducer {
		t.Fatalf("total = %d, want %d", total, producers*perProducer)
	}
	p.Shutdown()
}

// ---------------------------------------------------------------------------
// 4. Рост и сокращение: под нагрузкой воркеры растут до max,
//    после простоя возвращаются к min.
// ---------------------------------------------------------------------------

func TestGrowAndShrink(t *testing.T) {
	const tasks = 2000
	p := New(2, 8, WithIdleTimeout(300*time.Millisecond), WithTickInterval(50*time.Millisecond))

	var done atomic.Int64
	var wg sync.WaitGroup
	wg.Add(tasks)
	for i := 0; i < tasks; i++ {
		p.Enqueue(func() {
			time.Sleep(time.Millisecond)
			done.Add(1)
			wg.Done()
		})
	}

	// Под нагрузкой воркеры должны вырасти хотя бы до 3.
	grew := false
	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		if p.Stats().Workers > 2 {
			grew = true
			break
		}
		time.Sleep(20 * time.Millisecond)
	}
	wg.Wait()
	if !grew {
		t.Fatalf("воркеры не выросли сверх min под нагрузкой")
	}

	// После простоя — сокращение обратно к min.
	shrunk := false
	deadline = time.Now().Add(3 * time.Second)
	for time.Now().Before(deadline) {
		if p.Stats().Workers == 2 {
			shrunk = true
			break
		}
		time.Sleep(50 * time.Millisecond)
	}
	if !shrunk {
		t.Fatalf("воркеры не сократились до min после простоя: workers = %d", p.Stats().Workers)
	}
	p.Shutdown()
}

// ---------------------------------------------------------------------------
// 5. panic в задаче не роняет пул и остальные задачи.
// ---------------------------------------------------------------------------

func TestPanicDoesNotKillPool(t *testing.T) {
	p := New(2, 4)
	const tasks = 50
	var done atomic.Int64
	var wg sync.WaitGroup
	wg.Add(tasks)
	for i := 0; i < tasks; i++ {
		panics := i%10 == 0
		p.Enqueue(func() {
			defer wg.Done()
			if panics {
				panic("boom")
			}
			done.Add(1)
		})
	}
	wg.Wait()
	if got := done.Load(); got != tasks-tasks/10 {
		t.Fatalf("done = %d, want %d", got, tasks-tasks/10)
	}
	st := p.Stats()
	if st.RecoveredPanics != tasks/10 {
		t.Fatalf("recovered = %d, want %d", st.RecoveredPanics, tasks/10)
	}
	if st.Completed != tasks {
		t.Fatalf("completed = %d, want %d", st.Completed, tasks)
	}
	// Пул жив: ещё одна партия проходит.
	var wg2 sync.WaitGroup
	wg2.Add(5)
	for i := 0; i < 5; i++ {
		p.Enqueue(wg2.Done)
	}
	wg2.Wait()
	p.Shutdown()
}

// ---------------------------------------------------------------------------
// 6. Shutdown добирает очередь (graceful drain).
// ---------------------------------------------------------------------------

func TestShutdownDrains(t *testing.T) {
	p := New(2, 2, WithTickInterval(50*time.Millisecond))
	const tasks = 1000
	var done atomic.Int64
	var wg sync.WaitGroup
	wg.Add(tasks)
	for i := 0; i < tasks; i++ {
		p.Enqueue(func() {
			done.Add(1)
			wg.Done()
		})
	}
	p.Shutdown() // сразу, не дожидаясь
	wg.Wait()
	if got := done.Load(); got != tasks {
		t.Fatalf("done = %d, want %d", got, tasks)
	}
	if st := p.Stats(); st.Workers != 0 {
		t.Fatalf("workers after shutdown = %d, want 0", st.Workers)
	}
}

// ---------------------------------------------------------------------------
// 7. Инвариант: все min воркеров живы сразу после инициализации.
// ---------------------------------------------------------------------------

func TestMinWorkersAtInit(t *testing.T) {
	p := New(3, 6)
	defer p.Shutdown()
	if st := p.Stats(); st.Workers != 3 {
		t.Fatalf("workers = %d, want 3 сразу после New", st.Workers)
	}
}