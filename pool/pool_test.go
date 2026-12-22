package pool

import (
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

func TestMillionTasks(t *testing.T) {
	const n = 1_000_000
	p := New(4, 16)
	seen := make([]atomic.Int32, n)
	for i := range n {
		p.Enqueue(func() { seen[i].Add(1) })
	}
	p.Shutdown()
	for i := range seen {
		if got := seen[i].Load(); got != 1 {
			t.Fatalf("task %d ran %d times", i, got)
		}
	}
	if got := p.Stats().Completed; got != n {
		t.Fatalf("completed = %d, want %d", got, n)
	}
}

func TestWakeAfterIdle(t *testing.T) {
	p := New(2, 2, WithIdleTimeout(300*time.Millisecond), WithTickInterval(50*time.Millisecond))

	var wg sync.WaitGroup
	wg.Add(10)
	for i := 0; i < 10; i++ {
		p.Enqueue(wg.Done)
	}
	wg.Wait()

	// Пауза дольше idle: даём воркерам время перейти к ожиданию.
	time.Sleep(500 * time.Millisecond)

	var wg2 sync.WaitGroup
	wg2.Add(10)
	for i := 0; i < 10; i++ {
		p.Enqueue(wg2.Done)
	}
	wg2.Wait()
	p.Shutdown()

	st := p.Stats()
	if st.Completed != 20 {
		t.Fatalf("completed = %d, want 20", st.Completed)
	}
	if st.StartedWorkers != 2 {
		t.Fatalf("started = %d, want 2 (пробуждение тех же воркеров)", st.StartedWorkers)
	}
}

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
	p.Shutdown()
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
}

func TestGrowAndShrink(t *testing.T) {
	p := New(2, 8, WithIdleTimeout(100*time.Millisecond), WithTickInterval(10*time.Millisecond))
	defer p.Shutdown()
	release := make(chan struct{})
	started := make(chan struct{}, 8)
	// Держим воркеров занятыми независимо от скорости машины.
	for range 8 * batchSize {
		p.Enqueue(func() {
			select {
			case started <- struct{}{}:
			default:
			}
			<-release
		})
	}
	deadline := time.After(3 * time.Second)
	for range 8 {
		select {
		case <-started:
		case <-deadline:
			close(release)
			t.Fatal("пул не вырос до восьми занятых воркеров")
		}
	}
	close(release)
	deadline = time.After(3 * time.Second)
	for p.Stats().Workers != 2 {
		select {
		case <-deadline:
			t.Fatal("пул не сократился до двух воркеров")
		case <-time.After(10 * time.Millisecond):
		}
	}
	if st := p.Stats(); st.StartedWorkers != 8 || st.MaxParallelism != 8 {
		t.Fatalf("unexpected worker counts: %+v", st)
	}
}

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
	wg.Add(5)
	for range 5 {
		p.Enqueue(wg.Done)
	}
	wg.Wait()
	p.Shutdown()
	st := p.Stats()
	if st.RecoveredPanics != tasks/10 {
		t.Fatalf("recovered = %d, want %d", st.RecoveredPanics, tasks/10)
	}
	if st.Completed != tasks+5 {
		t.Fatalf("completed = %d, want %d", st.Completed, tasks+5)
	}
}

func TestShutdownDrains(t *testing.T) {
	p := New(2, 2, WithTickInterval(50*time.Millisecond))
	const tasks = 1000
	var done atomic.Int64
	for range tasks {
		p.Enqueue(func() { done.Add(1) })
	}
	// Проверяем гарантию самого Shutdown без дополнительного ожидания.
	p.Shutdown()
	if got := done.Load(); got != tasks {
		t.Fatalf("done = %d, want %d", got, tasks)
	}
	if st := p.Stats(); st.Workers != 0 {
		t.Fatalf("workers after shutdown = %d, want 0", st.Workers)
	}
}

func TestMinWorkersAtInit(t *testing.T) {
	p := New(3, 6)
	defer p.Shutdown()
	if st := p.Stats(); st.Workers != 3 {
		t.Fatalf("workers = %d, want 3 сразу после New", st.Workers)
	}
}

func TestConcurrentShutdown(t *testing.T) {
	p := New(2, 4, WithQueueSize(1))
	var accepted, ran atomic.Int64
	task := func() { ran.Add(1) }
	submit := func() {
		defer func() {
			if r := recover(); r != nil && r != "pool: Enqueue after Shutdown" {
				t.Errorf("unexpected panic: %v", r)
			}
		}()
		p.Enqueue(task)
		accepted.Add(1)
	}
	submit()
	start := make(chan struct{})
	var wg sync.WaitGroup
	for range 100 {
		wg.Add(1)
		go func() { defer wg.Done(); <-start; submit() }()
	}
	for range 4 {
		wg.Add(1)
		go func() { defer wg.Done(); <-start; p.Shutdown() }()
	}
	close(start)
	wg.Wait()
	before := accepted.Load()
	submit()
	if accepted.Load() != before {
		t.Fatal("accepted task after Shutdown")
	}
	st := p.Stats()
	if ran.Load() != before || st.Completed != before || st.QueueLen != 0 || st.Workers != 0 || st.StartedWorkers != st.StoppedWorkers {
		t.Fatalf("accepted=%d ran=%d stats=%+v", before, ran.Load(), st)
	}
}
