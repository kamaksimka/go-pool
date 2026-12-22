// Команда pooldemo — программа-потребитель: планит в пул горутин
// 1 000 000 задач, дожидается завершения всех и печатает статистику.
//
// Запуск:
//
//	go run ./cmd/pooldemo                     // 1 000 000 задач, 1 раунд
//	go run ./cmd/pooldemo -rounds 20          // 20 раундов (1-й — прогрев)
//	go run ./cmd/pooldemo -tasks 100000       // меньше задач
//	go run ./cmd/pooldemo -naive              // + сравнение с «go на задачу»
package main

import (
	"flag"
	"fmt"
	"runtime"
	"sync"
	"sync/atomic"
	"time"

	"itmo-parallelism/pool"
)

func main() {
	minW := flag.Int("min", 4, "минимум воркеров пула")
	maxW := flag.Int("max", runtime.NumCPU()*4, "максимум воркеров пула")
	tasks := flag.Int("tasks", 1_000_000, "количество задач в раунде")
	rounds := flag.Int("rounds", 1, "количество раундов (первый — прогрев, в AVG не входит)")
	naive := flag.Bool("naive", false, "сравнить с наивным `go task()` на каждую задачу")
	compareTasks := flag.Int("compare-tasks", 100_000, "сколько задач в naive-сравнении")
	idle := flag.Duration("idle", 2*time.Second, "таймер простоя перед сокращением")
	flag.Parse()

	fmt.Printf("Пул: min=%d max=%d, задач=%d, раундов=%d, idle=%s\n",
		*minW, *maxW, *tasks, *rounds, *idle)

	// --- Прогон через пул: rounds раундов по tasks задач ---------------------
	p := pool.New(*minW, *maxW, pool.WithIdleTimeout(*idle))

	var totalMs int64 // мс раундов без прогревочного
	var lastDone int64

	for r := 0; r < *rounds; r++ {
		var wg sync.WaitGroup
		wg.Add(*tasks)

		start := time.Now()
		for i := 0; i < *tasks; i++ {
			p.Enqueue(func() {
				wg.Done() // единственная атомарная операция на задачу;
				// выполнение считает сам пул (Stats.Completed)
			})
		}
		wg.Wait()
		elapsed := time.Since(start)
		lastDone = p.Stats().Completed

		warm := "  (прогрев)"
		if r > 0 {
			totalMs += elapsed.Milliseconds()
			warm = ""
		}
		fmt.Printf("%d\t%s\n", elapsed.Milliseconds(), warm)
	}

	st := p.Stats()
	p.Shutdown()

	fmt.Println("\n=== Пул горутин ===")
	fmt.Printf("Задач в раунде:     %d\n", *tasks)
	fmt.Printf("Выполнено (послед.):%d\n", lastDone)
	avgRounds := *rounds - 1
	if avgRounds < 1 {
		avgRounds = 1
	}
	avgMs := float64(totalMs) / float64(avgRounds)
	fmt.Printf("Среднее время:      %.0f мс (без прогрева)\n", avgMs)
	fmt.Printf("Средняя пропускная:  %.0f задач/сек\n", float64(*tasks)/(avgMs/1000))
	fmt.Printf("Max параллелизм:    %d\n", st.MaxParallelism)
	fmt.Printf("Воркеров: живых=%d, запущено=%d, остановлено=%d\n",
		st.Workers, st.StartedWorkers, st.StoppedWorkers)
	fmt.Printf("Погашено panic:     %d\n", st.RecoveredPanics)

	// --- Наивное сравнение (опция) ------------------------------------------
	if *naive {
		var wg2 sync.WaitGroup
		var done2 atomic.Int64
		wg2.Add(*compareTasks)
		start := time.Now()
		for i := 0; i < *compareTasks; i++ {
			go func() {
				done2.Add(1)
				wg2.Done()
			}()
		}
		wg2.Wait()
		elapsed := time.Since(start)
		fmt.Println("\n=== Наивно: `go task()` на каждую задачу ===")
		fmt.Printf("Задач:              %d\n", *compareTasks)
		fmt.Printf("Время:              %s\n", elapsed.Round(time.Microsecond))
		fmt.Printf("Пропускная способность: %.0f задач/сек\n", float64(*compareTasks)/elapsed.Seconds())
	}
}