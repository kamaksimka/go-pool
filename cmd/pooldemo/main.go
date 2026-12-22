// Команда pooldemo — программа-потребитель: передаёт пулу горутин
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
	"os"
	"runtime"
	"sync"
	"time"

	"itmo-parallelism/pool"
)

func main() {
	minW := flag.Int("min", 4, "минимум воркеров пула")
	maxW := flag.Int("max", runtime.NumCPU()*4, "максимум воркеров пула")
	tasks := flag.Int("tasks", 1_000_000, "количество задач в раунде")
	rounds := flag.Int("rounds", 1, "количество раундов (при нескольких раундах первый служит прогревом)")
	naive := flag.Bool("naive", false, "сравнить с наивным `go task()` на каждую задачу")
	compareTasks := flag.Int("compare-tasks", 100_000, "сколько задач в naive-сравнении")
	idle := flag.Duration("idle", 2*time.Second, "таймер простоя перед сокращением")
	flag.Parse()
	if *tasks < 1 || *rounds < 1 || *minW < 1 || *maxW < *minW || *idle < 0 || (*naive && *compareTasks < 1) {
		fmt.Fprintln(os.Stderr, "Нужны положительные числа задач, раундов и воркеров, max >= min и idle >= 0")
		os.Exit(2)
	}

	fmt.Printf("Пул: min=%d max=%d, задач=%d, раундов=%d, idle=%s\n",
		*minW, *maxW, *tasks, *rounds, *idle)

	p := pool.New(*minW, *maxW, pool.WithIdleTimeout(*idle))
	var total time.Duration
	measured := 0
	for r := range *rounds {
		var wg sync.WaitGroup
		wg.Add(*tasks)
		task := wg.Done
		start := time.Now()
		for range *tasks {
			p.Enqueue(task)
		}
		wg.Wait()
		elapsed := time.Since(start)
		label := ""
		if r == 0 && *rounds > 1 {
			label = " (прогрев)"
		} else {
			total += elapsed
			measured++
		}
		fmt.Printf("Раунд %d: %s%s\n", r+1, elapsed, label)
	}

	// Последняя задача может вызвать Done до обновления счётчика Completed.
	p.Shutdown()
	st := p.Stats()
	avg := total.Seconds() / float64(measured)
	fmt.Println("\n=== Пул горутин ===")
	fmt.Printf("Выполнено за все раунды: %d\n", st.Completed)
	fmt.Printf("Время измеренных раундов: %s\n", total)
	fmt.Printf("Среднее время: %.6f мс\n", avg*1000)
	fmt.Printf("Средняя пропускная способность: %.0f задач/сек\n", float64(*tasks)/avg)
	fmt.Printf("Пик параллелизма:    %d\n", st.MaxParallelism)
	fmt.Printf("После Shutdown: живых=%d, запущено=%d, остановлено=%d\n",
		st.Workers, st.StartedWorkers, st.StoppedWorkers)
	fmt.Printf("Перехвачено паник:     %d\n", st.RecoveredPanics)

	// --- Наивное сравнение (опция) ------------------------------------------
	if *naive {
		var wg2 sync.WaitGroup

		wg2.Add(*compareTasks)
		start := time.Now()
		for i := 0; i < *compareTasks; i++ {
			go wg2.Done()
		}
		wg2.Wait()
		elapsed := time.Since(start)
		fmt.Println("\n=== Наивно: `go task()` на каждую задачу ===")
		fmt.Printf("Задач:              %d\n", *compareTasks)
		fmt.Printf("Время:              %s\n", elapsed.Round(time.Microsecond))
		fmt.Printf("Пропускная способность: %.0f задач/сек\n", float64(*compareTasks)/elapsed.Seconds())
	}
}
