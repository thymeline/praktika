package main

import (
	"bufio"
	"context"
	"flag"
	"fmt"
	"net"
	"os"
	"os/signal"
	"strings"
	"sync"
	"syscall"
	"time"
)

// go run main.go -f hosts.txt -c (повторы)
// go run main.go -f hosts.txt -monitor
// остановка: Ctrl+C

type PingResult struct {
	Timestamp time.Time
	Host      string
	Success   bool
	Latency   time.Duration
	Attempt   int
	MaxTrials int
}

func main() {
	fileFlag := flag.String("f", "", "файл со списком хостов")
	countFlag := flag.Int("c", 0, "количество повторов")
	monitorFlag := flag.Bool("monitor", false, "режим постоянного мониторинга")
	flag.Parse()

	if *fileFlag == "" {
		fmt.Fprintf(os.Stderr, "Необходимо указать файл с хостами через -f\n")
		flag.Usage()
		os.Exit(1)
	}

	if *monitorFlag {
		runMonitorMode(*fileFlag)
	} else if *countFlag > 0 {
		runBatchMode(*fileFlag, *countFlag)
	} else {
		fmt.Fprintf(os.Stderr, "Необходимо указать -c N или -monitor\n")
		flag.Usage()
		os.Exit(1)
	}
}

func runBatchMode(filename string, count int) {
	hosts, err := readHostsFile(filename)
	if err != nil {
		fmt.Fprintf(os.Stderr, "Ошибка чтения файла: %v\n", err)
		os.Exit(1)
	}

	logFile, err := os.OpenFile("monitor.log", os.O_APPEND|os.O_CREATE|os.O_WRONLY, 0644)
	if err != nil {
		fmt.Fprintf(os.Stderr, "Ошибка создания файла лога: %v\n", err)
		os.Exit(1)
	}
	defer logFile.Close()

	fmt.Printf("%-15s %-6s %-10s %s\n", "Хост", "Статус", "Время", "Попытка")

	for _, host := range hosts {
		host = strings.TrimSpace(host)
		if host == "" {
			continue
		}

		for attempt := 1; attempt <= count; attempt++ {
			success, latency := pingHost(host)

			result := PingResult{
				Timestamp: time.Now(),
				Host:      host,
				Success:   success,
				Latency:   latency,
				Attempt:   attempt,
				MaxTrials: count,
			}

			printResult(result)
			logResult(logFile, result)

			if attempt < count {
				time.Sleep(1 * time.Second)
			}
		}
	}
}

func runMonitorMode(filename string) {
	hosts, err := readHostsFile(filename)
	if err != nil {
		fmt.Fprintf(os.Stderr, "Ошибка чтения файла: %v\n", err)
		os.Exit(1)
	}

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	results := make(chan PingResult)
	sigChan := make(chan os.Signal, 1)
	signal.Notify(sigChan, syscall.SIGINT, syscall.SIGTERM)

	logFile, err := os.OpenFile("monitor.log", os.O_APPEND|os.O_CREATE|os.O_WRONLY, 0644)
	if err != nil {
		fmt.Fprintf(os.Stderr, "Ошибка создания файла лога: %v\n", err)
		os.Exit(1)
	}
	defer logFile.Close()

	fmt.Printf("%-20s %-15s %-6s %-10s\n", "Время", "Хост", "Статус", "Задержка")

	var wg sync.WaitGroup
	wg.Add(1)
	go resultListener(ctx, &wg, results, logFile)

	workerWg := sync.WaitGroup{}
	for _, host := range hosts {
		host = strings.TrimSpace(host)
		if host == "" {
			continue
		}

		workerWg.Add(1)
		go monitorWorker(ctx, &workerWg, host, results)
	}

	<-sigChan
	fmt.Println("\nОстанавливаем мониторинг...")
	cancel()

	workerWg.Wait()
	close(results)
	wg.Wait()
}

func monitorWorker(ctx context.Context, wg *sync.WaitGroup, host string, results chan<- PingResult) {
	defer wg.Done()

	ticker := time.NewTicker(5 * time.Second)
	defer ticker.Stop()

	attempt := 1
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			success, latency := pingHost(host)

			result := PingResult{
				Timestamp: time.Now(),
				Host:      host,
				Success:   success,
				Latency:   latency,
				Attempt:   attempt,
				MaxTrials: 0,
			}

			select {
			case results <- result:
			case <-ctx.Done():
				return
			}
			attempt++
		}
	}
}

func resultListener(ctx context.Context, wg *sync.WaitGroup, results <-chan PingResult, logFile *os.File) {
	defer wg.Done()

	for {
		select {
		case <-ctx.Done():
			for {
				select {
				case result, ok := <-results:
					if !ok {
						return
					}
					printMonitorResult(result)
					logResult(logFile, result)
				default:
					return
				}
			}
		case result, ok := <-results:
			if !ok {
				return
			}
			printMonitorResult(result)
			logResult(logFile, result)
		}
	}
}

func pingHost(host string) (bool, time.Duration) {
	start := time.Now()
	conn, err := net.DialTimeout("tcp", host+":80", 2*time.Second)
	if err != nil {
		return false, 0
	}
	conn.Close()
	return true, time.Since(start)
}

func printResult(result PingResult) {
	status := "OK"
	latencyStr := fmt.Sprintf("%dms", result.Latency.Milliseconds())
	if !result.Success {
		status = "Timeout"
		latencyStr = "0ms"
	}
	fmt.Printf("%-15s %-6s %-10s %d/%d\n",
		result.Host, status, latencyStr, result.Attempt, result.MaxTrials)
}

func printMonitorResult(result PingResult) {
	status := "OK"
	latencyStr := fmt.Sprintf("%dms", result.Latency.Milliseconds())
	if !result.Success {
		status = "Timeout"
		latencyStr = "0ms"
	}
	fmt.Printf("%-20s %-15s %-6s %-10s\n",
		result.Timestamp.Format("2006-01-02 15:04:05"),
		result.Host, status, latencyStr)
}

func logResult(file *os.File, result PingResult) {
	status := "OK"
	if !result.Success {
		status = "Timeout"
	}
	logLine := fmt.Sprintf("%s | %s | %s | %dms\n",
		result.Timestamp.Format("2006-01-02 15:04:05"),
		result.Host, status, result.Latency.Milliseconds())
	file.WriteString(logLine)
}

func readHostsFile(filename string) ([]string, error) {
	file, err := os.Open(filename)
	if err != nil {
		return nil, err
	}
	defer file.Close()

	var hosts []string
	scanner := bufio.NewScanner(file)
	for scanner.Scan() {
		line := strings.TrimSpace(scanner.Text())
		if line != "" && !strings.HasPrefix(line, "#") {
			hosts = append(hosts, line)
		}
	}
	return hosts, scanner.Err()
}
