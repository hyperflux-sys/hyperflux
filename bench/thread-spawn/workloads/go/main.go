package main

import (
	"encoding/csv"
	"flag"
	"fmt"
	"os"
	"path/filepath"
	"runtime"
	"sort"
	"strconv"
	"sync"
	"sync/atomic"
	"time"
)

type sample struct {
	spawnCallNs          int64
	spawnToEntryNs       int64
	spawnJoinRoundtripNs int64
}

type stats struct {
	min int64
	p50 int64
	p90 int64
	p99 int64
	max int64
}

func computeStats(values []int64) stats {
	if len(values) == 0 {
		panic("cannot compute stats for empty values")
	}
	sorted := append([]int64(nil), values...)
	sort.Slice(sorted, func(i, j int) bool { return sorted[i] < sorted[j] })
	n := len(sorted)
	return stats{
		min: sorted[0],
		p50: sorted[n*50/100],
		p90: sorted[n*90/100],
		p99: sorted[n*99/100],
		max: sorted[n-1],
	}
}

func measureBaseline(samples int) int64 {
	values := make([]int64, 0, samples)
	for i := 0; i < samples; i++ {
		start := time.Now()
		values = append(values, time.Since(start).Nanoseconds())
	}
	return computeStats(values).p50
}

func runChannelOnce() sample {
	var entry atomic.Int64
	done := make(chan struct{})

	start := time.Now()
	go func() {
		entry.Store(time.Since(start).Nanoseconds())
		close(done)
	}()
	spawnCall := time.Since(start).Nanoseconds()
	<-done
	roundtrip := time.Since(start).Nanoseconds()

	return sample{spawnCall, entry.Load(), roundtrip}
}

func runWaitGroupOnce() sample {
	var entry atomic.Int64
	var wg sync.WaitGroup
	wg.Add(1)

	start := time.Now()
	go func() {
		entry.Store(time.Since(start).Nanoseconds())
		wg.Done()
	}()
	spawnCall := time.Since(start).Nanoseconds()
	wg.Wait()
	roundtrip := time.Since(start).Nanoseconds()

	return sample{spawnCall, entry.Load(), roundtrip}
}

func runConfig(samples, warmup int, once func() sample) []sample {
	for i := 0; i < warmup; i++ {
		_ = once()
	}
	out := make([]sample, 0, samples)
	for i := 0; i < samples; i++ {
		out = append(out, once())
	}
	return out
}

func writeRaw(path string, samples []sample) error {
	file, err := os.Create(path)
	if err != nil {
		return err
	}
	defer file.Close()

	writer := csv.NewWriter(file)
	defer writer.Flush()

	if err := writer.Write([]string{"sample", "spawn_call", "spawn_to_entry", "spawn_join_roundtrip"}); err != nil {
		return err
	}
	for i, sample := range samples {
		if err := writer.Write([]string{
			strconv.Itoa(i),
			strconv.FormatInt(sample.spawnCallNs, 10),
			strconv.FormatInt(sample.spawnToEntryNs, 10),
			strconv.FormatInt(sample.spawnJoinRoundtripNs, 10),
		}); err != nil {
			return err
		}
	}
	return writer.Error()
}

func metricValues(samples []sample, metric string) []int64 {
	values := make([]int64, 0, len(samples))
	for _, sample := range samples {
		switch metric {
		case "spawn_call":
			values = append(values, sample.spawnCallNs)
		case "spawn_to_entry":
			values = append(values, sample.spawnToEntryNs)
		case "spawn_join_roundtrip":
			values = append(values, sample.spawnJoinRoundtripNs)
		default:
			panic("unknown metric: " + metric)
		}
	}
	return values
}

func writeMetricRow(writer *csv.Writer, config, metric string, samples []sample, baseline int64) error {
	stat := computeStats(metricValues(samples, metric))
	return writer.Write([]string{
		config,
		metric,
		strconv.FormatInt(stat.min, 10),
		strconv.FormatInt(stat.p50, 10),
		strconv.FormatInt(stat.p90, 10),
		strconv.FormatInt(stat.p99, 10),
		strconv.FormatInt(stat.max, 10),
		strconv.FormatInt(baseline, 10),
	})
}

func main() {
	samples := flag.Int("samples", 1000, "measured samples after warmup")
	warmup := flag.Int("warmup", 30, "untimed warmup iterations")
	output := flag.String("output", ".", "output directory")
	flag.Parse()

	if *samples <= 0 {
		fmt.Fprintln(os.Stderr, "[go-goroutine-spawn][error] --samples must be > 0")
		os.Exit(1)
	}
	if *warmup < 0 {
		fmt.Fprintln(os.Stderr, "[go-goroutine-spawn][error] --warmup must be >= 0")
		os.Exit(1)
	}

	runtime.GOMAXPROCS(1)

	if err := os.MkdirAll(*output, 0o755); err != nil {
		fmt.Fprintf(os.Stderr, "[go-goroutine-spawn][error] mkdir output: %v\n", err)
		os.Exit(1)
	}

	configs := []struct {
		name string
		once func() sample
	}{
		{"goroutine_channel", runChannelOnce},
		{"goroutine_waitgroup", runWaitGroupOnce},
	}

	baseline := measureBaseline(*samples)
	aggregatedPath := filepath.Join(*output, "aggregated.csv")
	aggregatedFile, err := os.Create(aggregatedPath)
	if err != nil {
		fmt.Fprintf(os.Stderr, "[go-goroutine-spawn][error] create aggregated csv: %v\n", err)
		os.Exit(1)
	}
	defer aggregatedFile.Close()
	aggregated := csv.NewWriter(aggregatedFile)
	defer aggregated.Flush()

	if err := aggregated.Write([]string{"config", "metric", "min", "p50", "p90", "p99", "max", "baseline_overhead"}); err != nil {
		fmt.Fprintf(os.Stderr, "[go-goroutine-spawn][error] write header: %v\n", err)
		os.Exit(1)
	}

	for _, config := range configs {
		configSamples := runConfig(*samples, *warmup, config.once)
		if err := writeRaw(filepath.Join(*output, "raw_"+config.name+".csv"), configSamples); err != nil {
			fmt.Fprintf(os.Stderr, "[go-goroutine-spawn][error] write raw %s: %v\n", config.name, err)
			os.Exit(1)
		}
		for _, metric := range []string{"spawn_call", "spawn_to_entry", "spawn_join_roundtrip"} {
			if err := writeMetricRow(aggregated, config.name, metric, configSamples, baseline); err != nil {
				fmt.Fprintf(os.Stderr, "[go-goroutine-spawn][error] write metric: %v\n", err)
				os.Exit(1)
			}
		}
		fmt.Printf("[go-goroutine-spawn] wrote %d samples for %s\n", len(configSamples), config.name)
	}
	if err := aggregated.Error(); err != nil {
		fmt.Fprintf(os.Stderr, "[go-goroutine-spawn][error] flush aggregated csv: %v\n", err)
		os.Exit(1)
	}
}
