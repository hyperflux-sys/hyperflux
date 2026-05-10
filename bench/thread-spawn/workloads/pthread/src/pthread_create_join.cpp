#include <algorithm>
#include <atomic>
#include <cerrno>
#include <cstdint>
#include <cstdio>
#include <cstdlib>
#include <cstring>
#include <filesystem>
#include <fstream>
#include <iostream>
#include <stdexcept>
#include <string>
#include <time.h>
#include <vector>

#include <pthread.h>

namespace {

struct Options {
    std::size_t samples = 1000;
    std::size_t warmup = 30;
    std::filesystem::path output_dir = ".";
};

struct Sample {
    std::uint64_t spawn_call_ns = 0;
    std::uint64_t spawn_to_entry_ns = 0;
    std::uint64_t spawn_join_roundtrip_ns = 0;
};

struct Stats {
    std::uint64_t min = 0;
    std::uint64_t p50 = 0;
    std::uint64_t p90 = 0;
    std::uint64_t p99 = 0;
    std::uint64_t max = 0;
};

struct WorkerState {
    std::uint64_t start_ns = 0;
    std::atomic<std::uint64_t> entry_delta_ns{0};
};

std::uint64_t now_ns() {
    timespec ts{};
    if (clock_gettime(CLOCK_MONOTONIC_RAW, &ts) != 0) {
        throw std::runtime_error(std::string("clock_gettime failed: ") + std::strerror(errno));
    }
    return static_cast<std::uint64_t>(ts.tv_sec) * 1000000000ull
        + static_cast<std::uint64_t>(ts.tv_nsec);
}

void* empty_worker(void* arg) {
    auto* state = static_cast<WorkerState*>(arg);
    state->entry_delta_ns.store(now_ns() - state->start_ns, std::memory_order_release);
    return nullptr;
}

Sample run_once() {
    WorkerState state;
    pthread_t thread{};

    const std::uint64_t start = now_ns();
    state.start_ns = start;
    const int create_rc = pthread_create(&thread, nullptr, empty_worker, &state);
    const std::uint64_t after_create = now_ns();
    if (create_rc != 0) {
        throw std::runtime_error(std::string("pthread_create failed: ") + std::strerror(create_rc));
    }

    const int join_rc = pthread_join(thread, nullptr);
    const std::uint64_t after_join = now_ns();
    if (join_rc != 0) {
        throw std::runtime_error(std::string("pthread_join failed: ") + std::strerror(join_rc));
    }

    return Sample{
        after_create - start,
        state.entry_delta_ns.load(std::memory_order_acquire),
        after_join - start,
    };
}

Stats compute_stats(std::vector<std::uint64_t> values) {
    if (values.empty()) {
        throw std::runtime_error("cannot compute stats for an empty vector");
    }
    std::sort(values.begin(), values.end());
    const std::size_t n = values.size();
    return Stats{
        values.front(),
        values[n * 50 / 100],
        values[n * 90 / 100],
        values[n * 99 / 100],
        values.back(),
    };
}

std::uint64_t measure_baseline_overhead(std::size_t samples) {
    std::vector<std::uint64_t> deltas;
    deltas.reserve(samples);
    for (std::size_t i = 0; i < samples; ++i) {
        const std::uint64_t start = now_ns();
        const std::uint64_t end = now_ns();
        deltas.push_back(end - start);
    }
    return compute_stats(std::move(deltas)).p50;
}

void write_raw_csv(const std::filesystem::path& path, const std::vector<Sample>& samples) {
    std::ofstream out(path);
    if (!out) {
        throw std::runtime_error("failed to open raw csv: " + path.string());
    }
    out << "sample,spawn_call,spawn_to_entry,spawn_join_roundtrip\n";
    for (std::size_t i = 0; i < samples.size(); ++i) {
        out << i << ',' << samples[i].spawn_call_ns << ','
            << samples[i].spawn_to_entry_ns << ','
            << samples[i].spawn_join_roundtrip_ns << '\n';
    }
}

void write_metric_row(
    std::ofstream& out,
    const std::string& config,
    const std::string& metric,
    const Stats& stats,
    std::uint64_t baseline_overhead) {
    out << config << ',' << metric << ',' << stats.min << ',' << stats.p50 << ','
        << stats.p90 << ',' << stats.p99 << ',' << stats.max << ','
        << baseline_overhead << '\n';
}

void write_aggregated_csv(
    const std::filesystem::path& path,
    const std::string& config,
    const std::vector<Sample>& samples,
    std::uint64_t baseline_overhead) {
    std::vector<std::uint64_t> spawn_call;
    std::vector<std::uint64_t> spawn_to_entry;
    std::vector<std::uint64_t> spawn_join_roundtrip;
    spawn_call.reserve(samples.size());
    spawn_to_entry.reserve(samples.size());
    spawn_join_roundtrip.reserve(samples.size());
    for (const auto& sample : samples) {
        spawn_call.push_back(sample.spawn_call_ns);
        spawn_to_entry.push_back(sample.spawn_to_entry_ns);
        spawn_join_roundtrip.push_back(sample.spawn_join_roundtrip_ns);
    }

    std::ofstream out(path);
    if (!out) {
        throw std::runtime_error("failed to open aggregated csv: " + path.string());
    }
    out << "config,metric,min,p50,p90,p99,max,baseline_overhead\n";
    write_metric_row(out, config, "spawn_call", compute_stats(std::move(spawn_call)), baseline_overhead);
    write_metric_row(
        out,
        config,
        "spawn_to_entry",
        compute_stats(std::move(spawn_to_entry)),
        baseline_overhead);
    write_metric_row(
        out,
        config,
        "spawn_join_roundtrip",
        compute_stats(std::move(spawn_join_roundtrip)),
        baseline_overhead);
}

void print_usage(const char* argv0) {
    std::cerr << "Usage: " << argv0 << " --samples N --warmup N --output DIR\n";
}

Options parse_args(int argc, char** argv) {
    Options options;
    for (int i = 1; i < argc; ++i) {
        const std::string arg = argv[i];
        auto require_value = [&](const char* name) -> const char* {
            if (i + 1 >= argc) {
                throw std::runtime_error(std::string("missing value for ") + name);
            }
            return argv[++i];
        };

        if (arg == "--samples") {
            options.samples = std::stoull(require_value("--samples"));
        } else if (arg == "--warmup") {
            options.warmup = std::stoull(require_value("--warmup"));
        } else if (arg == "--output") {
            options.output_dir = require_value("--output");
        } else if (arg == "--help" || arg == "-h") {
            print_usage(argv[0]);
            std::exit(0);
        } else {
            throw std::runtime_error("unknown argument: " + arg);
        }
    }

    if (options.samples == 0) {
        throw std::runtime_error("--samples must be > 0");
    }
    return options;
}

} // namespace

int main(int argc, char** argv) {
    try {
        const Options options = parse_args(argc, argv);
        std::filesystem::create_directories(options.output_dir);

        for (std::size_t i = 0; i < options.warmup; ++i) {
            (void)run_once();
        }

        std::vector<Sample> samples;
        samples.reserve(options.samples);
        for (std::size_t i = 0; i < options.samples; ++i) {
            samples.push_back(run_once());
        }

        const auto baseline = measure_baseline_overhead(options.samples);
        write_raw_csv(options.output_dir / "raw_pthread.csv", samples);
        write_aggregated_csv(options.output_dir / "aggregated.csv", "pthread", samples, baseline);

        std::cout << "[pthread-create-join] wrote " << samples.size()
                  << " samples to " << options.output_dir << '\n';
        return 0;
    } catch (const std::exception& e) {
        std::cerr << "[pthread-create-join][error] " << e.what() << '\n';
        return 1;
    }
}
