// Copyright (C) 2012 - Will Glozer.  All rights reserved.

#include "wrk.h"
#include "script.h"
#include "main.h"
#include "hdr_histogram.h"
#include "stats.h"

// Max recordable latency of 1 day
#define MAX_LATENCY 24L * 60 * 60 * 1000000
#define HF_MAX_PHASES 64
#define HF_PHASE_NAME_MAX 64
#define HF_PHASE_CHECK_INTERVAL_MS 10

enum {
    OPT_HF_PHASE = 1000,
    OPT_HF_SAMPLE_INTERVAL
};

typedef struct {
    char name[HF_PHASE_NAME_MAX];
    uint64_t duration_us;
    uint64_t start_us;
    uint64_t end_us;
    uint64_t rate;
    bool measured;
} hf_phase;

static struct config {
    uint64_t threads;
    uint64_t connections;
    uint64_t duration;
    uint64_t timeout;
    uint64_t pipeline;
    uint64_t rate;
    uint64_t delay_ms;
    bool     latency;
    bool     u_latency;
    bool     dynamic;
    bool     record_all_responses;
    char    *host;
    char    *script;
    SSL_CTX *ctx;
    hf_phase hf_phases[HF_MAX_PHASES];
    uint64_t hf_phase_count;
    uint64_t hf_sample_interval_us;
    uint64_t hf_run_start_us;
    uint64_t hf_total_duration_us;
} cfg;

static struct {
    stats *requests;
    pthread_mutex_t mutex;
} statistics;

static struct sock sock = {
    .connect  = sock_connect,
    .close    = sock_close,
    .read     = sock_read,
    .write    = sock_write,
    .readable = sock_readable
};

static struct http_parser_settings parser_settings = {
    .on_message_complete = response_complete
};

static volatile sig_atomic_t stop = 0;

static void handler(int sig) {
    stop = 1;
}

static void usage() {
    printf("Usage: wrk <options> <url>                            \n"
           "  Options:                                            \n"
           "    -c, --connections <N>  Connections to keep open   \n"
           "    -d, --duration    <T>  Duration of test           \n"
           "    -t, --threads     <N>  Number of threads to use   \n"
           "                                                      \n"
           "    -s, --script      <S>  Load Lua script file       \n"
           "    -H, --header      <H>  Add header to request      \n"
           "    -L  --latency          Print latency statistics   \n"
           "    -U  --u_latency        Print uncorrected latency statistics\n"
           "        --timeout     <T>  Socket/request timeout     \n"
           "    -B, --batch_latency    Measure latency of whole   \n"
           "                           batches of pipelined ops   \n"
           "                           (as opposed to each op)    \n"
           "    -v, --version          Print version details      \n"
           "    -R, --rate        <T>  work rate (throughput)     \n"
           "                           in requests/sec (total)    \n"
           "                           [Required Parameter]       \n"
           "        --hf-phase NAME:DURATION:RPS:MEASURED          \n"
           "                           add one named HyperFlux phase\n"
           "        --hf-sample-interval <T>                        \n"
           "                           emit HF_INTERVAL bins        \n"
           "                                                      \n"
           "                                                      \n"
           "  Numeric arguments may include a SI unit (1k, 1M, 1G)\n"
           "  Time arguments may include a time unit (2s, 2m, 2h)\n");
}

int main(int argc, char **argv) {
    char *url, **headers = zmalloc(argc * sizeof(char *));
    struct http_parser_url parts = {};

    if (parse_args(&cfg, &url, &parts, headers, argc, argv)) {
        usage();
        exit(1);
    }

    char *schema  = copy_url_part(url, &parts, UF_SCHEMA);
    char *host    = copy_url_part(url, &parts, UF_HOST);
    char *port    = copy_url_part(url, &parts, UF_PORT);
    char *service = port ? port : schema;

    if (!strncmp("https", schema, 5)) {
        if ((cfg.ctx = ssl_init()) == NULL) {
            fprintf(stderr, "unable to initialize SSL\n");
            ERR_print_errors_fp(stderr);
            exit(1);
        }
        sock.connect  = ssl_connect;
        sock.close    = ssl_close;
        sock.read     = ssl_read;
        sock.write    = ssl_write;
        sock.readable = ssl_readable;
    }
	
    cfg.host = host;
	
    signal(SIGPIPE, SIG_IGN);
    signal(SIGINT,  SIG_IGN);

    pthread_mutex_init(&statistics.mutex, NULL);
    statistics.requests = stats_alloc(10);
    thread *threads = zcalloc(cfg.threads * sizeof(thread));

    hdr_init(1, MAX_LATENCY, 3, &(statistics.requests->histogram));


    lua_State *L = script_create(cfg.script, url, headers);
    if (!script_resolve(L, host, service)) {
        char *msg = strerror(errno);
        fprintf(stderr, "unable to connect to %s:%s %s\n", host, service, msg);
        exit(1);
    }
    
    uint64_t connections = cfg.connections / cfg.threads;
    double throughput    = (double)cfg.rate / cfg.threads;
    cfg.hf_run_start_us  = time_us();
    uint64_t stop_at     = cfg.hf_run_start_us + (cfg.duration * 1000000);

    for (uint64_t i = 0; i < cfg.threads; i++) {
        thread *t = &threads[i];
        t->loop        = aeCreateEventLoop(10 + cfg.connections * 3);
        t->connections = connections;
        t->throughput = throughput;
        t->stop_at     = stop_at;

        t->L = script_create(cfg.script, url, headers);
        script_init(L, t, argc - optind, &argv[optind]);

        if (i == 0) {
            cfg.pipeline = script_verify_request(t->L);
            cfg.dynamic = !script_is_static(t->L);
            if (script_want_response(t->L)) {
                parser_settings.on_header_field = header_field;
                parser_settings.on_header_value = header_value;
                parser_settings.on_body         = response_body;
            }
        }

        if (!t->loop || pthread_create(&t->thread, NULL, &thread_main, t)) {
            char *msg = strerror(errno);
            fprintf(stderr, "unable to create thread %"PRIu64": %s\n", i, msg);
            exit(2);
        }
    }

    struct sigaction sa = {
        .sa_handler = handler,
        .sa_flags   = 0,
    };
    sigfillset(&sa.sa_mask);
    sigaction(SIGINT, &sa, NULL);

    char *time = format_time_s(cfg.duration);
    printf("Running %s test @ %s\n", time, url);
    printf("  %"PRIu64" threads and %"PRIu64" connections\n",
            cfg.threads, cfg.connections);

    uint64_t start    = cfg.hf_run_start_us;
    uint64_t complete = 0;
    uint64_t bytes    = 0;
    errors errors     = { 0 };

    struct hdr_histogram* latency_histogram;
    hdr_init(1, MAX_LATENCY, 3, &latency_histogram);
    struct hdr_histogram* u_latency_histogram;
    hdr_init(1, MAX_LATENCY, 3, &u_latency_histogram);

    if (cfg.hf_phase_count) {
        hf_wait_for_threads_ready(threads, cfg.threads);
        hf_sample_intervals(threads, cfg.threads);
    }

    for (uint64_t i = 0; i < cfg.threads; i++) {
        thread *t = &threads[i];
        pthread_join(t->thread, NULL);
    }

    uint64_t runtime_us = time_us() - start;

    for (uint64_t i = 0; i < cfg.threads; i++) {
        thread *t = &threads[i];
        complete += t->complete;
        bytes    += t->bytes;

        errors.connect += t->errors.connect;
        errors.read    += t->errors.read;
        errors.write   += t->errors.write;
        errors.timeout += t->errors.timeout;
        errors.status  += t->errors.status;

        hdr_add(latency_histogram, t->latency_histogram);
        hdr_add(u_latency_histogram, t->u_latency_histogram);
    }

    long double runtime_s   = runtime_us / 1000000.0;
    long double req_per_s   = complete   / runtime_s;
    long double bytes_per_s = bytes      / runtime_s;

    stats *latency_stats = stats_alloc(10);
    latency_stats->min = hdr_min(latency_histogram);
    latency_stats->max = hdr_max(latency_histogram);
    latency_stats->histogram = latency_histogram;

    print_stats_header();
    print_stats("Latency", latency_stats, format_time_us);
    print_stats("Req/Sec", statistics.requests, format_metric);
//    if (cfg.latency) print_stats_latency(latency_stats);

    if (cfg.latency) {
        print_hdr_latency(latency_histogram,
                "Recorded Latency");
        printf("----------------------------------------------------------\n");
    }

    if (cfg.u_latency) {
        printf("\n");
        print_hdr_latency(u_latency_histogram,
                "Uncorrected Latency (measured without taking delayed starts into account)");
        printf("----------------------------------------------------------\n");
    }

    char *runtime_msg = format_time_us(runtime_us);

    printf("  %"PRIu64" requests in %s, %sB read\n",
            complete, runtime_msg, format_binary(bytes));
    if (errors.connect || errors.read || errors.write || errors.timeout) {
        printf("  Socket errors: connect %d, read %d, write %d, timeout %d\n",
               errors.connect, errors.read, errors.write, errors.timeout);
    }

    if (errors.status) {
        printf("  Non-2xx or 3xx responses: %d\n", errors.status);
    }

    printf("Requests/sec: %9.2Lf\n", req_per_s);
    printf("Transfer/sec: %10sB\n", format_binary(bytes_per_s));

    if (script_has_done(L)) {
        script_summary(L, runtime_us, complete, bytes);
        script_errors(L, &errors);
        script_done(L, latency_stats, statistics.requests);
    }

    return 0;
}

void *thread_main(void *arg) {
    thread *thread = arg;
    aeEventLoop *loop = thread->loop;

    thread->cs = zcalloc(thread->connections * sizeof(connection));
    tinymt64_init(&thread->rand, time_us());
    hdr_init(1, MAX_LATENCY, 3, &thread->latency_histogram);
    hdr_init(1, MAX_LATENCY, 3, &thread->u_latency_histogram);
    pthread_mutex_init(&thread->interval_mutex, NULL);
    hdr_init(1, MAX_LATENCY, 3, &thread->interval_latency_histogram);
    hdr_init(1, MAX_LATENCY, 3, &thread->interval_u_latency_histogram);
    thread->hf_phase_index = -1;
    thread->hf_ready = 1;

    char *request = NULL;
    size_t length = 0;

    if (!cfg.dynamic) {
        script_request(thread->L, &request, &length);
    }

    double throughput = (thread->throughput / 1000000.0) / thread->connections;

    connection *c = thread->cs;

    for (uint64_t i = 0; i < thread->connections; i++, c++) {
        c->thread     = thread;
        c->ssl        = cfg.ctx ? SSL_new(cfg.ctx) : NULL;
        c->request    = request;
        c->length     = length;
        c->throughput = throughput;
        c->catch_up_throughput = throughput * 2;
        c->complete   = 0;
        c->caught_up  = true;
        // Stagger connects 5 msec apart within thread:
        aeCreateTimeEvent(loop, i * 5, delayed_initial_connect, c, NULL);
    }

    if (cfg.hf_phase_count) {
        hf_update_phase(loop, 0, thread);
        aeCreateTimeEvent(loop, HF_PHASE_CHECK_INTERVAL_MS, hf_update_phase, thread, NULL);
    }

    uint64_t calibrate_delay = CALIBRATE_DELAY_MS + (thread->connections * 5);
    uint64_t timeout_delay = TIMEOUT_INTERVAL_MS + (thread->connections * 5);

    aeCreateTimeEvent(loop, calibrate_delay, calibrate, thread, NULL);
    aeCreateTimeEvent(loop, timeout_delay, check_timeouts, thread, NULL);

    thread->start = time_us();
    aeMain(loop);

    aeDeleteEventLoop(loop);
    zfree(thread->cs);

    return NULL;
}

static int connect_socket(thread *thread, connection *c) {
    struct addrinfo *addr = thread->addr;
    struct aeEventLoop *loop = thread->loop;
    int fd, flags;

    fd = socket(addr->ai_family, addr->ai_socktype, addr->ai_protocol);

    flags = fcntl(fd, F_GETFL, 0);
    fcntl(fd, F_SETFL, flags | O_NONBLOCK);

    if (connect(fd, addr->ai_addr, addr->ai_addrlen) == -1) {
        if (errno != EINPROGRESS) goto error;
    }

    flags = 1;
    setsockopt(fd, IPPROTO_TCP, TCP_NODELAY, &flags, sizeof(flags));

    c->latest_connect = time_us();

    flags = AE_READABLE | AE_WRITABLE;
    if (aeCreateFileEvent(loop, fd, flags, socket_connected, c) == AE_OK) {
        c->parser.data = c;
        c->fd = fd;
        return fd;
    }

  error:
    hf_record_error(thread, HF_ERROR_CONNECT);
    close(fd);
    return -1;
}

static int reconnect_socket(thread *thread, connection *c) {
    aeDeleteFileEvent(thread->loop, c->fd, AE_WRITABLE | AE_READABLE);
    sock.close(c);
    close(c->fd);
    return connect_socket(thread, c);
}

static int delayed_initial_connect(aeEventLoop *loop, long long id, void *data) {
    connection* c = data;
    c->thread_start = time_us();
    connect_socket(c->thread, c);
    return AE_NOMORE;
}

static int calibrate(aeEventLoop *loop, long long id, void *data) {
    thread *thread = data;

    long double mean = hdr_mean(thread->latency_histogram);
    long double latency = hdr_value_at_percentile(
            thread->latency_histogram, 90.0) / 1000.0L;
    long double interval = MAX(latency * 2, 10);

    if (mean == 0) return CALIBRATE_DELAY_MS;

    thread->mean     = (uint64_t) mean;
    hdr_reset(thread->latency_histogram);
    hdr_reset(thread->u_latency_histogram);

    thread->start    = time_us();
    thread->interval = interval;
    thread->requests = 0;

    printf("  Thread calibration: mean lat.: %.3fms, rate sampling interval: %dms\n",
            (thread->mean)/1000.0,
            thread->interval);

    aeCreateTimeEvent(loop, thread->interval, sample_rate, thread, NULL);

    return AE_NOMORE;
}

static int check_timeouts(aeEventLoop *loop, long long id, void *data) {
    thread *thread = data;
    connection *c  = thread->cs;
    uint64_t now   = time_us();

    uint64_t maxAge = now - (cfg.timeout * 1000);

    for (uint64_t i = 0; i < thread->connections; i++, c++) {
        if (maxAge > c->start) {
            hf_record_error(thread, HF_ERROR_TIMEOUT);
        }
    }

    if (stop || now >= thread->stop_at) {
        aeStop(loop);
    }

    return TIMEOUT_INTERVAL_MS;
}

static int sample_rate(aeEventLoop *loop, long long id, void *data) {
    thread *thread = data;

    uint64_t elapsed_ms = (time_us() - thread->start) / 1000;
    uint64_t requests = (thread->requests / (double) elapsed_ms) * 1000;

    pthread_mutex_lock(&statistics.mutex);
    stats_record(statistics.requests, requests);
    pthread_mutex_unlock(&statistics.mutex);

    thread->requests = 0;
    thread->start    = time_us();

    return thread->interval;
}

static int header_field(http_parser *parser, const char *at, size_t len) {
    connection *c = parser->data;
    if (c->state == VALUE) {
        *c->headers.cursor++ = '\0';
        c->state = FIELD;
    }
    buffer_append(&c->headers, at, len);
    return 0;
}

static int header_value(http_parser *parser, const char *at, size_t len) {
    connection *c = parser->data;
    if (c->state == FIELD) {
        *c->headers.cursor++ = '\0';
        c->state = VALUE;
    }
    buffer_append(&c->headers, at, len);
    return 0;
}

static int response_body(http_parser *parser, const char *at, size_t len) {
    connection *c = parser->data;
    buffer_append(&c->body, at, len);
    return 0;
}

static uint64_t usec_to_next_send(connection *c) {
    uint64_t now = time_us();

    uint64_t next_start_time = c->thread_start + (c->complete / c->throughput);

    bool send_now = true;

    if (next_start_time > now) {
        // We are on pace. Indicate caught_up and don't send now.
        c->caught_up = true;
        send_now = false;
    } else {
        // We are behind
        if (c->caught_up) {
            // This is the first fall-behind since we were last caught up
            c->caught_up = false;
            c->catch_up_start_time = now;
            c->complete_at_catch_up_start = c->complete;
        }

        // Figure out if it's time to send, per catch up throughput:
        uint64_t complete_since_catch_up_start =
                c->complete - c->complete_at_catch_up_start;

        next_start_time = c->catch_up_start_time +
                (complete_since_catch_up_start / c->catch_up_throughput);

        if (next_start_time > now) {
            // Not yet time to send, even at catch-up throughout:
            send_now = false;
        }
    }

    if (send_now) {
        c->latest_should_send_time = now;
        c->latest_expected_start = next_start_time;
    }

    return send_now ? 0 : (next_start_time - now);
}

static int delay_request(aeEventLoop *loop, long long id, void *data) {
    connection* c = data;
    uint64_t time_usec_to_wait = usec_to_next_send(c);
    if (time_usec_to_wait) {
        return round((time_usec_to_wait / 1000.0L) + 0.5); /* don't send, wait */
    }
    aeCreateFileEvent(c->thread->loop, c->fd, AE_WRITABLE, socket_writeable, c);
    return AE_NOMORE;
}

static int response_complete(http_parser *parser) {
    connection *c = parser->data;
    thread *thread = c->thread;
    uint64_t now = time_us();
    int status = parser->status_code;

    thread->complete++;
    thread->requests++;
    hf_record_interval_complete(thread);

    if (status > 399) {
        hf_record_error(thread, HF_ERROR_STATUS);
    }

    if (c->headers.buffer) {
        *c->headers.cursor++ = '\0';
        script_response(thread->L, status, &c->headers, &c->body);
        c->state = FIELD;
    }

    if (now >= thread->stop_at) {
        aeStop(thread->loop);
        goto done;
    }

    // Count all responses (including pipelined ones:)
    c->complete++;

    // Note that expected start time is computed based on the completed
    // response count seen at the beginning of the last request batch sent.
    // A single request batch send may contain multiple requests, and
    // result in multiple responses. If we incorrectly calculated expect
    // start time based on the completion count of these individual pipelined
    // requests we can easily end up "gifting" them time and seeing
    // negative latencies.
    uint64_t expected_latency_start = c->thread_start +
            (c->complete_at_last_batch_start / c->throughput);

    int64_t expected_latency_timing = now - expected_latency_start;

    if (expected_latency_timing < 0) {
        printf("\n\n ---------- \n\n");
        printf("We are about to crash and die (recoridng a negative #)");
        printf("This wil never ever ever happen...");
        printf("But when it does. The following information will help in debugging");
        printf("response_complete:\n");
        printf("  expected_latency_timing = %lld\n", expected_latency_timing);
        printf("  now = %lld\n", now);
        printf("  expected_latency_start = %lld\n", expected_latency_start);
        printf("  c->thread_start = %lld\n", c->thread_start);
        printf("  c->complete = %lld\n", c->complete);
        printf("  throughput = %g\n", c->throughput);
        printf("  latest_should_send_time = %lld\n", c->latest_should_send_time);
        printf("  latest_expected_start = %lld\n", c->latest_expected_start);
        printf("  latest_connect = %lld\n", c->latest_connect);
        printf("  latest_write = %lld\n", c->latest_write);

        expected_latency_start = c->thread_start +
                ((c->complete ) / c->throughput);
        printf("  next expected_latency_start = %lld\n", expected_latency_start);
    }

    c->latest_should_send_time = 0;
    c->latest_expected_start = 0;

    if (--c->pending == 0) {
        c->has_pending = false;
        aeCreateFileEvent(thread->loop, c->fd, AE_WRITABLE, socket_writeable, c);
    }

    // Record if needed, either last in batch or all, depending in cfg:
    if (cfg.record_all_responses || !c->has_pending) {
        hdr_record_value(thread->latency_histogram, expected_latency_timing);

        uint64_t actual_latency_timing = now - c->actual_latency_start;
        hdr_record_value(thread->u_latency_histogram, actual_latency_timing);
        hf_record_interval_latency(thread, expected_latency_timing, actual_latency_timing);
    }


    if (!http_should_keep_alive(parser)) {
        reconnect_socket(thread, c);
        goto done;
    }

    http_parser_init(parser, HTTP_RESPONSE);

  done:
    return 0;
}

static void socket_connected(aeEventLoop *loop, int fd, void *data, int mask) {
    connection *c = data;

    switch (sock.connect(c, cfg.host)) {
        case OK:    break;
        case ERROR: goto error;
        case RETRY: return;
    }

    http_parser_init(&c->parser, HTTP_RESPONSE);
    c->written = 0;

    aeCreateFileEvent(c->thread->loop, fd, AE_READABLE, socket_readable, c);

    aeCreateFileEvent(c->thread->loop, fd, AE_WRITABLE, socket_writeable, c);

    return;

  error:
    hf_record_error(c->thread, HF_ERROR_CONNECT);
    reconnect_socket(c->thread, c);

}

static void socket_writeable(aeEventLoop *loop, int fd, void *data, int mask) {
    connection *c = data;
    thread *thread = c->thread;

    if (!c->written) {
        uint64_t time_usec_to_wait = usec_to_next_send(c);
        if (time_usec_to_wait) {
            int msec_to_wait = round((time_usec_to_wait / 1000.0L) + 0.5);

            // Not yet time to send. Delay:
            aeDeleteFileEvent(loop, fd, AE_WRITABLE);
            aeCreateTimeEvent(
                    thread->loop, msec_to_wait, delay_request, c, NULL);
            return;
        }
        c->latest_write = time_us();
    }

    if (!c->written && cfg.dynamic) {
        script_request(thread->L, &c->request, &c->length);
    }

    char  *buf = c->request + c->written;
    size_t len = c->length  - c->written;
    size_t n;

    if (!c->written) {
        c->start = time_us();
        if (!c->has_pending) {
            c->actual_latency_start = c->start;
            c->complete_at_last_batch_start = c->complete;
            c->has_pending = true;
        }
        c->pending = cfg.pipeline;
    }

    switch (sock.write(c, buf, len, &n)) {
        case OK:    break;
        case ERROR: goto error;
        case RETRY: return;
    }

    c->written += n;
    if (c->written == c->length) {
        c->written = 0;
        aeDeleteFileEvent(loop, fd, AE_WRITABLE);
    }

    return;

  error:
    hf_record_error(thread, HF_ERROR_WRITE);
    reconnect_socket(thread, c);
}


static void socket_readable(aeEventLoop *loop, int fd, void *data, int mask) {
    connection *c = data;
    size_t n;

    do {
        switch (sock.read(c, &n)) {
            case OK:    break;
            case ERROR: goto error;
            case RETRY: return;
        }

        if (http_parser_execute(&c->parser, &parser_settings, c->buf, n) != n) goto error;
        c->thread->bytes += n;
        hf_record_interval_bytes(c->thread, n);
    } while (n == RECVBUF && sock.readable(c) > 0);

    return;

  error:
    hf_record_error(c->thread, HF_ERROR_READ);
    reconnect_socket(c->thread, c);
}

static uint64_t time_us() {
    struct timeval t;
    gettimeofday(&t, NULL);
    return (t.tv_sec * 1000000) + t.tv_usec;
}

static int hf_phase_for_elapsed(uint64_t elapsed_us) {
    for (uint64_t i = 0; i < cfg.hf_phase_count; i++) {
        if (elapsed_us < cfg.hf_phases[i].end_us) {
            return (int)i;
        }
    }
    return cfg.hf_phase_count ? (int)(cfg.hf_phase_count - 1) : -1;
}

static uint64_t hf_next_interval_end(uint64_t elapsed_us) {
    int phase_idx = hf_phase_for_elapsed(elapsed_us);
    if (phase_idx < 0) return cfg.hf_total_duration_us;

    hf_phase *phase = &cfg.hf_phases[phase_idx];
    uint64_t next = phase->end_us;
    if (cfg.hf_sample_interval_us > 0) {
        uint64_t since_phase_start = elapsed_us - phase->start_us;
        uint64_t bins_elapsed = since_phase_start / cfg.hf_sample_interval_us;
        uint64_t candidate = phase->start_us +
                ((bins_elapsed + 1) * cfg.hf_sample_interval_us);
        next = MIN(next, candidate);
    }
    return next;
}

static void hf_snapshot_interval(thread *threads,
                                 uint64_t thread_count,
                                 uint64_t phase_idx,
                                 uint64_t bin_idx,
                                 uint64_t start_us,
                                 uint64_t end_us) {
    struct hdr_histogram *latency_histogram;
    struct hdr_histogram *u_latency_histogram;
    hdr_init(1, MAX_LATENCY, 3, &latency_histogram);
    hdr_init(1, MAX_LATENCY, 3, &u_latency_histogram);

    uint64_t complete = 0;
    uint64_t bytes = 0;
    errors interval_errors = { 0 };

    for (uint64_t i = 0; i < thread_count; i++) {
        thread *t = &threads[i];
        pthread_mutex_lock(&t->interval_mutex);
        complete += t->interval_complete;
        bytes += t->interval_bytes;
        interval_errors.connect += t->interval_errors.connect;
        interval_errors.read += t->interval_errors.read;
        interval_errors.write += t->interval_errors.write;
        interval_errors.timeout += t->interval_errors.timeout;
        interval_errors.status += t->interval_errors.status;
        hdr_add(latency_histogram, t->interval_latency_histogram);
        hdr_add(u_latency_histogram, t->interval_u_latency_histogram);
        t->interval_complete = 0;
        t->interval_bytes = 0;
        t->interval_errors = (errors){ 0 };
        hdr_reset(t->interval_latency_histogram);
        hdr_reset(t->interval_u_latency_histogram);
        pthread_mutex_unlock(&t->interval_mutex);
    }

    hf_phase *phase = &cfg.hf_phases[phase_idx];
    long double duration_s = (end_us > start_us) ?
            ((long double)(end_us - start_us) / 1000000.0L) : 0.0L;
    long double start_s = (long double)start_us / 1000000.0L;
    long double end_s = (long double)end_us / 1000000.0L;
    long double req_per_s = duration_s > 0.0L ? complete / duration_s : 0.0L;
    long double bytes_per_s = duration_s > 0.0L ? bytes / duration_s : 0.0L;
    uint64_t socket_errors = interval_errors.connect + interval_errors.read +
            interval_errors.write + interval_errors.timeout;
    bool has_latency = latency_histogram->total_count > 0;

    printf("HF_INTERVAL phase=%s bin=%"PRIu64" measured=%d "
           "start_s=%.6Lf end_s=%.6Lf duration_s=%.6Lf "
           "target_rps=%"PRIu64" requests=%"PRIu64" "
           "requests_per_sec=%.2Lf bytes=%"PRIu64" bytes_per_sec=%.2Lf "
           "p50_us=%"PRId64" p75_us=%"PRId64" p90_us=%"PRId64" "
           "p95_us=%"PRId64" p99_us=%"PRId64" p999_us=%"PRId64" "
           "p9999_us=%"PRId64" max_us=%"PRId64" socket_errors=%"PRIu64" "
           "status_errors=%"PRIu32"\n",
           phase->name,
           bin_idx,
           phase->measured ? 1 : 0,
           start_s,
           end_s,
           duration_s,
           phase->rate,
           complete,
           req_per_s,
           bytes,
           bytes_per_s,
           has_latency ? hdr_value_at_percentile(latency_histogram, 50.0) : 0,
           has_latency ? hdr_value_at_percentile(latency_histogram, 75.0) : 0,
           has_latency ? hdr_value_at_percentile(latency_histogram, 90.0) : 0,
           has_latency ? hdr_value_at_percentile(latency_histogram, 95.0) : 0,
           has_latency ? hdr_value_at_percentile(latency_histogram, 99.0) : 0,
           has_latency ? hdr_value_at_percentile(latency_histogram, 99.9) : 0,
           has_latency ? hdr_value_at_percentile(latency_histogram, 99.99) : 0,
           has_latency ? hdr_value_at_percentile(latency_histogram, 100.0) : 0,
           socket_errors,
           interval_errors.status);
    fflush(stdout);

    free(latency_histogram);
    free(u_latency_histogram);
}

static void hf_sample_intervals(thread *threads, uint64_t thread_count) {
    uint64_t phase_bins[HF_MAX_PHASES] = { 0 };
    uint64_t start = cfg.hf_run_start_us;
    uint64_t last_elapsed = 0;

    while (!stop && last_elapsed < cfg.hf_total_duration_us) {
        uint64_t next_elapsed = hf_next_interval_end(last_elapsed);
        if (next_elapsed <= last_elapsed) {
            next_elapsed = cfg.hf_total_duration_us;
        }
        uint64_t target = start + next_elapsed;
        while (!stop) {
            uint64_t now = time_us();
            if (now >= target) break;
            uint64_t remaining = target - now;
            usleep(MIN(remaining, 100000));
        }

        uint64_t now = time_us();
        uint64_t elapsed = now > start ? now - start : 0;
        elapsed = MIN(elapsed, cfg.hf_total_duration_us);
        if (elapsed <= last_elapsed) continue;

        int phase_idx = hf_phase_for_elapsed(last_elapsed);
        if (phase_idx < 0) break;
        hf_snapshot_interval(
                threads,
                thread_count,
                (uint64_t)phase_idx,
                phase_bins[phase_idx]++,
                last_elapsed,
                elapsed);
        last_elapsed = elapsed;
    }
}

static int hf_update_phase(aeEventLoop *loop, long long id, void *data) {
    thread *thread = data;
    uint64_t now = time_us();
    uint64_t elapsed = now > cfg.hf_run_start_us ? now - cfg.hf_run_start_us : 0;
    int phase_idx = hf_phase_for_elapsed(elapsed);
    if (phase_idx < 0 || phase_idx == thread->hf_phase_index) {
        return HF_PHASE_CHECK_INTERVAL_MS;
    }

    hf_phase *phase = &cfg.hf_phases[phase_idx];
    double thread_throughput = (double)phase->rate / cfg.threads;
    double connection_throughput =
            (thread_throughput / 1000000.0) / thread->connections;
    thread->throughput = thread_throughput;
    thread->hf_phase_index = phase_idx;

    connection *c = thread->cs;
    for (uint64_t i = 0; i < thread->connections; i++, c++) {
        c->throughput = connection_throughput;
        c->catch_up_throughput = connection_throughput * 2;
        c->complete = 0;
        c->complete_at_last_batch_start = 0;
        c->complete_at_catch_up_start = 0;
        c->catch_up_start_time = now;
        c->thread_start = now;
        c->caught_up = true;
        c->latest_should_send_time = 0;
        c->latest_expected_start = 0;
    }

    return HF_PHASE_CHECK_INTERVAL_MS;
}

static void hf_wait_for_threads_ready(thread *threads, uint64_t thread_count) {
    while (!stop) {
        bool ready = true;
        for (uint64_t i = 0; i < thread_count; i++) {
            if (!threads[i].hf_ready) {
                ready = false;
                break;
            }
        }
        if (ready) return;
        usleep(1000);
    }
}

static void hf_record_error(thread *thread, hf_error_kind kind) {
    pthread_mutex_lock(&thread->interval_mutex);
    switch (kind) {
        case HF_ERROR_CONNECT:
            thread->errors.connect++;
            thread->interval_errors.connect++;
            break;
        case HF_ERROR_READ:
            thread->errors.read++;
            thread->interval_errors.read++;
            break;
        case HF_ERROR_WRITE:
            thread->errors.write++;
            thread->interval_errors.write++;
            break;
        case HF_ERROR_TIMEOUT:
            thread->errors.timeout++;
            thread->interval_errors.timeout++;
            break;
        case HF_ERROR_STATUS:
            thread->errors.status++;
            thread->interval_errors.status++;
            break;
    }
    pthread_mutex_unlock(&thread->interval_mutex);
}

static void hf_record_interval_complete(thread *thread) {
    pthread_mutex_lock(&thread->interval_mutex);
    thread->interval_complete++;
    pthread_mutex_unlock(&thread->interval_mutex);
}

static void hf_record_interval_latency(thread *thread,
                                       int64_t expected_latency_timing,
                                       uint64_t actual_latency_timing) {
    if (expected_latency_timing < 0) return;
    pthread_mutex_lock(&thread->interval_mutex);
    hdr_record_value(thread->interval_latency_histogram, expected_latency_timing);
    hdr_record_value(thread->interval_u_latency_histogram, actual_latency_timing);
    pthread_mutex_unlock(&thread->interval_mutex);
}

static void hf_record_interval_bytes(thread *thread, size_t bytes) {
    pthread_mutex_lock(&thread->interval_mutex);
    thread->interval_bytes += bytes;
    pthread_mutex_unlock(&thread->interval_mutex);
}

static int hf_parse_phase(struct config *cfg, char *value) {
    if (cfg->hf_phase_count >= HF_MAX_PHASES) {
        fprintf(stderr, "too many --hf-phase entries (max %d)\n", HF_MAX_PHASES);
        return -1;
    }

    char *copy = strdup(value);
    if (!copy) return -1;

    char *name = strtok(copy, ":");
    char *duration = strtok(NULL, ":");
    char *rate = strtok(NULL, ":");
    char *measured = strtok(NULL, ":");
    char *extra = strtok(NULL, ":");

    if (!name || !duration || !rate || !measured || extra || !strlen(name)) {
        fprintf(stderr, "invalid --hf-phase '%s'; expected NAME:DURATION:RPS:MEASURED\n", value);
        free(copy);
        return -1;
    }

    uint64_t duration_s = 0;
    uint64_t rate_rps = 0;
    if (scan_time(duration, &duration_s) || duration_s == 0 ||
            scan_metric(rate, &rate_rps) || rate_rps == 0) {
        fprintf(stderr, "invalid --hf-phase '%s'; duration and RPS must be > 0\n", value);
        free(copy);
        return -1;
    }

    bool is_measured;
    if (!strcmp(measured, "1") || !strcmp(measured, "true")) {
        is_measured = true;
    } else if (!strcmp(measured, "0") || !strcmp(measured, "false")) {
        is_measured = false;
    } else {
        fprintf(stderr, "invalid --hf-phase '%s'; MEASURED must be 0/1\n", value);
        free(copy);
        return -1;
    }

    hf_phase *phase = &cfg->hf_phases[cfg->hf_phase_count++];
    snprintf(phase->name, sizeof(phase->name), "%s", name);
    phase->duration_us = duration_s * 1000000;
    phase->rate = rate_rps;
    phase->measured = is_measured;

    free(copy);
    return 0;
}

static void hf_prepare_phases(struct config *cfg) {
    uint64_t cursor = 0;
    for (uint64_t i = 0; i < cfg->hf_phase_count; i++) {
        cfg->hf_phases[i].start_us = cursor;
        cursor += cfg->hf_phases[i].duration_us;
        cfg->hf_phases[i].end_us = cursor;
    }
    cfg->hf_total_duration_us = cursor;
    cfg->duration = cursor / 1000000;
    cfg->rate = cfg->hf_phases[0].rate;
}

static char *copy_url_part(char *url, struct http_parser_url *parts, enum http_parser_url_fields field) {
    char *part = NULL;

    if (parts->field_set & (1 << field)) {
        uint16_t off = parts->field_data[field].off;
        uint16_t len = parts->field_data[field].len;
        part = zcalloc(len + 1 * sizeof(char));
        memcpy(part, &url[off], len);
    }

    return part;
}

static struct option longopts[] = {
    { "connections",    required_argument, NULL, 'c' },
    { "duration",       required_argument, NULL, 'd' },
    { "threads",        required_argument, NULL, 't' },
    { "script",         required_argument, NULL, 's' },
    { "header",         required_argument, NULL, 'H' },
    { "latency",        no_argument,       NULL, 'L' },
    { "u_latency",      no_argument,       NULL, 'U' },
    { "batch_latency",  no_argument,       NULL, 'B' },
    { "timeout",        required_argument, NULL, 'T' },
    { "help",           no_argument,       NULL, 'h' },
    { "version",        no_argument,       NULL, 'v' },
    { "rate",           required_argument, NULL, 'R' },
    { "hf-phase",       required_argument, NULL, OPT_HF_PHASE },
    { "hf-sample-interval", required_argument, NULL, OPT_HF_SAMPLE_INTERVAL },
    { NULL,             0,                 NULL,  0  }
};

static int parse_args(struct config *cfg, char **url, struct http_parser_url *parts, char **headers, int argc, char **argv) {
    int c;
    char **header = headers;

    memset(cfg, 0, sizeof(struct config));
    cfg->threads     = 2;
    cfg->connections = 10;
    cfg->duration    = 10;
    cfg->timeout     = SOCKET_TIMEOUT_MS;
    cfg->rate        = 0;
    cfg->record_all_responses = true;

    while ((c = getopt_long(argc, argv, "t:c:d:s:H:T:R:LUBrv?", longopts, NULL)) != -1) {
        switch (c) {
            case 't':
                if (scan_metric(optarg, &cfg->threads)) return -1;
                break;
            case 'c':
                if (scan_metric(optarg, &cfg->connections)) return -1;
                break;
            case 'd':
                if (scan_time(optarg, &cfg->duration)) return -1;
                break;
            case 's':
                cfg->script = optarg;
                break;
            case 'H':
                *header++ = optarg;
                break;
            case 'L':
                cfg->latency = true;
                break;
            case 'B':
                cfg->record_all_responses = false;
                break;
            case 'U':
                cfg->latency = true;
                cfg->u_latency = true;
                break;
            case 'T':
                if (scan_time(optarg, &cfg->timeout)) return -1;
                cfg->timeout *= 1000;
                break;
            case 'R':
                if (scan_metric(optarg, &cfg->rate)) return -1;
                break;
            case OPT_HF_PHASE:
                if (hf_parse_phase(cfg, optarg)) return -1;
                break;
            case OPT_HF_SAMPLE_INTERVAL: {
                uint64_t seconds = 0;
                if (scan_time(optarg, &seconds)) return -1;
                cfg->hf_sample_interval_us = seconds * 1000000;
                break;
            }
            case 'v':
                printf("wrk %s [%s] ", VERSION, aeGetApiName());
                printf("Copyright (C) 2012 Will Glozer\n");
                break;
            case 'h':
            case '?':
            case ':':
            default:
                return -1;
        }
    }

    if (optind == argc || !cfg->threads || !cfg->duration) return -1;

    if (!script_parse_url(argv[optind], parts)) {
        fprintf(stderr, "invalid URL: %s\n", argv[optind]);
        return -1;
    }

    if (cfg->hf_phase_count) {
        hf_prepare_phases(cfg);
    }

    if (!cfg->connections || cfg->connections < cfg->threads) {
        fprintf(stderr, "number of connections must be >= threads\n");
        return -1;
    }

    if (cfg->rate == 0) {
        fprintf(stderr,
                "Throughput MUST be specified with the --rate or -R option\n");
        return -1;
    }

    *url    = argv[optind];
    *header = NULL;

    return 0;
}

static void print_stats_header() {
    printf("  Thread Stats%6s%11s%8s%12s\n", "Avg", "Stdev", "Max", "+/- Stdev");
}

static void print_units(long double n, char *(*fmt)(long double), int width) {
    char *msg = fmt(n);
    int len = strlen(msg), pad = 2;

    if (isalpha(msg[len-1])) pad--;
    if (isalpha(msg[len-2])) pad--;
    width -= pad;

    printf("%*.*s%.*s", width, width, msg, pad, "  ");

    free(msg);
}

static void print_stats(char *name, stats *stats, char *(*fmt)(long double)) {
    uint64_t max = stats->max;
    long double mean  = stats_summarize(stats);
    long double stdev = stats_stdev(stats, mean);

    printf("    %-10s", name);
    print_units(mean,  fmt, 8);
    print_units(stdev, fmt, 10);
    print_units(max,   fmt, 9);
    printf("%8.2Lf%%\n", stats_within_stdev(stats, mean, stdev, 1));
}

static void print_hdr_latency(struct hdr_histogram* histogram, const char* description) {
    long double percentiles[] = { 50.0, 75.0, 90.0, 99.0, 99.9, 99.99, 99.999, 100.0};
    printf("  Latency Distribution (HdrHistogram - %s)\n", description);
    for (size_t i = 0; i < sizeof(percentiles) / sizeof(long double); i++) {
        long double p = percentiles[i];
        int64_t n = hdr_value_at_percentile(histogram, p);
        printf("%7.3Lf%%", p);
        print_units(n, format_time_us, 10);
        printf("\n");
    }
    printf("\n%s\n", "  Detailed Percentile spectrum:");
    hdr_percentiles_print(histogram, stdout, 5, 1000.0, CLASSIC);
}

static void print_stats_latency(stats *stats) {
    long double percentiles[] = { 50.0, 75.0, 90.0, 99.0, 99.9, 99.99, 99.999, 100.0 };
    printf("  Latency Distribution\n");
    for (size_t i = 0; i < sizeof(percentiles) / sizeof(long double); i++) {
        long double p = percentiles[i];
        uint64_t n = stats_percentile(stats, p);
        printf("%7.3Lf%%", p);
        print_units(n, format_time_us, 10);
        printf("\n");
    }
}
