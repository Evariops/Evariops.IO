// The load of compare.py's scenarios at a given rate: rate <port> <path> <connections> <threads> <seconds> <requests per second> [<connections beside> <path beside>]
//
// Each request has its time, whatever became of those before it, and its answer is timed from there: a server that stops for a moment makes all those of that moment wait, where a client that waits for one answer before it asks
// again would count one. Beside them, on a thread of their own, other connections may take a large answer after the other, as fast as they come.
//
// Prints the answers, the seconds it took, in microseconds the median, the 99th and the 99.9th percentile, and the mean of the connection that waited most, then the megabytes per second that the others took.
#define _GNU_SOURCE
#include <arpa/inet.h>
#include <errno.h>
#include <fcntl.h>
#include <netinet/tcp.h>
#include <pthread.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <sys/epoll.h>
#include <sys/prctl.h>
#include <sys/socket.h>
#include <time.h>
#include <unistd.h>

enum { SAMPLES = 1 << 23 };

struct connection {
    int fd, busy;
    long received, next; // of the answer under way; the request it is for, or the next one, in the order of its thread
    double waited;
    long answers;
};

struct worker {
    pthread_t thread;
    int first, count;
    long samples;
    float *times;
    double worst; // the mean of the connection that waited most
};

static int port, seconds, threads, beside;
static double rate, start; // requests per microsecond; set between two barriers
static const char *path, *path_beside;
static char asked[512], asked_beside[512];
static int asks, asks_beside;
static long expected, expected_beside; // the bytes of an answer, its head included: all are alike
static pthread_barrier_t together;
static double taken; // bytes, by those beside

static void fail(const char *what)
{
    perror(what);
    exit(1);
}

static double now(void)
{
    struct timespec t;
    clock_gettime(CLOCK_MONOTONIC, &t);
    return t.tv_sec * 1e6 + t.tv_nsec / 1e3;
}

static void ask(int fd, const char *what, int length)
{
    if (send(fd, what, length, MSG_NOSIGNAL) != length) // one at a time: there is room
        fail("send");
}

// A connection that had one answer, whose length it tells
static int join(const char *what, int length, long *whole)
{
    int fd = socket(AF_INET, SOCK_STREAM, 0), on = 1, got = 0;
    struct sockaddr_in server = { .sin_family = AF_INET, .sin_port = htons(port), .sin_addr.s_addr = htonl(INADDR_LOOPBACK) };
    if (fd < 0 || connect(fd, (struct sockaddr *)&server, sizeof server))
        fail("connect");
    setsockopt(fd, IPPROTO_TCP, TCP_NODELAY, &on, sizeof on);
    ask(fd, what, length);
    char head[4096], *size;
    while (got < 4 || memcmp(head + got - 4, "\r\n\r\n", 4))
        if (got == sizeof head - 1 || recv(fd, head + got++, 1, 0) != 1)
            fail("recv");
    head[got] = 0;
    if (strncmp(head, "HTTP/1.1 200", 12) || !(size = strcasestr(head, "\r\nContent-Length:"))) {
        fputs(head, stderr);
        exit(1);
    }

    static __thread char buffer[1 << 16];
    long left = atol(size + 17);
    *whole = got + left;
    while (left > 0) {
        ssize_t n = recv(fd, buffer, left < (long)sizeof buffer ? left : (long)sizeof buffer, 0);
        if (n <= 0)
            fail("recv");
        left -= n;
    }

    fcntl(fd, F_SETFL, O_NONBLOCK);
    return fd;
}

static ssize_t take(int fd, char *buffer, size_t length)
{
    ssize_t n = recv(fd, buffer, length, 0);
    if (n == 0 || (n < 0 && errno != EAGAIN))
        fail("recv");
    return n < 0 ? 0 : n;
}

static void *work(void *argument)
{
    struct worker *w = argument;
    struct connection *all = calloc(w->count, sizeof *all);
    static __thread char buffer[1 << 16];
    prctl(PR_SET_TIMERSLACK, 1000); // a sleep ends a microsecond late, not fifty
    int epoll = epoll_create1(0);
    for (int i = 0; i < w->count; i++) {
        long whole;
        all[i].fd = join(asked, asks, &whole);
        all[i].next = i;
        if (w->first + i == 0)
            expected = whole;
        struct epoll_event e = { .events = EPOLLIN, .data.ptr = &all[i] };
        epoll_ctl(epoll, EPOLL_CTL_ADD, all[i].fd, &e);
    }

    pthread_barrier_wait(&together);
    if (w->first == 0)
        start = now() + 1000;
    pthread_barrier_wait(&together);
    double every = threads / rate, from = start + every * w->first / (threads * (double)w->count); // of this thread, which shares the rate with the others
    long due = 0, last = (long)(seconds * 1e6 / every), answers = 0;
    struct epoll_event events[256];
    while (answers < last) {
        double t = now();
        for (; due < last && from + due * every <= t; due++) {
            struct connection *c = &all[due % w->count];
            if (c->busy)
                continue; // it is asked as the one before it is answered
            c->busy = 1;
            ask(c->fd, asked, asks);
        }

        double wait = due < last ? from + due * every - now() : 100000;
        struct timespec limit = { .tv_nsec = wait > 0 ? (long)(wait * 1000) % 1000000000 : 0 };
        int n = epoll_pwait2(epoll, events, 256, &limit, 0);
        t = now();
        if (t > start + (seconds + 20) * 1e6) {
            fputs("The server does not follow\n", stderr);
            exit(1);
        }

        for (int i = 0; i < n; i++) {
            struct connection *c = events[i].data.ptr;
            for (c->received += take(c->fd, buffer, sizeof buffer); c->busy && c->received >= expected;) {
                double waited = t - (from + c->next * every);
                c->received -= expected;
                c->waited += waited;
                c->answers++;
                answers++;
                if (w->samples < SAMPLES)
                    w->times[w->samples++] = waited;
                c->next += w->count;
                if ((c->busy = c->next < due))
                    ask(c->fd, asked, asks);
            }
        }
    }

    for (int i = 0; i < w->count; i++)
        if (all[i].answers && all[i].waited / all[i].answers > w->worst)
            w->worst = all[i].waited / all[i].answers;
    return 0;
}

static void *take_large_ones(void *unused)
{
    struct connection *all = calloc(beside, sizeof *all);
    static __thread char buffer[1 << 18];
    int epoll = epoll_create1(0);
    for (int i = 0; i < beside; i++) {
        all[i].fd = join(asked_beside, asks_beside, &expected_beside);
        struct epoll_event e = { .events = EPOLLIN, .data.ptr = &all[i] };
        epoll_ctl(epoll, EPOLL_CTL_ADD, all[i].fd, &e);
    }

    pthread_barrier_wait(&together);
    pthread_barrier_wait(&together);
    for (int i = 0; i < beside; i++)
        ask(all[i].fd, asked_beside, asks_beside);
    struct epoll_event events[64];
    for (double end = start + seconds * 1e6; now() < end;) {
        int n = epoll_wait(epoll, events, 64, 50);
        for (int i = 0; i < n; i++) {
            struct connection *c = events[i].data.ptr;
            ssize_t bytes = take(c->fd, buffer, sizeof buffer);
            taken += bytes;
            if ((c->received += bytes) >= expected_beside) {
                c->received -= expected_beside;
                ask(c->fd, asked_beside, asks_beside);
            }
        }
    }

    return unused;
}

static int ascending(const void *a, const void *b)
{
    float x = *(const float *)a, y = *(const float *)b;
    return (x > y) - (x < y);
}

int main(int count, char **arguments)
{
    if (count != 7 && count != 9) {
        fputs("rate <port> <path> <connections> <threads> <seconds> <requests per second> [<connections beside> <path beside>]\n", stderr);
        return 1;
    }

    port = atoi(arguments[1]);
    path = arguments[2];
    int connections = atoi(arguments[3]);
    threads = atoi(arguments[4]);
    seconds = atoi(arguments[5]);
    rate = atof(arguments[6]) / 1e6;
    static const char request[] = "GET %s HTTP/1.1\r\nHost: localhost\r\n\r\n";
    asks = snprintf(asked, sizeof asked, request, path);
    if (count == 9) {
        beside = atoi(arguments[7]);
        path_beside = arguments[8];
        asks_beside = snprintf(asked_beside, sizeof asked_beside, request, path_beside);
    }

    struct worker *workers = calloc(threads, sizeof *workers);
    pthread_t others;
    pthread_barrier_init(&together, 0, threads + (beside > 0));
    for (int i = 0, first = 0; i < threads; first += workers[i++].count) {
        workers[i].first = first;
        workers[i].count = connections / threads + (i < connections % threads);
        workers[i].times = malloc(SAMPLES * sizeof(float));
        pthread_create(&workers[i].thread, 0, work, &workers[i]);
    }

    if (beside)
        pthread_create(&others, 0, take_large_ones, 0);
    long samples = 0;
    double worst = 0;
    float *times = malloc(threads * (size_t)SAMPLES * sizeof(float));
    for (int i = 0; i < threads; i++) {
        pthread_join(workers[i].thread, 0);
        memcpy(times + samples, workers[i].times, workers[i].samples * sizeof(float));
        samples += workers[i].samples;
        worst = workers[i].worst > worst ? workers[i].worst : worst;
    }

    double elapsed = (now() - start) / 1e6;
    if (beside)
        pthread_join(others, 0);
    qsort(times, samples, sizeof(float), ascending);
    printf("%ld %.3f %.1f %.1f %.1f %.1f %.1f\n", samples, elapsed, times[samples / 2], times[samples * 99 / 100], times[(long)(samples * 0.999)], worst, taken / seconds / 1e6);
    return 0;
}
