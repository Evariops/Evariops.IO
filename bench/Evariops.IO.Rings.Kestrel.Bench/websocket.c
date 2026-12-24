// The load of compare.py's WebSocket scenarios: websocket <port> <path> <connections> <threads> <seconds> <echo|room>
//
// echo: each connection sends 64 bytes, and again once it has the answer.
// room: the first connection sends 64 bytes, which the server passes on to all of them, and again once all have it.
//
// Prints the messages received, the seconds it took, and in microseconds the median and the 99th percentile of the time from a
// message to its answer (echo), or to the last connection that gets it (room).
#define _GNU_SOURCE
#include <arpa/inet.h>
#include <errno.h>
#include <fcntl.h>
#include <netinet/tcp.h>
#include <pthread.h>
#include <stdatomic.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <sys/epoll.h>
#include <sys/socket.h>
#include <time.h>
#include <unistd.h>

enum { PAYLOAD = 64, SENT = 6 + PAYLOAD, RECEIVED = 2 + PAYLOAD, SAMPLES = 1 << 22 }; // a client masks what it sends: 4 bytes more

struct connection {
    int fd, received; // of the message under way
    double since;
};

struct worker {
    pthread_t thread;
    int first, count;
    long messages, samples;
    float *times;
};

static const char *path;
static int port, connections, seconds, room;
static unsigned char message[SENT];
static pthread_barrier_t together;
static double end;           // set by the first thread between two barriers
static int speaker;          // the connection that sends to the room
static double spoke;         // when it did
static atomic_int have;      // how many have what it sent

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

static void say(int fd)
{
    if (send(fd, message, SENT, MSG_NOSIGNAL) != SENT) // a message at a time: there is room
        fail("send");
}

static int join(void)
{
    int fd = socket(AF_INET, SOCK_STREAM, 0), on = 1, length = 0;
    struct sockaddr_in server = { .sin_family = AF_INET, .sin_port = htons(port), .sin_addr.s_addr = htonl(INADDR_LOOPBACK) };
    if (fd < 0 || connect(fd, (struct sockaddr *)&server, sizeof server))
        fail("connect");
    setsockopt(fd, IPPROTO_TCP, TCP_NODELAY, &on, sizeof on);
    char head[4096];
    int asked = snprintf(head, sizeof head, "GET %s HTTP/1.1\r\nHost: localhost\r\nUpgrade: websocket\r\nConnection: Upgrade\r\n"
        "Sec-WebSocket-Version: 13\r\nSec-WebSocket-Key: dGhlIHNhbXBsZSBub25jZQ==\r\n\r\n", path);
    if (send(fd, head, asked, MSG_NOSIGNAL) != asked)
        fail("send");
    while (length < 4 || memcmp(head + length - 4, "\r\n\r\n", 4)) // byte by byte: what follows is a message
        if (length == sizeof head - 1 || recv(fd, head + length++, 1, 0) != 1)
            fail("upgrade");
    head[length] = 0;
    if (!strstr(head, " 101 ")) {
        fputs(head, stderr);
        exit(1);
    }
    fcntl(fd, F_SETFL, O_NONBLOCK);
    return fd;
}

static void sample(struct worker *w, double time)
{
    if (w->samples < SAMPLES)
        w->times[w->samples++] = time;
}

static void got_message(struct worker *w, struct connection *c)
{
    double t = now();
    w->messages++;
    if (!room) {
        sample(w, t - c->since);
        c->since = t;
        if (t < end)
            say(c->fd);
    } else if (atomic_fetch_add(&have, 1) + 1 == connections) {
        sample(w, t - spoke);
        atomic_store(&have, 0);
        spoke = now();
        if (t < end)
            say(speaker);
    }
}

static void *work(void *argument)
{
    struct worker *w = argument;
    struct connection *all = calloc(w->count, sizeof *all);
    static __thread char buffer[1 << 16];
    int epoll = epoll_create1(0);
    for (int i = 0; i < w->count; i++) {
        all[i].fd = join();
        struct epoll_event e = { .events = EPOLLIN, .data.ptr = &all[i] };
        epoll_ctl(epoll, EPOLL_CTL_ADD, all[i].fd, &e);
        if (w->first + i == 0)
            speaker = all[i].fd;
    }

    pthread_barrier_wait(&together);
    if (w->first == 0)
        end = now() + seconds * 1e6;
    pthread_barrier_wait(&together);
    for (int i = 0; i < w->count; i++) {
        all[i].since = spoke = now();
        if (!room || w->first + i == 0)
            say(all[i].fd);
    }

    struct epoll_event events[256];
    while (now() < end + 100000) { // the last answers are on their way
        int n = epoll_wait(epoll, events, 256, 50);
        for (int i = 0; i < n; i++) {
            struct connection *c = events[i].data.ptr;
            int bytes = recv(c->fd, buffer, sizeof buffer, 0);
            if (bytes == 0 || (bytes < 0 && errno != EAGAIN))
                fail("recv");
            for (c->received += bytes > 0 ? bytes : 0; c->received >= RECEIVED; c->received -= RECEIVED)
                got_message(w, c);
        }
    }

    return 0;
}

static int ascending(const void *a, const void *b)
{
    float x = *(const float *)a, y = *(const float *)b;
    return (x > y) - (x < y);
}

int main(int count, char **arguments)
{
    if (count != 7) {
        fputs("websocket <port> <path> <connections> <threads> <seconds> <echo|room>\n", stderr);
        return 1;
    }

    port = atoi(arguments[1]);
    path = arguments[2];
    connections = atoi(arguments[3]);
    int threads = atoi(arguments[4]);
    seconds = atoi(arguments[5]);
    room = !strcmp(arguments[6], "room");
    message[0] = 0x81; // text, whole
    message[1] = 0x80 | PAYLOAD; // masked, by zeros
    memset(message + 6, 'x', PAYLOAD);

    struct worker *workers = calloc(threads, sizeof *workers);
    pthread_barrier_init(&together, 0, threads);
    for (int i = 0, first = 0; i < threads; first += workers[i++].count) {
        workers[i].first = first;
        workers[i].count = connections / threads + (i < connections % threads);
        workers[i].times = malloc(SAMPLES * sizeof(float));
        pthread_create(&workers[i].thread, 0, work, &workers[i]);
    }

    long messages = 0, samples = 0;
    float *times = malloc(threads * (size_t)SAMPLES * sizeof(float));
    for (int i = 0; i < threads; i++) {
        pthread_join(workers[i].thread, 0);
        messages += workers[i].messages;
        memcpy(times + samples, workers[i].times, workers[i].samples * sizeof(float));
        samples += workers[i].samples;
    }

    qsort(times, samples, sizeof(float), ascending);
    printf("%ld %d %.1f %.1f\n", messages, seconds, samples ? times[samples / 2] : 0, samples ? times[samples * 99 / 100] : 0);
    return 0;
}
