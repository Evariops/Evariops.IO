// The load of compare.py's WebSocket scenarios: websocket <port> <path> <connections> <threads> <seconds> <echo|room|signalr>
//
// echo: each connection sends 64 bytes, and again once it has the answer.
// room: the first connection sends 64 bytes, which the server passes on to all of them, and again once all have it.
// signalr: as echo, through a hub of SignalR (its JSON protocol, without negotiation): it calls Echo with 64 bytes, and the hub
// calls echo back with them.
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

enum { PAYLOAD = 64, SAMPLES = 1 << 22 };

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
static int port, connections, seconds, room, signalr;
static unsigned char message[256];
static int sent, expected; // what a message takes on the wire, sent (a client masks it: 4 bytes more) and received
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
    if (send(fd, message, sent, MSG_NOSIGNAL) != sent) // a message at a time: there is room
        fail("send");
}

// A text frame of fewer than 126 bytes, masked by zeros. Returns its length.
static int frame(unsigned char *to, const char *text, int length)
{
    to[0] = 0x81;
    to[1] = 0x80 | length;
    memset(to + 2, 0, 4);
    memcpy(to + 6, text, length);
    return 6 + length;
}

// SignalR: the protocol, then the server's empty answer (a frame of 3 bytes: {} and the separator)
static void greet(int fd)
{
    static const char hello[] = "{\"protocol\":\"json\",\"version\":1}\x1e";
    unsigned char out[64], in[5];
    int length = frame(out, hello, sizeof hello - 1), got = 0;
    if (send(fd, out, length, MSG_NOSIGNAL) != length)
        fail("send");
    while (got < (int)sizeof in)
        if (recv(fd, in + got, 1, 0) != 1 || (got++ == 0 && in[0] != 0x81))
            fail("handshake");
    if (memcmp(in + 2, "{}\x1e", 3))
        fail("handshake");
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
    if (signalr)
        greet(fd);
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
            for (c->received += bytes > 0 ? bytes : 0; c->received >= expected; c->received -= expected)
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
        fputs("websocket <port> <path> <connections> <threads> <seconds> <echo|room|signalr>\n", stderr);
        return 1;
    }

    port = atoi(arguments[1]);
    path = arguments[2];
    connections = atoi(arguments[3]);
    int threads = atoi(arguments[4]);
    seconds = atoi(arguments[5]);
    room = !strcmp(arguments[6], "room");
    signalr = !strcmp(arguments[6], "signalr");
    char text[192], x[PAYLOAD + 1];
    memset(x, 'x', PAYLOAD);
    x[PAYLOAD] = 0;
    // What the hub sends back is what it was sent, its method's name aside: SignalR writes the fields in this order
    int length = signalr ? snprintf(text, sizeof text, "{\"type\":1,\"target\":\"Echo\",\"arguments\":[\"%s\"]}\x1e", x) : PAYLOAD;
    if (!signalr)
        memcpy(text, x, PAYLOAD);
    sent = frame(message, text, length);
    expected = 2 + length;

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
