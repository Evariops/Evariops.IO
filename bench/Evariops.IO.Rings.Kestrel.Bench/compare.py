#!/usr/bin/env python3
"""Compares Kestrel on the rings with Kestrel on its own sockets (epoll), scenario by scenario, on one Linux machine.

    dotnet build bench/Evariops.IO.Rings.Kestrel.Bench -c Release -f net11.0
    bench/Evariops.IO.Rings.Kestrel.Bench/compare.py [--servers sockets,inline,rings] [--rounds 3] [scenario...]

The servers run side by side and are measured in turn, round after round, the order reversed every other round: what the
machine does meanwhile falls on all of them. Each figure is the median of the rounds, each percentage the median of the
ratios to the first server of the same round. With HTTP/2 both latencies are the mean, all that h2load gives. gc/M counts the
collections per million requests, pause us/K is how long they stopped the process per thousand requests, MB its memory. The server and the
load have processors of their own (--server-cpus, --client-cpus). A server started by root cannot raise its priority, as in
a container of Docker's: the threads of the rings would (CAP_SYS_NICE), which costs CPU with one connection. With `call` the server
is a gateway: it asks another one, that runs beside the load on the client's processors, for each answer. With `ws` and `room` a
request is a message that a WebSocket receives: its own that comes back, or one of 64 bytes to everyone, whose latency is then
that of the last to get it; with `sr16` and `sr64`, one of SignalR's hubs sends it back. Needs wrk, h2load for HTTP/2 and a C
compiler for WebSockets (websocket.c) and for a given rate (rate.c); `idle` measures the memory of connections that wait.

client % is how much of its processors the load used: near 100, the figures are those of the client, and no server is told from another. The scenarios `at...` ask at a given rate, well below what the servers can: each request has its time and
is timed from there, so that one which waited behind a server that had stopped counts for as long as it waited. They tell how even the service is (p99.9, and worst: the mean of the connection that waited most) and what it costs
when the server is not full, which is how most of them live; with `beside...`, other connections take answers of 16 MiB meanwhile.
"""
import argparse, math, os, re, resource, socket, statistics, subprocess, sys, tempfile, time, urllib.request

HERE = os.path.dirname(os.path.abspath(__file__))
SOCKETS_TUNED = {'DOTNET_SYSTEM_NET_SOCKETS_INLINE_COMPLETIONS': '1', 'DOTNET_SYSTEM_NET_SOCKETS_THREAD_COUNT': '2'}
NO_SPIN = {'DOTNET_ThreadPool_UnfairSemaphoreSpinLimit': '0'}  # what docs/rings/kestrel.md calls the thread pool that waits

# name: (path, connections, threads of the client, what else)
SCENARIOS = {
    'plain1': ('/plaintext', 1, 1, ''), 'plain16': ('/plaintext', 16, 2, ''), 'plain64': ('/plaintext', 64, 2, ''),
    'plain256': ('/plaintext', 256, 2, ''), 'plain1k': ('/plaintext', 1024, 2, ''), 'plain4k': ('/plaintext', 4096, 2, ''), 'pipe256': ('/plaintext', 256, 2, 'pipeline'),
    'json64': ('/json', 64, 2, ''), 'json256': ('/json', 256, 2, ''),
    'b4k': ('/bytes/4096', 64, 2, ''), 'b64k': ('/bytes/65536', 32, 2, ''), 'b1m': ('/bytes/1048576', 16, 2, ''), 'b16m': ('/bytes/16777216', 4, 2, ''),
    'f4k': ('/file/4096', 64, 2, ''), 'f64k': ('/file/65536', 32, 2, ''), 'f1m': ('/file/1048576', 16, 2, ''),
    'up4k': ('/upload', 64, 2, 'post 4096'), 'up1m': ('/upload', 16, 2, 'post 1048576'), 'drain1m': ('/drain', 16, 2, 'post 1048576'),
    'yield1': ('/yield', 1, 1, ''), 'yield64': ('/yield', 64, 2, ''), 'delay256': ('/delay', 256, 2, ''), 'cpu64': ('/cpu', 64, 2, ''),
    'close64': ('/plaintext', 64, 2, 'close'), 'tls64': ('/plaintext', 64, 2, 'tls'),
    'tls4k': ('/bytes/4096', 64, 2, 'tls'), 'tls16k': ('/bytes/16384', 64, 2, 'tls'), 'tls64k': ('/bytes/65536', 32, 2, 'tls'), 'tls1m': ('/bytes/1048576', 16, 2, 'tls'),
    'tlsup1m': ('/upload', 16, 2, 'tls post 1048576'), 'h2tls': ('/plaintext', 16, 16, 'tls h2'), 'h2tls64k': ('/bytes/65536', 8, 8, 'tls h2'), 'h2tls1m': ('/bytes/1048576', 8, 2, 'tls h2'),
    'stream50': ('/stream/50', 64, 2, ''), 'events50': ('/events/50', 64, 2, ''), 'ticks256': ('/ticks/20', 256, 2, ''), 'h2stream50': ('/stream/50', 16, 4, 'h2'), 'h2events50': ('/events/50', 16, 4, 'h2'),
    'hops1': ('/hops/1', 64, 2, ''), 'hops5': ('/hops/5', 64, 2, ''), 'hops5x8': ('/hops/5', 8, 2, ''), 'mix5': ('/mix/5', 64, 2, ''), 'wshops64': ('/ws/hops', 64, 2, 'ws echo'),
    'tlsclose': ('/plaintext', 64, 2, 'tls close'),
    'h2up1k': ('/upload', 16, 16, 'h2 post 1024'), 'h2up64k': ('/upload', 8, 8, 'h2 post 65536'), 'h2up1m': ('/upload', 8, 2, 'h2 post 1048576'),
    'h2': ('/plaintext', 16, 16, 'h2'), 'h2one': ('/plaintext', 64, 1, 'h2'),
    'ws64': ('/ws/echo', 64, 2, 'ws echo'), 'room20': ('/ws/room', 20, 1, 'ws room'), 'room50': ('/ws/room', 50, 1, 'ws room'),
    'room200': ('/ws/room', 200, 1, 'ws room'), 'room1k': ('/ws/room', 1000, 1, 'ws room'),
    'sr16': ('/signalr', 16, 2, 'ws signalr'), 'sr64': ('/signalr', 64, 2, 'ws signalr'),
    'call1': ('/call/plaintext', 1, 1, ''), 'call16': ('/call/plaintext', 16, 2, ''), 'call64': ('/call/plaintext', 64, 2, ''),
    'at64': ('/plaintext', 64, 2, 'rate 50000'), 'at1k': ('/plaintext', 1024, 2, 'rate 50000'), 'at64k': ('/bytes/65536', 32, 2, 'rate 4000'),
    'beside4': ('/plaintext', 64, 1, 'rate 10000 4 /bytes/16777216'), 'beside16': ('/plaintext', 64, 1, 'rate 10000 16 /bytes/16777216'),
    'call64k': ('/call/bytes/65536', 32, 2, ''), 'callup1m': ('/send/1048576', 16, 2, ''), 'callh2': ('/call/plaintext', 16, 4, 'h2'), 'callh2one': ('/call/plaintext', 64, 1, 'h2'),
}
PIPELINE = 'init=function(args) local r={} for i=1,16 do r[i]=wrk.format(nil) end all=table.concat(r) end\nrequest=function() return all end\n'
UNITS = {'us': 1, 'ms': 1e3, 's': 1e6, 'm': 6e7}


def microseconds(text):
    m = re.match(r'([\d.]+)(us|ms|s|m)', text)
    return float(m[1]) * UNITS[m[2]]


def middle_of(values):
    """The median of the values there are: wrk prints a p99 of 0.00us when it could not work it out (pipelined requests)."""
    known = [v for v in values if v is not None]
    return statistics.median(known) if known else math.nan


class Server:
    def __init__(self, name, port, args, cpus=None):
        self.name, self.port, self.log = name, port, tempfile.TemporaryFile()
        dll = f'{HERE}/bin/Release/{args.framework}/Evariops.IO.Rings.Kestrel.Bench.dll'
        env = dict(os.environ, **(SOCKETS_TUNED if name == 'inline' else {}), **(NO_SPIN if name.endswith('-nospin') else {}))
        plain = ['setpriv', '--inh-caps=-sys_nice', '--bounding-set=-sys_nice'] if os.geteuid() == 0 else []
        self.process = subprocess.Popen(plain + ['taskset', '-c', cpus or args.server_cpus, 'dotnet', dll, name, str(port)], env=env, stdout=self.log, stderr=self.log)
        for _ in range(100):
            try:
                socket.create_connection(('127.0.0.1', port + 2), timeout=60).close()  # the last to open: that of TLS
                self.get('/plaintext')
                return
            except OSError:
                time.sleep(0.1)
        self.log.seek(0)
        sys.exit(f'{name} does not start:\n' + self.log.read().decode())

    def get(self, path):
        return urllib.request.urlopen(f'http://127.0.0.1:{self.port}{path}', timeout=60).read()

    def cpu(self):
        """The microseconds of processor the process used so far, threads that ended included (the sum of its threads forgets them)."""
        fields = open(f'/proc/{self.process.pid}/stat').read().rsplit(')', 1)[1].split()
        return (int(fields[11]) + int(fields[12])) / os.sysconf('SC_CLK_TCK') * 1e6

    def memory(self):
        return next(int(line.split()[1]) * 1024 for line in open(f'/proc/{self.process.pid}/smaps_rollup') if line.startswith('Pss:'))


def load(server, scenario, seconds, args, scripts):
    path, connections, threads, extra = SCENARIOS[scenario]
    client = ['taskset', '-c', args.client_cpus]
    tls, extra = extra.startswith('tls'), extra.removeprefix('tls').lstrip()
    h2, more = extra.startswith('h2'), {}
    base = f'https://127.0.0.1:{server.port + 2}' if tls else f'http://127.0.0.1:{server.port + h2}'
    if h2:
        with tempfile.NamedTemporaryFile() as body:
            body.write(b'x' * int(extra[8:] or 0))
            body.flush()
            out = subprocess.run(client + ['h2load', '-D', str(seconds), '-c', str(connections), '-m', str(threads), '-t', '2', base + path] + ['-d', body.name] * (extra != 'h2'),
                                 capture_output=True, text=True).stdout
        requests, elapsed = int(re.search(r'(\d+) succeeded', out)[1]), microseconds(re.search(r'finished in ([\d.]+\w+)', out)[1]) / 1e6
        middle = high = microseconds(re.search(r'time for request:\s+\S+\s+\S+\s+(\S+)', out)[1])  # its mean: h2load gives no percentile
        failed = int(re.search(r'(\d+) failed', out)[1])
    elif extra.startswith('ws '):
        out = subprocess.run(client + [scripts['ws'], str(server.port), path, str(connections), str(threads), str(seconds), extra[3:]],
                             capture_output=True, text=True, check=True).stdout
        requests, elapsed, middle, high = map(float, out.split())
        failed = 0
    elif extra.startswith('rate '):
        out = subprocess.run(client + [scripts['rate'], str(server.port), path, str(connections), str(threads), str(seconds)] + extra.split()[1:],
                             capture_output=True, text=True, check=True).stdout
        requests, elapsed, middle, high, highest, worst, beside = map(float, out.split())
        failed, more = 0, {'p99.9 us': highest, 'worst us': worst} | ({'beside MB/s': beside} if beside else {})
    else:
        options = ['-s', scripts[extra]] if extra in scripts else ['-H', 'Connection: close'] if extra == 'close' else []
        out = subprocess.run(client + ['wrk', '--latency', '-d', f'{seconds}s', '-c', str(connections), '-t', str(threads)] + options + [base + path],
                             capture_output=True, text=True).stdout
        requests, elapsed = int(re.search(r'(\d+) requests in', out)[1]), microseconds(re.search(r'requests in ([\d.]+\w+)', out)[1]) / 1e6
        middle, high = (microseconds(re.search(p + r'%\s+(\S+)', out[out.index('Latency Distribution'):])[1]) for p in ('50', '99'))
        errors = re.search(r'Non-2xx or 3xx responses: (\d+)', out)
        failed = int(errors[1]) if errors else 0
    return requests, elapsed, middle, high, failed, more


def processors(cpus):
    """How many `taskset -c` is given: 2,3 or 0-7,16-23."""
    return sum(int(last or first) - int(first) + 1 for first, _, last in (part.partition('-') for part in cpus.split(',')))


def used_by_clients():
    """The seconds of processor of the clients that ended so far."""
    used = resource.getrusage(resource.RUSAGE_CHILDREN)
    return used.ru_utime + used.ru_stime


def measure(server, scenario, seconds, args, scripts):
    allocated, collections, paused = map(int, server.get('/stats').split())
    cpu, client, start = server.cpu(), used_by_clients(), time.monotonic()
    requests, elapsed, middle, high, failed, more = load(server, scenario, seconds, args, scripts)
    cpu, client = server.cpu() - cpu, (used_by_clients() - client) / (time.monotonic() - start) / processors(args.client_cpus) * 100
    after, collected, stopped = map(int, server.get('/stats').split())
    if failed:
        print(f'  {server.name}: {failed} requests failed', file=sys.stderr)
    return {'req/s': requests / elapsed, 'p50 us': middle or None, 'p99 us': high or None} | more | {'cpu us': cpu / requests, 'client %': client, 'alloc B': (after - allocated) / requests,
            'gc/M': (collected - collections) / requests * 1e6, 'pause us/K': (stopped - paused) / requests * 1e3, 'MB': server.memory() / 1e6}


def idle(servers, count):
    limit = resource.getrlimit(resource.RLIMIT_NOFILE)[1]
    resource.setrlimit(resource.RLIMIT_NOFILE, (limit, limit))
    print(f'idle: {count} connections that made one request')
    for server in servers:
        def connect(n):
            sockets = []
            for i in range(n):
                s = socket.create_connection(('127.0.0.1', server.port))
                s.sendall(b'GET /plaintext HTTP/1.1\r\nHost: a\r\n\r\n')
                s.recv(4096)
                sockets.append(s)
            return sockets
        for s in connect(500):
            s.close()
        time.sleep(1)
        server.get('/collect')
        before = server.memory()
        sockets = connect(count)
        server.get('/collect')
        time.sleep(1)
        print(f'  {server.name:10} {(server.memory() - before) / count:8.0f} bytes each', flush=True)
        for s in sockets:
            s.close()


def main():
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument('scenarios', nargs='*', help='all but idle by default: ' + ' '.join(SCENARIOS) + ' idle')
    parser.add_argument('--servers', default='sockets,inline,rings', help='sockets, inline, rings, rings-pool, rings-nospin, rings-max, rings-unsent (MaxUnsentSize of 128 KiB), ring-calls: the first is what the others are compared to')
    parser.add_argument('--framework', default='net11.0')
    parser.add_argument('--rounds', type=int, default=3)
    parser.add_argument('--seconds', type=int, default=2)
    parser.add_argument('--warmup', type=int, default=4, help='seconds; less than 4 measures the compiler with HTTP/2')
    parser.add_argument('--server-cpus', default='0,1')
    parser.add_argument('--client-cpus', default='2,3')
    parser.add_argument('--port', type=int, default=21000)
    args = parser.parse_args()
    with open('/proc/sys/net/ipv4/tcp_congestion_control') as f:
        congestion = f.read().strip()
    # BBR paces what it sends with a timer for each piece, even through the loopback: large responses measure that timer
    print('TCP congestion control: ' + congestion + (', whose pacing hides most of what large responses gain' if congestion == 'bbr' else ''))
    with tempfile.TemporaryDirectory() as folder:
        scripts = {'pipeline': PIPELINE}
        scripts |= {f'post {n}': f'wrk.method="POST"\nwrk.body=string.rep("x",{n})\n' for n in (4096, 1 << 20)}
        for i, (name, text) in enumerate(scripts.items()):
            with open(f'{folder}/{i}.lua', 'w') as f:
                f.write(text)
            scripts[name] = f.name
        if any(SCENARIOS[s][3].startswith('ws ') for s in args.scenarios or SCENARIOS if s != 'idle'):
            scripts['ws'] = f'{folder}/websocket'
            subprocess.run(['cc', '-O2', '-pthread', f'{HERE}/websocket.c', '-o', scripts['ws']], check=True)
        if any(SCENARIOS[s][3].startswith('rate ') for s in args.scenarios or SCENARIOS if s != 'idle'):
            scripts['rate'] = f'{folder}/rate'
            subprocess.run(['cc', '-O2', '-pthread', f'{HERE}/rate.c', '-o', scripts['rate']], check=True)
        servers, behind = [], None
        try:
            if any(s.startswith('call') for s in args.scenarios or SCENARIOS):
                behind = Server('rings', args.port + 90, args, args.client_cpus)
                os.environ['BACKEND'] = f'http://127.0.0.1:{behind.port}'
            for i, name in enumerate(args.servers.split(',')):
                servers.append(Server(name, args.port + 10 * i, args))
            for scenario in args.scenarios or SCENARIOS:
                if scenario == 'idle':
                    idle(servers, 5000)
                    continue
                for server in servers:
                    load(server, scenario, args.warmup, args, scripts)
                decimals = {'cpu us': 1}
                compared = ('req/s', 'p50 us', 'p99 us', 'p99.9 us', 'worst us', 'beside MB/s', 'cpu us')
                results = {server: [] for server in servers}
                for r in range(args.rounds):
                    for server in servers if r % 2 == 0 else servers[::-1]:
                        results[server].append(measure(server, scenario, args.seconds, args, scripts))
                print(scenario)
                for server in servers:
                    line = f'  {server.name:10}'
                    for key in results[server][0]:
                        line += f'  {key} {middle_of(x[key] for x in results[server]):9.{decimals.get(key, 0)}f}'
                        if server is not servers[0] and key in compared:
                            ratio = middle_of(math.log(x[key] / y[key]) for x, y in zip(results[server], results[servers[0]]) if x[key] and y[key])
                            line += f' {(math.exp(ratio) - 1) * 100:+5.0f}%'
                        elif key in compared:
                            line += ' ' * 7
                    print(line, flush=True)
        finally:
            for server in servers + [behind] * (behind is not None):
                server.process.kill()


if __name__ == '__main__':
    main()
