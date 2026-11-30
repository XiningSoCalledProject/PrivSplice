#!/usr/bin/env python3
"""TCP relay between the server proxy's RingORAM and its storage server.
Logs every chunk:  t_ns,dir,bytes,bucket   (dir R = storage->ORAM, W = ORAM->storage)
usage: relay.py LISTEN_PORT UPSTREAM_HOST UPSTREAM_PORT storage.csv
Point RingORAM at 127.0.0.1:LISTEN_PORT instead of the storage server.

LIMITATION: rows are TCP recv() chunks, not RingORAM bucket I/O - chunk
boundaries depend on the kernel, so analyze.py ignores chunk counts, uses only
byte totals and timing, and reports INCONCLUSIVE for bucket-level equivalence.
Prefer trace_log.h at the bucket read/write sites."""
import socket, sys, threading, time

def pump(src, dst, d, log, lock):
    while True:
        try:
            b = src.recv(1 << 16)
        except OSError:
            b = b""
        if not b:
            try: dst.shutdown(socket.SHUT_WR)
            except OSError: pass
            return
        t = time.monotonic_ns()
        with lock:
            log.write(f"{t},{d},{len(b)},-1\n")
        dst.sendall(b)

def main():
    lp, uh, up, out = int(sys.argv[1]), sys.argv[2], int(sys.argv[3]), sys.argv[4]
    log = open(out, "w", buffering=1); log.write("t_ns,dir,bytes,bucket\n")
    lock = threading.Lock()
    srv = socket.socket(); srv.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
    srv.bind(("127.0.0.1", lp)); srv.listen(8)
    while True:
        c, _ = srv.accept()
        u = socket.create_connection((uh, up))
        for s in (c, u): s.setsockopt(socket.IPPROTO_TCP, socket.TCP_NODELAY, 1)
        threading.Thread(target=pump, args=(c, u, "W", log, lock), daemon=True).start()
        threading.Thread(target=pump, args=(u, c, "R", log, lock), daemon=True).start()

if __name__ == "__main__":
    main()
