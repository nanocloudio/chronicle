#!/usr/bin/env python3
"""One connection of PostgreSQL's simple-query protocol, to a server that asks
no password: runs each SQL argument in turn and prints every row's columns,
tab-separated. Exits 1 on an error the server answers.

Usage: pg_query.py PORT SQL [SQL ...]
"""
import socket
import struct
import sys


def main():
    sock = socket.create_connection(("127.0.0.1", int(sys.argv[1])), timeout=15)
    stream = sock.makefile("rb")
    start = struct.pack(">I", 196608) + b"user\0app\0database\0orders\0\0"
    sock.sendall(struct.pack(">I", len(start) + 4) + start)

    def until_ready():
        while True:
            head = stream.read(5)
            if len(head) < 5:
                sys.exit("server closed the connection")
            body = stream.read(struct.unpack(">I", head[1:])[0] - 4)
            if head[:1] == b"Z":
                return
            if head[:1] == b"E":
                sys.exit(body.replace(b"\0", b" ").decode(errors="replace"))
            if head[:1] == b"D":
                at, columns = 2, []
                for _ in range(struct.unpack(">H", body[:2])[0]):
                    size = struct.unpack(">i", body[at : at + 4])[0]
                    at += 4
                    columns.append(body[at : at + max(size, 0)].decode())
                    at += max(size, 0)
                print("\t".join(columns))

    until_ready()
    for sql in sys.argv[2:]:
        query = sql.encode() + b"\0"
        sock.sendall(b"Q" + struct.pack(">I", len(query) + 4) + query)
        until_ready()


main()
