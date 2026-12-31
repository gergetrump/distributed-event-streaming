import struct
from contextlib import contextmanager
from socketserver import StreamRequestHandler, ThreadingTCPServer
from threading import Thread

from helpers import frame


def read_frame(stream):
    prefix = stream.read(4)
    if not prefix:
        return None
    size, = struct.unpack(">i", prefix)
    return stream.read(size)


@contextmanager
def drop_first_ack(connect, replies, hold=None):

    class Proxy(StreamRequestHandler):
        def handle(self):
            with connect() as upstream, upstream.makefile("rb") as reader:
                while request := read_frame(self.rfile):
                    upstream.sendall(frame(request))
                    response = read_frame(reader)
                    key, _, correlation = struct.unpack_from(">hhi", request)
                    if key == 3:
                        # Keep the client on the proxy after Metadata discovers the broker.
                        address = b"127.0.0.1" + struct.pack(">i", upstream.getpeername()[1])
                        response = response.replace(address, b"127.0.0.1" + struct.pack(">i", port))
                    if key == 0:
                        replies.append((correlation, frame(response)))
                        if len(replies) == 1:
                            if hold is not None:
                                hold()
                            return
                    self.wfile.write(frame(response))

    with ThreadingTCPServer(("127.0.0.1", 0), Proxy) as server:
        port = server.server_address[1]
        thread = Thread(target=server.serve_forever, args=(0.05,))
        thread.start()
        try:
            yield f"127.0.0.1:{port}"
        finally:
            server.shutdown()
            thread.join()
