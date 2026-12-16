import os
import socket
import threading
import time

from valkey_search_test_case import ValkeySearchClusterTestCase, LOGS_DIR
from valkeytestframework.conftest import resource_port_tracker



def coordinator_port(valkey_port):
    # Mirrors GetCoordinatorPort in src/coordinator/util.h.
    return valkey_port + 20294 + (1 if valkey_port == 6378 else 0)


def call_get_global_metadata(port):
    """Calls Coordinator/GetGlobalMetadata over plaintext HTTP/2 and returns
    the raw frames as (type, flags, stream, payload). No Python gRPC client is
    available in the test environment."""

    def frame(ftype, flags, stream, payload=b""):
        return (
            len(payload).to_bytes(3, "big")
            + bytes([ftype, flags])
            + stream.to_bytes(4, "big")
            + payload
        )

    def lit(name_index, value):
        return bytes([name_index, len(value)]) + value

    path = b"/valkey_search.coordinator.Coordinator/GetGlobalMetadata"
    headers = (
        b"\x83\x86"  # :method POST, :scheme http
        + lit(0x04, path)
        + lit(0x01, b"localhost")
        + b"\x0f\x10\x10application/grpc"  # content-type
        + b"\x00\x02te\x08trailers"
    )
    request = (
        b"PRI * HTTP/2.0\r\n\r\nSM\r\n\r\n"
        + frame(4, 0, 0)
        + frame(1, 0x4, 1, headers)
        + frame(0, 0x1, 1, b"\0\0\0\0\0")  # empty protobuf message
    )
    frames = []
    with socket.create_connection(("::1", port), timeout=5) as sock:
        sock.sendall(request)
        buf = b""
        while True:
            while len(buf) < 9:
                chunk = sock.recv(4096)
                assert chunk, f"connection closed early, frames={frames}"
                buf += chunk
            length = int.from_bytes(buf[:3], "big")
            while len(buf) < 9 + length:
                chunk = sock.recv(4096)
                assert chunk, f"connection closed early, frames={frames}"
                buf += chunk
            ftype, flags = buf[3], buf[4]
            stream = int.from_bytes(buf[5:9], "big") & 0x7FFFFFFF
            frames.append((ftype, flags, stream, buf[9 : 9 + length]))
            buf = buf[9 + length :]
            if ftype == 4 and not flags & 1:
                sock.sendall(frame(4, 1, 0))  # ack server SETTINGS
            if stream == 1 and (flags & 1 or ftype == 3):
                return frames


class TestCoordinatorBindRetry(ValkeySearchClusterTestCase):
    """Issue #1776: the module must load when the coordinator port is busy at
    first and becomes free during the bind retry loop."""

    CLUSTER_SIZE = 1

    def start_server(self, port, test_name, **kwargs):
        logfile = f"{LOGS_DIR}/{test_name}/logfile-primary-{port}.log"
        holder = socket.socket(socket.AF_INET6, socket.SOCK_STREAM)
        holder.bind(("::", coordinator_port(port)))
        holder.listen()

        def release_after_first_failure():
            # Release only once the module has failed its first bind, so the
            # retry path is always the one exercised.
            deadline = time.time() + 30
            while time.time() < deadline:
                try:
                    with open(logfile) as f:
                        if "Failed to start Coordinator Server on port" in f.read():
                            break
                except FileNotFoundError:
                    pass
                time.sleep(0.02)
            holder.close()

        t = threading.Thread(target=release_after_first_failure, daemon=True)
        t.start()
        try:
            return super().start_server(port, test_name, **kwargs)
        finally:
            t.join()

    def test_module_loads_after_bind_retry(self):
        node = self.replication_groups[0].primary
        assert node.does_logfile_contains(
            "Failed to start Coordinator Server on port"
        )
        assert node.does_logfile_contains(
            "Successfully started Coordinator Server"
        )
        assert not node.does_logfile_contains(
            "Failed to start Coordinator Server on [::]"
        )
        modules = node.client.execute_command("MODULE", "LIST")
        assert any(b"search" in str(m).encode() for m in modules)
        frames = call_get_global_metadata(coordinator_port(node.server.port))
        # The last frame is the trailers; grpc-status 0 means the call is OK.
        assert frames[-1][0] == 1 and b"grpc-status\x010" in frames[-1][3], frames
