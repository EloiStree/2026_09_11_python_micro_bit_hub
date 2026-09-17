import argparse
import asyncio
import signal
import socket
import sys
import threading
import time
from typing import Optional

import serial


# ============================================================
# CONFIGURATION
# ============================================================

# HC-06 serial port (OS-dependent).
#   Windows : "COM3", "COM7", ...
#   Linux   : "/dev/rfcomm0"
#   macOS   : "/dev/tty.HC-06-DevB"
HC06_PORT = "COM3"

# HC-06 default firmware baud rate is 9600.
# Common reconfigured values: 38400, 115200.
HC06_BAUDRATE = 9600

# UDP server
UDP_LISTENER_MASK = "0.0.0.0"
UDP_LISTENER_PORT = 2511

# UDP destinations for HC-06 -> UDP
UDP_TARGETS = [
    ("127.0.0.1", 2510),
]

# HC-06 has no ATT MTU, but the module's internal buffer is small.
# Splitting writes into modest chunks with a brief pause between
# them avoids buffer overrun on the HC-06 side (especially at
# 9600 baud where 20 bytes ~= 20 ms of air time).
HC06_WRITE_CHUNK_SIZE = 20
HC06_WRITE_CHUNK_DELAY = 0.05  # seconds between chunks

# pyserial read timeout used by the reader thread.
HC06_READ_POLL_INTERVAL = 0.05

# ============================================================
# DEBUG
# ============================================================

USE_DEBUG_PRINT = True
USE_DEBUG_PRINT = False


def debug(*args):
    if USE_DEBUG_PRINT:
        print(*args)


# ============================================================
# QUEUES
# ============================================================

udp_to_uart_queue: asyncio.Queue = asyncio.Queue()
uart_to_udp_queue: asyncio.Queue = asyncio.Queue()


# ============================================================
# HC-06 / UDP GLOBAL STATE
# ============================================================

hc06_serial: Optional[serial.Serial] = None
hc06_write_lock = threading.Lock()  # serialize writes from coros

# asyncio loop reference for the reader thread.
asyncio_loop: Optional[asyncio.AbstractEventLoop] = None

# The asyncio UDP transport created in main(); reused for sending
# so we don't need a second, separately-managed socket.
udp_transport: Optional[asyncio.DatagramTransport] = None


# ============================================================
# PREFIX
# ============================================================
UART_SUFFIX_BLE_TO_UDP = "uart|ADDRESS|"

def get_udp_prefix() -> bytes:
    text_to_send = UART_SUFFIX_BLE_TO_UDP.replace("ADDRESS", HC06_PORT)
    return text_to_send.encode("utf-8")


# ============================================================
# UDP RECEIVER
# ============================================================

class UDPProtocol(asyncio.DatagramProtocol):

    def connection_made(self, transport):
        self.transport = transport

        print()
        print("==========================================")
        print("UDP LISTENER ACTIVE")
        print(f"Listening on {UDP_LISTENER_MASK}:{UDP_LISTENER_PORT}")
        print("==========================================")
        print()

    def datagram_received(self, data, addr):
        data = bytes(data)
        print(f"UDP RX <- {addr}: {data!r}")
        udp_to_uart_queue.put_nowait(data)

    def error_received(self, exc):
        print("UDP error:", repr(exc))

    def connection_lost(self, exc):
        debug("UDP socket closed:", repr(exc))


# ============================================================
# UDP -> HC-06
# ============================================================

def chunk_payload(payload: bytes, chunk_size: int):
    """Split payload into chunk_size-sized pieces (at least 1 byte)."""
    chunk_size = max(1, chunk_size)
    for i in range(0, len(payload), chunk_size):
        yield payload[i:i + chunk_size]


def _write_serial(data: bytes):
    if hc06_serial is None or not hc06_serial.is_open:
        return
    with hc06_write_lock:
        hc06_serial.write(data)
        hc06_serial.flush()


async def hc06_sender():

    while True:

        data = await udp_to_uart_queue.get()

        # Treat the payload as text and frame it with a trailing
        # newline, since the micro:bit side reads UART data line by
        # line. Bytes that aren't valid UTF-8 are dropped rather than
        # raising, so a stray binary packet can't crash the sender.
        text = data.decode("utf-8", errors="ignore")
        text = text + "\n"
        data = text.encode("utf-8")

        try:

            if hc06_serial is None or not hc06_serial.is_open:
                print(
                    "HC-06 not connected."
                    f" UDP packet cannot be sent: {data!r}"
                )
                continue

            payload = data

            print(f"HC-06 TX REQUEST <- UDP: {payload!r}")

            for chunk in chunk_payload(payload, HC06_WRITE_CHUNK_SIZE):

                print(f"HC-06 write ({len(chunk)} bytes)")

                await asyncio.to_thread(_write_serial, chunk)

                if HC06_WRITE_CHUNK_DELAY > 0:
                    await asyncio.sleep(HC06_WRITE_CHUNK_DELAY)

            print(f"HC-06 TX OK -> {payload!r}")

        except Exception as exc:
            print()
            print("HC-06 TX FAILED")
            print("Data:", repr(data))
            print("Error:", repr(exc))
            print()

        finally:
            udp_to_uart_queue.task_done()


# ============================================================
# HC-06 RECEIVE (background thread)
# ============================================================
#
# pyserial is a blocking API. We can't `await serial.read()` inside
# the event loop directly, so the reader runs in a daemon thread and
# pushes received bytes into the asyncio queue via
# `loop.call_soon_threadsafe`. This keeps the event loop responsive
# and lets us keep the same BLE-era `uart_to_udp_queue` plumbing.

def _serial_reader_thread():

    while True:

        try:

            s = hc06_serial

            if s is None or not s.is_open:
                time.sleep(HC06_READ_POLL_INTERVAL)
                continue

            # Blocking read with the timeout set in serial.Serial(...).
            # Returns b'' on timeout, which is the normal idle case.
            chunk = s.read(64)

            if chunk:
                payload = bytes(chunk)
                print(f"HC-06 RX <- {payload!r}")
                if asyncio_loop is not None:
                    asyncio_loop.call_soon_threadsafe(
                        uart_to_udp_queue.put_nowait, payload
                    )

        except serial.SerialException as exc:
            # Cable pulled, module power-cycled, port closed by the
            # connection loop, etc. Close our side and let the
            # connection loop reopen.
            print("HC-06 RX serial error:", repr(exc))
            try:
                if hc06_serial is not None and hc06_serial.is_open:
                    hc06_serial.close()
            except Exception:
                pass
            time.sleep(0.5)

        except Exception as exc:
            print("HC-06 RX unexpected error:", repr(exc))
            time.sleep(0.5)


# ============================================================
# HC-06 -> UDP
# ============================================================

_udp_broadcast_socket: Optional[socket.socket] = None


def get_udp_broadcast_socket() -> socket.socket:
    """
    Lazily create (once) a UDP socket configured for broadcast sends.
    Using a dedicated broadcast-enabled socket lets us fan out the
    same message to every target port via a real network broadcast
    (255.255.255.255) instead of unicasting to each IP individually.
    """
    global _udp_broadcast_socket

    if _udp_broadcast_socket is None:
        sock = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
        sock.setsockopt(socket.SOL_SOCKET, socket.SO_BROADCAST, 1)
        sock.setblocking(False)
        _udp_broadcast_socket = sock

    return _udp_broadcast_socket


async def udp_sender():
    """
    Forward HC-06 -> UDP data as a broadcast message (websocket-style
    fan-out) to every port listed in UDP_TARGETS. Instead of unicasting
    to each configured IP, the payload is broadcast on the local network
    (255.255.255.255) so any listener bound to that port receives it,
    regardless of its actual IP address.
    """

    loop = asyncio.get_running_loop()

    while True:

        data = await uart_to_udp_queue.get()

        try:

            payload = get_udp_prefix() + data
            sock = get_udp_broadcast_socket()

            ports = {port for _ip, port in UDP_TARGETS}

            for port in ports:
                await loop.sock_sendto(sock, payload, ("255.255.255.255", port))
                print(f"UDP BROADCAST -> 255.255.255.255:{port}: {payload!r}")

        except Exception as exc:
            print("UDP TX FAILED:", repr(exc))

        finally:
            uart_to_udp_queue.task_done()


# ============================================================
# HC-06 CONNECTION
# ============================================================

async def hc06_connection_loop():

    global hc06_serial
    global asyncio_loop

    asyncio_loop = asyncio.get_running_loop()

    # Spawn the reader thread once. It stays alive for the whole
    # process lifetime and just keeps reading from whatever serial
    # object `hc06_serial` currently points at.
    reader_thread = threading.Thread(
        target=_serial_reader_thread,
        name="hc06-reader",
        daemon=True,
    )
    reader_thread.start()

    # Growing delay between reconnect attempts. Resets to the base
    # value once a connection makes it all the way to "active".
    base_retry_seconds = 1.0
    max_retry_seconds = 10.0
    retry_seconds = base_retry_seconds

    while True:

        print(
            f"Opening HC-06 serial port {HC06_PORT} "
            f"@ {HC06_BAUDRATE} baud ..."
        )

        s = None

        try:

            # serial.Serial(...) opens the port synchronously; run it
            # in a worker thread so the event loop keeps ticking.
            s = await asyncio.to_thread(
                serial.Serial,
                HC06_PORT,
                HC06_BAUDRATE,
                timeout=HC06_READ_POLL_INTERVAL,
                write_timeout=2.0,
            )

            hc06_serial = s

            print()
            print("==========================================")
            print("HC-06 CONNECTED")
            print(f"Port: {HC06_PORT}")
            print(f"Baud: {HC06_BAUDRATE}")
            print("==========================================")
            print()

            print()
            print("==========================================")
            print("UART BRIDGE ACTIVE")
            print("==========================================")
            print(f"UDP RX : {UDP_LISTENER_MASK}:{UDP_LISTENER_PORT}")
            print("HC-06 TX: serial")
            print()
            print("HC-06 RX: serial")
            print("UDP TX :")

            for target in UDP_TARGETS:
                print(f"  {target[0]}:{target[1]}")

            print("==========================================")
            print()

            # We made it all the way to a working serial link --
            # reset the backoff so a later disconnect starts retrying
            # quickly again rather than inheriting a long delay from
            # earlier failures.
            retry_seconds = base_retry_seconds

            # The reader thread is doing the actual reading; we just
            # hang out here until the port is closed (either by us,
            # by the reader thread on a SerialException, or by the OS
            # if the device goes away).
            while s.is_open:
                await asyncio.sleep(0.25)

        except asyncio.CancelledError:
            raise

        except Exception as exc:
            print()
            print("HC-06 CONNECTION ERROR:")
            print(repr(exc))
            print()

        finally:

            if s is not None:
                try:
                    if s.is_open:
                        s.close()
                except Exception as exc:
                    debug("serial close failed:", repr(exc))

            hc06_serial = None

        print(f"Reconnecting in {retry_seconds:.1f} seconds...")
        await asyncio.sleep(retry_seconds)
        retry_seconds = min(retry_seconds * 2, max_retry_seconds)


# ============================================================
# COMMAND LINE
# ============================================================

def parse_target(value: str):
    try:
        host, port_str = value.rsplit(":", 1)
        port = int(port_str)

        if not (1 <= port <= 65535):
            raise ValueError("port outside valid range")

        return host, port

    except ValueError as exc:
        raise argparse.ArgumentTypeError(
            f"Invalid UDP target {value!r}. Expected IP:PORT"
        ) from exc


def parse_args():

    parser = argparse.ArgumentParser(
        description="UDP <-> HC-06 serial UART bridge"
    )

    parser.add_argument(
        "--port-name",
        default=HC06_PORT,
        help="HC-06 serial port name (e.g. COM3, /dev/rfcomm0)",
    )

    parser.add_argument(
        "--baudrate",
        type=int,
        default=HC06_BAUDRATE,
        help="HC-06 baud rate (default 9600)",
    )

    parser.add_argument(
        "--mask",
        default=UDP_LISTENER_MASK,
        help="UDP listen address",
    )

    parser.add_argument(
        "--listen-port",
        type=int,
        default=UDP_LISTENER_PORT,
        help="UDP listen port",
    )

    parser.add_argument(
        "--target",
        action="append",
        metavar="IP:PORT",
        help=(
            "UDP destination for HC-06 -> UDP. "
            "Can be specified multiple times."
        ),
    )

    parser.add_argument(
        "--quiet",
        action="store_true",
        help="Disable debug-level print output.",
    )

    return parser.parse_args()


# ============================================================
# MAIN
# ============================================================

async def main():

    global HC06_PORT
    global HC06_BAUDRATE
    global UDP_LISTENER_MASK
    global UDP_LISTENER_PORT
    global UDP_TARGETS
    global USE_DEBUG_PRINT
    global UART_SUFFIX_BLE_TO_UDP

    # Positional-style arguments (used by the __main__ block below to
    # set globals directly) are incompatible with argparse's flag-based
    # options. If any positional arguments were supplied on the
    # command line, skip argparse entirely and rely on the globals
    # already set from sys.argv in __main__.
    positional_args_used = len(sys.argv) > 1 and not sys.argv[1].startswith("--")

    if not positional_args_used:
        args = parse_args()

        HC06_PORT = args.port_name
        HC06_BAUDRATE = args.baudrate
        UDP_LISTENER_MASK = args.mask
        UDP_LISTENER_PORT = args.listen_port

        if args.quiet:
            USE_DEBUG_PRINT = False

        if args.target:
            UDP_TARGETS = [parse_target(t) for t in args.target]

    loop = asyncio.get_running_loop()

    transport, _protocol = await loop.create_datagram_endpoint(
        UDPProtocol,
        local_addr=(UDP_LISTENER_MASK, UDP_LISTENER_PORT),
    )
    udp_transport = transport

    tasks = [
        asyncio.create_task(hc06_sender(), name="udp-to-hc06"),
        asyncio.create_task(udp_sender(), name="hc06-to-udp"),
        asyncio.create_task(hc06_connection_loop(), name="hc06-connection"),
    ]

    def _handle_signal(sig: signal.Signals):
        # Cancelling the tasks here (rather than just letting the
        # process die) is what lets the `finally` block below run and
        # cleanly close the HC-06 serial port instead of leaving it
        # open at the OS level.
        print(f"\nReceived {sig.name}, shutting down...")
        for task in tasks:
            task.cancel()

    for sig in (signal.SIGINT, signal.SIGTERM):
        try:
            loop.add_signal_handler(sig, _handle_signal, sig)
        except (NotImplementedError, RuntimeError):
            # add_signal_handler isn't available on some platforms
            # (e.g. Windows' default ProactorEventLoop). On those,
            # Ctrl+C surfaces as KeyboardInterrupt instead, which
            # asyncio.run()'s own shutdown sequence still routes back
            # through this task's cancellation -- so the `finally`
            # block below still runs and still closes cleanly.
            pass

    try:
        # Any unhandled exception raised inside one of the tasks (a
        # crash) propagates out of gather() and still hits `finally`
        # below, since Python always runs `finally` regardless of how
        # the `try` block exits.
        await asyncio.gather(*tasks)

    except asyncio.CancelledError:
        pass

    finally:
        print("Stopping bridge...")

        for task in tasks:
            task.cancel()

        await asyncio.gather(*tasks, return_exceptions=True)

        udp_transport.close()
        udp_transport = None

        # Safety net: hc06_connection_loop() normally closes the port
        # itself on cancellation/crash, but if it was cancelled before
        # it got that far, make sure we don't leave the serial port
        # open on exit.
        if hc06_serial is not None and hc06_serial.is_open:
            try:
                hc06_serial.close()
            except Exception as exc:
                debug("final close failed:", repr(exc))


# ============================================================
# ENTRY POINT
# ============================================================

if __name__ == "__main__":

    args = sys.argv[1:]

    if len(args) > 0:
        # Positional arguments (override defaults above):
        #   python name_of_script.py \
        #       "<UDP_LISTENER_MASK>"      \
        #       "<UDP_LISTENER_PORT>"      \
        #       "<UDP_TARGET_IP>"          \
        #       "<UDP_TARGET_PORT>"        \
        #       "<HC06_PORT>"              \
        #       "<HC06_BAUDRATE>"          \
        #       "<USE_DEBUG_PRINT_TRAFFIC>"\
        #       "<UART_SUFFIX_BLE_TO_UDP>"

        if len(args) >= 1:
            UDP_LISTENER_MASK = args[0]
        if len(args) >= 2:
            UDP_LISTENER_PORT = int(args[1])
        if len(args) >= 4:
            UDP_TARGETS[0] = (args[2], int(args[3]))
        if len(args) >= 5:
            HC06_PORT = args[4]
        if len(args) >= 6:
            HC06_BAUDRATE = int(args[5])
        if len(args) >= 7:
            USE_DEBUG_PRINT = args[6].lower() in ("1", "true", "yes", "on")
        if len(args) >= 8:
            UART_SUFFIX_BLE_TO_UDP = args[7]

    try:
        asyncio.run(main())
    except KeyboardInterrupt:
        print()
        print("Bridge stopped.")