"""Local fault detector: monitor one replica and report membership to the GFD."""

import argparse
import asyncio
import contextlib
import json
import os
import signal
from pathlib import Path

from websockets.asyncio.client import connect
from websockets.exceptions import WebSocketException

from utils import log


class LocalFaultDetector:
    def __init__(self, args):
        self.args = args
        self.alive = False
        self.boot_id = None
        self.last_boot_id = None
        self.changed = asyncio.Event()
        self.replica_pid = None
        self.process_start = None

    def remember_process(self, pid):
        if type(pid) is not int or pid <= 1:
            return
        try:
            fields = Path(f"/proc/{pid}/stat").read_text().rsplit(")", 1)[1].split()
            self.replica_pid, self.process_start = pid, fields[19]
        except OSError:
            pass

    def resume(self, message):
        if (self.alive or not self.replica_pid
                or message.get("boot_id") != self.last_boot_id):
            return
        try:
            fields = Path(f"/proc/{self.replica_pid}/stat").read_text().rsplit(")", 1)[1].split()
            if fields[19] == self.process_start and fields[0] in ("T", "t"):
                os.kill(self.replica_pid, signal.SIGCONT)
                log(f"{self.args.lfd_id}: RM recovery: resumed {self.args.replica_id} "
                    f"pid={self.replica_pid}", "membership")
        except (OSError, ProcessLookupError) as exc:
            log(f"{self.args.lfd_id}: Cannot resume replica: {exc}", "fault")

    def set_status(self, alive, boot_id=None):
        if (alive, boot_id) != (self.alive, self.boot_id):
            self.alive, self.boot_id = alive, boot_id
            if alive and boot_id:
                if self.last_boot_id and self.last_boot_id != boot_id:
                    log(f"{self.args.lfd_id}: Detected restart of "
                        f"{self.args.replica_id}: boot_id={boot_id}", "membership")
                self.last_boot_id = boot_id
            self.changed.set()
            log(f"{self.args.lfd_id}: {'add' if alive else 'delete'} replica "
                f"{self.args.replica_id}", "membership")

    async def monitor(self):
        args = self.args
        count = 0
        while True:
            try:
                async with connect(args.server_url.rstrip("/") + "/ws/heartbeat",
                                   open_timeout=args.timeout, close_timeout=1,
                                   proxy=None) as ws:
                    while True:
                        count += 1
                        log(f"{args.lfd_id}: [{count}] Sending heartbeat to {args.replica_id}", "heartbeat")
                        await asyncio.wait_for(ws.send(json.dumps({
                            "lfd_id": args.lfd_id, "replica_id": args.replica_id,
                            "heartbeat_count": count})), args.timeout)
                        reply = json.loads(await asyncio.wait_for(ws.recv(), args.timeout))
                        boot_id = reply.get("boot_id")
                        if (reply.get("replica_id") != args.replica_id or
                                reply.get("heartbeat_count") != count or reply.get("status") != "alive"):
                            raise ValueError("heartbeat identity/count mismatch")
                        if args.gfd_url and (not isinstance(boot_id, str) or not boot_id):
                            raise ValueError("missing replica boot ID")
                        log(f"{args.lfd_id}: [{count}] Received heartbeat from {args.replica_id}", "heartbeat")
                        self.remember_process(reply.get("pid"))
                        self.set_status(True, boot_id)
                        await asyncio.sleep(args.heartbeat_freq)
            except (OSError, TimeoutError, WebSocketException, ValueError) as exc:
                if self.alive:
                    log(f"{args.lfd_id}: [{count}] FAULT DETECTED - "
                        f"{args.replica_id}: {type(exc).__name__}", "fault")
                self.set_status(False)
                await asyncio.sleep(args.heartbeat_freq)

    async def control(self):
        args = self.args
        while True:
            tasks = []
            try:
                async with connect(args.gfd_url.rstrip("/") + f"/ws/lfd/{args.lfd_id}",
                                   open_timeout=args.timeout, close_timeout=1,
                                   proxy=None) as ws:
                    lock = asyncio.Lock()

                    async def send(msg):
                        async with lock:
                            await asyncio.wait_for(ws.send(json.dumps(msg)), args.timeout)

                    await send({"type": "register", "replica_id": args.replica_id,
                                "url": args.advertise_url or args.server_url})
                    log(f"{args.lfd_id}: Registered with GFD", "info")
                    self.changed.set()

                    async def report():
                        while True:
                            await self.changed.wait()
                            self.changed.clear()
                            alive, boot_id = self.alive, self.boot_id
                            await send({"type": "status", "alive": alive,
                                        "boot_id": boot_id})
                            log(f"{args.lfd_id}: Sent {'add' if alive else 'delete'} "
                                f"replica {args.replica_id} to GFD", "membership")

                    async def receive():
                        async for raw in ws:
                            msg = json.loads(raw)
                            if msg.get("type") == "resume":
                                self.resume(msg)
                            elif msg.get("type") == "heartbeat":
                                count = msg["heartbeat_count"]
                                log(f"{args.lfd_id}: [{count}] Received heartbeat from GFD", "heartbeat")
                                await send({"type": "heartbeat_reply", "heartbeat_count": count})
                                log(f"{args.lfd_id}: [{count}] Sent heartbeat reply to GFD", "heartbeat")

                    tasks = [asyncio.create_task(report()), asyncio.create_task(receive())]
                    done, _ = await asyncio.wait(tasks, return_when=asyncio.FIRST_COMPLETED)
                    for task in done:
                        task.result()
            except (OSError, TimeoutError, WebSocketException, ValueError) as exc:
                log(f"{args.lfd_id}: GFD connection lost ({type(exc).__name__}); retrying", "fault")
            finally:
                for task in tasks:
                    task.cancel()
                for task in tasks:
                    with contextlib.suppress(asyncio.CancelledError, Exception):
                        await task
            await asyncio.sleep(min(args.heartbeat_freq, 1))

    async def run(self):
        if self.args.gfd_url:
            await asyncio.gather(self.monitor(), self.control())
        else:
            await self.monitor()


def parse_args():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--lfd_id", default="LFD1")
    parser.add_argument("--replica_id", default="S1")
    parser.add_argument("--server_url", default="ws://127.0.0.1:8001")
    parser.add_argument("--heartbeat_freq", type=float, required=True,
                        help="Heartbeat INTERVAL in seconds (retained Milestone 1 flag name)")
    parser.add_argument("--timeout", type=float, default=3)
    parser.add_argument("--gfd_url", help="GFD WebSocket URL, e.g. ws://192.168.1.10:9000")
    parser.add_argument("--advertise_url", help="Replica URL reachable from the CLIENT machine")
    args = parser.parse_args()
    if args.heartbeat_freq <= 0 or args.timeout <= 0:
        parser.error("heartbeat_freq and timeout must be positive seconds")
    return args


if __name__ == "__main__":
    try:
        asyncio.run(LocalFaultDetector(parse_args()).run())
    except KeyboardInterrupt:
        pass
