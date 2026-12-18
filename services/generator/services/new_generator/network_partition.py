"""Restrict only inter-node IPv4 traffic in a local Compose project."""

import asyncio
import json
import shutil
import uuid
from ipaddress import IPv4Address

# Verify the namespace *after* nsenter: a stale/reused PID must never target
# the host or a different container. Arguments are positional, not shell code.
_GUARD = """
test /proc/self/ns/net -ef "$1" && ! test /proc/self/ns/net -ef /proc/1/ns/net || exit 125
shift
exec iptables -w 3 "$@"
"""


async def _run(*args: str) -> str:
    proc = await asyncio.create_subprocess_exec(
        *args, stdout=asyncio.subprocess.PIPE, stderr=asyncio.subprocess.PIPE,
    )
    try:
        async with asyncio.timeout(15):
            out, err = await proc.communicate()
    except TimeoutError as error:
        raise TimeoutError(f"Истёк таймаут команды {args[0]}") from error
    finally:
        if proc.returncode is None:
            proc.kill()
            await proc.wait()
    if proc.returncode:
        raise RuntimeError(f"{args[0]} (код {proc.returncode}): {err.decode().strip()}")
    return out.decode().strip()


class NetworkPartition:
    def __init__(self, compose: tuple[str, ...], nodes: set[str]):
        self.compose = compose
        self.nodes = set(nodes)
        self.chain = "TEVI_" + uuid.uuid4().hex[:16]
        self._targets: dict[str, tuple[int, str, str]] = {}
        self._chains: set[str] = set()
        self._linked: set[str] = set()
        self._blocked: set[tuple[str, str]] = set()

    def blocks(self, groups: list[set[str]]) -> set[tuple[str, str]]:
        members = [node for group in groups for node in group]
        if (not groups or not all(groups) or len(members) != len(self.nodes)
                or set(members) != self.nodes):
            raise ValueError("Каждый узел должен входить ровно в одну непустую группу")
        return {(src, dst) for group in groups for src in group for dst in self.nodes - set(group)}

    async def preflight(self) -> None:
        for tool in ("sudo", "docker", "nsenter", "iptables"):
            if not shutil.which(tool):
                raise RuntimeError(f"Не найдена утилита {tool}")
        await _run("sudo", "-n", "true")
        project = self.compose[self.compose.index("-p") + 1]
        targets = {}
        for node in sorted(self.nodes):
            service = "node" + node.removeprefix("n")
            ids = (await _run(*self.compose, "ps", "-q", service)).splitlines()
            if len(ids) != 1:
                raise RuntimeError(f"{service}: ожидается один работающий контейнер")
            info, = json.loads(await _run("docker", "inspect", "--type", "container", ids[0]))
            labels = info["Config"]["Labels"]
            net = info["NetworkSettings"]
            pid = info["State"]["Pid"]
            if (labels.get("com.docker.compose.project") != project
                    or labels.get("com.docker.compose.service") != service
                    or not info["State"]["Running"] or pid <= 1
                    or info["HostConfig"]["NetworkMode"] == "host"
                    or not net["SandboxKey"] or len(net["Networks"]) != 1):
                raise RuntimeError(f"{node}: небезопасное сетевое пространство или чужой проект")
            network, = net["Networks"].values()
            targets[node] = (pid, net["SandboxKey"], str(IPv4Address(network["IPAddress"])))
        if any(len({t[i] for t in targets.values()}) != len(self.nodes) for i in range(3)):
            raise RuntimeError("Узлы должны иметь разные PID, сетевые пространства и адреса")
        self._targets = targets
        for node in sorted(self.nodes):
            await self._iptables(node, "-S", "OUTPUT")

    async def _iptables(self, node: str, *args: str) -> None:
        pid, namespace, _ = self._targets[node]
        await _run("sudo", "-n", "nsenter", "-t", str(pid), "-n",
                   "sh", "-ec", _GUARD, "tevi", namespace, *args)

    async def partition(self, groups: list[set[str]]) -> None:
        wanted = self.blocks(groups)
        if not wanted:
            await self.restore()
            return
        if not self._targets:
            await self.preflight()
        # Cancellation must not race a successful insertion and its bookkeeping.
        update = asyncio.create_task(self._apply(wanted))
        try:
            await asyncio.shield(update)
        except BaseException:
            try:
                await update
            finally:
                await self.restore()
            raise

    async def _apply(self, wanted: set[tuple[str, str]]) -> None:
        for node in sorted(self.nodes - self._chains):
            await self._iptables(node, "-N", self.chain)
            self._chains.add(node)
            await self._iptables(node, "-I", "OUTPUT", "-j", self.chain)
            self._linked.add(node)
        for src, dst in sorted(wanted - self._blocked):
            await self._iptables(src, "-A", self.chain, "-d", self._targets[dst][2], "-j", "DROP")
            self._blocked.add((src, dst))
        for src, dst in sorted(self._blocked - wanted):
            await self._iptables(src, "-D", self.chain, "-d", self._targets[dst][2], "-j", "DROP")
            self._blocked.remove((src, dst))

    async def restore(self) -> None:
        errors = []
        for node in sorted(self._chains):
            try:
                if node in self._linked:
                    await self._iptables(node, "-D", "OUTPUT", "-j", self.chain)
                    self._linked.remove(node)
                await self._iptables(node, "-F", self.chain)
                await self._iptables(node, "-X", self.chain)
                self._chains.remove(node)
                self._blocked = {pair for pair in self._blocked if pair[0] != node}
            except Exception as error:
                errors.append(f"{node}: {error}")
        if errors:
            raise RuntimeError("Ошибка восстановления сети: " + ", ".join(errors))
