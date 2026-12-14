import mmap
import os
import stat
from collections.abc import AsyncIterator
from pathlib import Path

from acmeCo.vmm_python.probe import Document, IDerivation, Request


class Derivation(IDerivation):
    def __init__(self) -> None:
        root = Path(os.environ["CONNECTOR_MOUNT"]) / "persist"
        self.present = root.exists()
        if not self.present:
            os.write(2, b"probe has no persist mount\n")
            return
        self.guest = any(row.split()[1:3] == [str(root), "virtiofs"]
                         for row in Path("/proc/mounts").read_text().splitlines())
        if self.guest and not any(root.iterdir()):
            os.write(2, b"probe opened empty persist\n")
        # Separate files keep pwrite from dirtying the mapped page.
        self.direct, self.mapped = [
            os.open(root / name, os.O_RDWR | os.O_CREAT, 0o600) for name in ("direct", "mapped")
        ]
        for fd in (self.direct, self.mapped):
            meta = os.fstat(fd)
            assert meta.st_uid == os.getuid() != 0 and stat.S_IMODE(meta.st_mode) == 0o600
            if not meta.st_size:
                os.ftruncate(fd, 1)
        self.mapping = mmap.mmap(self.mapped, 1)
        self.wrote_three = False

    async def transform_input(self, read: Request.ReadInput) -> AsyncIterator[Document]:
        command = read.doc.message.split()[0]
        if not self.present:
            assert command == "ephemeral"
            yield Document(value=7)
            return

        # The failed command replays on the other runtime from the prior commit.
        expected, value = {
            "first": (0, 1),
            "second": (1, 3 if self.guest else 2),
            "third": (3, 4),
            "fourth": (4, 5 if self.guest else 6),
            "ephemeral": (0, 7),
        }[command]
        current = os.pread(self.direct, 1, 0)[0]
        assert self.mapping[0] == current, (self.mapping[0], current)
        if current == value:  # hello-world repeats until the next publication.
            return
        assert current == expected, (command, current, expected)
        if value == 4:
            assert self.wrote_three  # Reuse the same mapping across two commits.
        self.wrote_three = value == 3
        written = os.pwrite(self.direct, bytes([value]), 0)
        assert written == 1
        self.mapping[0] = value
        if value in (2, 5):
            self.mapping.flush()
            os.fsync(self.mapped)
            os.fsync(self.direct)
            os.write(2, f"probe flushed {value} before exit\n".encode())
            os._exit(42)
        yield Document(value=value)
