"""Records static/s3glob-gui.gif. Run through `mise run demo gui`, which builds the window.

VHS records terminals only. So the window runs under a sway of its own that has no
screen, `wtype` is its keyboard, `Mouse` its mouse, `grim` takes the frames, and
ffmpeg joins them. It needs sway, grim and wtype, which mise doesn't have.

Nothing of the person who records is shown or changed: home, history and downloads are in
a directory that is removed at the end. The requests are real ones, to a public bucket.
"""

import hashlib
import os
import shutil
import signal
import socket
import struct
import subprocess
import sys
import tempfile
import threading
import time
from pathlib import Path

WIDTH, HEIGHT = 1000, 640
OUTPUT = Path("static/s3glob-gui.gif")
# Photos of Seattle from the Sentinel-2 satellites, about 100 kB each.
BUCKET = "sentinel-cogs"
PATTERN = "*/10/T/ET/2023/7/*/*.jpg"
# What GitHub's README shows well, and a GIF's size allows.
FRAMES_PER_SECOND = 12
# A stalled network fails the recording and leaves the old one.
PATIENCE = 60.0


class Mouse:
    """A mouse that isn't there, by the compositor's virtual-pointer protocol, which sway has
    and `swaymsg` doesn't reach: a window hears of a mouse only once there is a device."""

    REGISTRY, SYNC, SEAT, MANAGER, POINTER = 2, 3, 4, 5, 6
    LEFT = 0x110

    def __init__(self, socket_path: Path) -> None:
        self.at = (WIDTH // 2, HEIGHT - 90)
        self.socket = socket.socket(socket.AF_UNIX)
        self.socket.settimeout(5)
        self.socket.connect(str(socket_path))
        self.send(1, 1, struct.pack("=I", self.REGISTRY))
        self.send(1, 0, struct.pack("=I", self.SYNC))
        names = self.globals()
        for interface, number in (
            ("wl_seat", self.SEAT),
            ("zwlr_virtual_pointer_manager_v1", self.MANAGER),
        ):
            text = interface.encode() + b"\0"
            text += b"\0" * (-len(text) % 4)
            body = struct.pack("=II", names[interface], len(interface) + 1) + text
            self.send(self.REGISTRY, 0, body + struct.pack("=II", 1, number))
        self.send(self.MANAGER, 0, struct.pack("=II", self.SEAT, self.POINTER))
        self.move(*self.at)

    def send(self, to: int, request: int, body: bytes) -> None:
        head = struct.pack("=II", to, (len(body) + 8) << 16 | request)
        self.socket.sendall(head + body)

    def globals(self) -> dict[str, int]:
        """What the compositor has, by interface: told until the answer to `SYNC`."""
        names: dict[str, int] = {}
        while True:
            sender, size = struct.unpack("=II", self.exactly(8))
            body = self.exactly((size >> 16) - 8)
            if sender == self.SYNC:
                return names
            if sender == self.REGISTRY:
                name, length = struct.unpack("=II", body[:8])
                names[body[8 : 8 + length - 1].decode()] = name

    def exactly(self, count: int) -> bytes:
        got = b""
        while len(got) < count:
            more = self.socket.recv(count - len(got))
            if not more:
                sys.exit("sway closed the mouse's connection")
            got += more
        return got

    def act(self, request: int, *values: int) -> None:
        now = time.monotonic_ns() // 1_000_000 & 0xFFFFFFFF
        self.send(self.POINTER, request, struct.pack(f"={len(values) + 1}I", now, *values))
        self.send(self.POINTER, 4, b"")

    def move(self, x: int, y: int) -> None:
        self.act(1, x, y, WIDTH, HEIGHT)
        self.at = (x, y)

    def glide(self, x: int, y: int) -> None:
        """There in half a second, slower at both ends."""
        (from_x, from_y), steps = self.at, 30
        for step in range(1, steps + 1):
            part = step / steps
            part = part * part * (3 - 2 * part)
            self.move(round(from_x + (x - from_x) * part), round(from_y + (y - from_y) * part))
            time.sleep(0.5 / steps)

    def click(self) -> None:
        for state in (1, 0):
            self.act(2, self.LEFT, state)
            time.sleep(0.06)


class Desk:
    """A sway without a screen, and what is started in it."""

    def __init__(self, root: Path) -> None:
        self.root = root
        self.processes: list[subprocess.Popen[bytes]] = []
        run = root / "run"
        run.mkdir(mode=0o700)
        self.downloads = root / "Downloads"
        self.downloads.mkdir()
        (root / ".config").mkdir()
        # Where a desktop says which folder that is.
        dirs = root / ".config" / "user-dirs.dirs"
        dirs.write_text('XDG_DOWNLOAD_DIR="$HOME/Downloads"\n')
        config = root / "sway.conf"
        config.write_text(
            f"output HEADLESS-1 resolution {WIDTH}x{HEIGHT} position 0 0\n"
            "default_border none\n"
            "seat seat0 fallback true\n"
        )
        # Not the person's: no profile, no AWS_ variable and no session of theirs gets in.
        self.env = {
            "PATH": os.environ["PATH"],
            "HOME": str(root),
            "XDG_RUNTIME_DIR": str(run),
            "LC_ALL": "C.UTF-8",
            "AWS_EC2_METADATA_DISABLED": "true",
        }
        headless = {
            "WLR_BACKENDS": "headless",
            "WLR_RENDERER": "pixman",
            "WLR_LIBINPUT_NO_DEVICES": "1",
        }
        self.start(["sway", "-c", str(config)], "sway", headless)
        display = self.appears(run, "wayland-?")
        self.env["WAYLAND_DISPLAY"] = display.name
        self.mouse = Mouse(display)

    def start(
        self, command: list[str], log: str, extra: dict[str, str] | None = None
    ) -> subprocess.Popen[bytes]:
        with open(self.root / f"{log}.log", "wb") as out:
            process = subprocess.Popen(
                command,
                env={**self.env, **(extra or {})},
                stdin=subprocess.DEVNULL,
                stdout=out,
                stderr=subprocess.STDOUT,
                cwd=self.root,
            )
        self.processes.append(process)
        return process

    def appears(self, where: Path, name: str) -> Path:
        end = time.monotonic() + 20
        while time.monotonic() < end:
            if found := sorted(where.glob(name)):
                return found[0]
            time.sleep(0.1)
        sys.exit(f"sway made no {name}: {(self.root / 'sway.log').read_text()[-2000:]}")

    def waits_for_the_window(self) -> None:
        """Until something is drawn: the empty desk is black."""
        end = time.monotonic() + PATIENCE
        while time.monotonic() < end:
            if any(self.run("grim", "-t", "ppm", "-g", f"0,0 {WIDTH}x40", "-")[20:]):
                time.sleep(1)
                return
            time.sleep(0.2)
        sys.exit("the window didn't open: " + (self.root / "window.log").read_text()[-2000:])

    def run(self, *command: str) -> bytes:
        done = subprocess.run(command, env=self.env, check=True, capture_output=True)
        return done.stdout

    def close(self) -> None:
        for process in reversed(self.processes):
            if process.poll() is None:
                process.send_signal(signal.SIGTERM)
                try:
                    process.wait(5)
                except subprocess.TimeoutExpired:
                    process.kill()
                    process.wait()

    def click(self, x: int, y: int) -> None:
        self.mouse.glide(x, y)
        time.sleep(0.25)
        self.mouse.click()

    def key(self, name: str) -> None:
        self.run("wtype", "-k", name)

    def type(self, text: str) -> None:
        self.run("wtype", "-d", "60", text)


class Camera:
    """Takes frames until it is stopped. Two that are the same are one that lasts."""

    def __init__(self, desk: Desk) -> None:
        self.desk = desk
        self.frames: list[tuple[float, Path]] = []
        self.last = b""
        self.error: Exception | None = None
        self.stopped = threading.Event()
        self.directory = desk.root / "frames"
        self.directory.mkdir()
        self.thread = threading.Thread(target=self.film)

    def film(self) -> None:
        try:
            while not self.stopped.is_set():
                began = time.monotonic()
                frame = self.desk.run("grim", "-c", "-t", "ppm", "-")
                if frame != self.last:
                    path = self.directory / f"{len(self.frames):05}.ppm"
                    path.write_bytes(frame)
                    self.frames.append((began, path))
                    self.last = frame
                self.stopped.wait(1 / FRAMES_PER_SECOND - (time.monotonic() - began))
        except (
            OSError,
            subprocess.CalledProcessError,
        ) as error:  # Told by `finish`, on the main thread.
            self.error = error

    def part(self, x: int, y: int, width: int, height: int) -> bytes:
        """What the last frame has there."""
        head = len(self.last) - WIDTH * HEIGHT * 3
        rows = hashlib.sha256()
        for row in range(y, y + height):
            at = head + (row * WIDTH + x) * 3
            rows.update(self.last[at : at + width * 3])
        return rows.digest()

    def colours(self, x: int, y: int, width: int, height: int) -> int:
        """How many there are in that part of the last frame: a photo has thousands."""
        last, head = self.last, len(self.last) - WIDTH * HEIGHT * 3
        found = set()
        for row in range(y, y + height, 3):
            at = head + (row * WIDTH + x) * 3
            found.update(last[i : i + 3] for i in range(at, at + width * 3, 9))
        return len(found)

    def finish(self) -> float:
        self.stopped.set()
        self.thread.join()
        if self.error is not None:
            raise self.error
        return time.monotonic()


# The list of results, without its title and the pane of the history: only what is found
# changes it, and not the clock of "listed 3s ago".
RESULTS = (30, 110, 550, 300)


def changes(camera: Camera, before: bytes, what: str) -> None:
    """Waits until the results are others than `before`, and have settled."""
    end = time.monotonic() + PATIENCE
    seen, since = before, time.monotonic()
    while time.monotonic() < end:
        now = camera.part(*RESULTS)
        if now != seen:
            seen, since = now, time.monotonic()
        if seen != before and time.monotonic() - since > 0.6:
            return
        time.sleep(0.05)
    sys.exit(f"nothing came in {PATIENCE:.0f} s: {what}")


def photo(desk: Desk, camera: Camera) -> None:
    """Previews the selected file, and waits until its photo shows."""
    desk.key("p")
    end = time.monotonic() + PATIENCE
    while camera.colours(*RESULTS) < 1000:
        if time.monotonic() > end:
            sys.exit("the photo didn't come")
        time.sleep(0.1)
    time.sleep(1.8)


def story(desk: Desk, camera: Camera) -> None:
    def looks(act, what: str) -> None:
        before = camera.part(*RESULTS)
        act()
        changes(camera, before, what)

    time.sleep(1)
    desk.type(BUCKET)
    time.sleep(0.6)
    looks(lambda: desk.key("Return"), "the bucket")
    time.sleep(0.8)
    # What a pattern may be, from the button beside the box's label.
    desk.click(*HELP)
    time.sleep(3)
    desk.key("Escape")
    time.sleep(0.5)
    looks(lambda: (desk.type(PATTERN), desk.key("Return")), "the matches")
    time.sleep(1.2)
    # Into the matches, and a look at two of them.
    for _ in range(3):
        desk.key("Down")
        time.sleep(0.25)
    photo(desk, camera)
    desk.key("Escape")
    time.sleep(0.4)
    for _ in range(2):
        desk.key("Down")
        time.sleep(0.25)
    photo(desk, camera)
    desk.key("Escape")
    time.sleep(0.6)
    # All of them, by the mouse.
    desk.click(*DOWNLOAD)
    time.sleep(2.2)
    desk.key("Return")
    end = time.monotonic() + PATIENCE
    saved: list[int] = []
    since = time.monotonic()
    while not saved or time.monotonic() - since < 1:
        if time.monotonic() > end:
            sys.exit("the download didn't end")
        now = [file.stat().st_size for file in desk.downloads.rglob("*") if file.is_file()]
        if now != saved:
            saved, since = now, time.monotonic()
        time.sleep(0.1)
    print(f"saved {len(saved)} files")
    time.sleep(1.5)


HELP = (155, 21)
DOWNLOAD = (935, 50)


def join(frames: list[tuple[float, Path]], end: float, output: Path) -> None:
    """A GIF of the frames, each for as long as it was seen."""
    listed = output.with_suffix(".txt")
    lines = ["ffconcat version 1.0"]
    ends = [began for began, _ in frames[1:]] + [end]
    for (began, path), over in zip(frames, ends, strict=True):
        lines += [f"file '{path}'", f"duration {over - began:.3f}"]
    lines.append(f"file '{frames[-1][1]}'")
    listed.write_text("\n".join(lines))
    colours = (
        f"fps={FRAMES_PER_SECOND},split[a][b];[a]palettegen=stats_mode=diff[p];"
        "[b][p]paletteuse=dither=bayer:bayer_scale=5:diff_mode=rectangle"
    )
    subprocess.run(
        [
            *("ffmpeg", "-loglevel", "error", "-y", "-f", "concat", "-safe", "0"),
            *("-i", str(listed), "-vf"),
            colours,
            *("-loop", "0", str(output)),
        ],
        check=True,
    )


def main() -> None:
    [window] = sys.argv[1:]
    missing = [tool for tool in ("sway", "grim", "wtype", "ffmpeg") if not shutil.which(tool)]
    if missing:
        sys.exit(f"to record the window, install: {', '.join(missing)}")
    # Its sockets' paths have to be short.
    with tempfile.TemporaryDirectory(prefix="s3glob-") as root:
        desk = Desk(Path(root))
        try:
            # A keyboard that stays: the window would lose its focus with each `wtype`.
            desk.start(["wtype", "-s", "1000000"], "keyboard")
            app = desk.start([str(Path(window).resolve()), "--no-sign-request"], "window")
            desk.waits_for_the_window()
            camera = Camera(desk)
            camera.thread.start()
            try:
                story(desk, camera)
            finally:
                end = camera.finish()
                if keep := os.environ.get("KEEP_FRAMES"):
                    shutil.copytree(camera.directory, keep, dirs_exist_ok=True)
            if app.poll() is not None:
                sys.exit("the window ended: " + (desk.root / "window.log").read_text()[-2000:])
            made = Path(root) / "made.gif"
            join(camera.frames, end, made)
            shutil.copyfile(made, OUTPUT)
        finally:
            desk.close()
    print(f"{OUTPUT}: {OUTPUT.stat().st_size / 1e6:.1f} MB, {len(camera.frames)} frames")


if __name__ == "__main__":
    main()
