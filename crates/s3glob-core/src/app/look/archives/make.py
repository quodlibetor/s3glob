#!/usr/bin/env python3
"""Makes the archives beside this file, and what GNU tar and Info-ZIP say is in them.

    python3 make.py [--big]

It needs GNU tar, zip and zipinfo, busybox, git, Go, and libarchive.so.13. With --big it
also makes gnutar-pax-9GiB-sparse.tar, for which it writes a file of 9 GiB.

Of each archive NAME the file NAME.list has a line for each entry: its date in UTC, its
size or what it is, and its name, with a tab between them.
"""

import ctypes
import os
import re
import subprocess
import sys
import tarfile
import tempfile
import time
import zipfile

HERE = os.path.dirname(os.path.abspath(__file__))
os.environ.update(LC_ALL="C.UTF-8", TZ="UTC")
time.tzset()
ENV = dict(os.environ)
WHEN = 1_700_000_001
HUGE = 9_000_000_000
# Of the start of an archive that is too large to keep.
HEAD = 4096


def run(*args, cwd=None):
    return subprocess.run(args, cwd=cwd, env=ENV, check=True, stdout=subprocess.PIPE).stdout


def write(name, data):
    with open(os.path.join(HERE, name), "wb") as f:
        f.write(data)


def tree():
    """The files that go into most archives, in the current directory."""
    os.makedirs("d/sub")
    for name, data in {
        "d/plain.txt": b"hello\n",
        "d/empty": b"",
        "d/ünï-日本.txt": b"x",
        "d/block": b"b" * 512,
        "d/" + "n" * 160: b"long",
        "old": b"o",
        "after": b"z",
    }.items():
        with open(name, "wb") as f:
            f.write(data)
    os.symlink("plain.txt", "d/link")
    os.link("d/plain.txt", "d/same")
    with open("sparse", "wb") as f:
        for at in range(2):
            f.seek(at * 5_000_000)
            f.write(b"D" * 512)
        f.truncate(8_000_000)
    with open("huge", "wb") as f:
        f.truncate(HUGE)
    for root, folders, files in os.walk(".", topdown=False):
        for name in folders + files:
            path = os.path.join(root, name)
            os.utime(path, (WHEN + 0.25,) * 2, follow_symlinks=False)
    os.utime("old", (-86401, -86401))


D = ["d/" + name for name in ["", "sub/", "plain.txt", "same", "empty", "link", "block"]]
WIDE = ["d/ünï-日本.txt", "d/" + "n" * 160]


def head(name, *args):
    with subprocess.Popen(args, stdout=subprocess.PIPE, stderr=subprocess.DEVNULL) as p:
        write(name, p.stdout.read(HEAD))
        p.kill()


def gnu_tars():
    def tar(name, *args):
        write(name, run("tar", "-b1", "--no-recursion", "--owner=u:0", "--group=g:0", "-cf", "-", *args))

    for kind in ["gnu", "oldgnu", "pax"]:
        tar(f"gnutar-{kind}.tar", f"--format={kind}", *D, *WIDE, "old", "after")
        tar(f"gnutar-{kind}-sparse.tar", "-S", f"--format={kind}", "sparse", "after")
        head(f"gnutar-{kind}-9GB.tar", "tar", f"--format={kind}", "-cf", "-", "after", "huge")
    for version in ["0.0", "0.1"]:
        tar(f"gnutar-pax-sparse-{version}.tar", "-S", "--format=pax", f"--sparse-version={version}", "sparse", "after")
    for kind in ["ustar", "v7"]:
        tar(f"gnutar-{kind}.tar", f"--format={kind}", *D, "after")
    tar("gnutar.tar.gz", "-z", *D, *WIDE, "after")


def other_tars():
    write("busybox.tar", run("busybox", "tar", "-cf", "-", "d", "after"))
    head("busybox-9GB.tar", "busybox", "tar", "-cf", "-", "after", "huge")
    tarfile.RECORDSIZE = 512
    for name, kind in [("pax", tarfile.PAX_FORMAT), ("gnu", tarfile.GNU_FORMAT)]:
        with tarfile.open(os.path.join(HERE, f"python-{name}.tar"), "w", format=kind) as t:
            t.add("d")
            t.add("old")
            t.add("after")
        info = tarfile.TarInfo("huge")
        info.size = HUGE
        write(f"python-{name}-9GB.tar", info.tobuf(kind) + bytes(512))
    with open("main.go", "w") as f:
        f.write(GO)
    run("go", "run", "main.go", os.path.join(HERE, "go.tar"), os.path.join(HERE, "go-9GB.tar"))


GO = """package main
import ("archive/tar"; "os"; "strings"; "time")
func main() {
	f, _ := os.Create(os.Args[1])
	w := tar.NewWriter(f)
	for _, h := range []tar.Header{
		{Name: "plain", Mode: 0644, Size: 2, ModTime: time.Unix(1700000001, 0)},
		{Name: "dir/", Typeflag: tar.TypeDir, Mode: 0755},
		{Name: strings.Repeat("n", 180), Mode: 0644, Size: 2},
		{Name: "time", Size: 2, ModTime: time.Unix(1700000001, 5), Format: tar.FormatPAX},
		{Name: "grün", Size: 2, Uid: 1 << 33},
	} {
		if err := w.WriteHeader(&h); err != nil { panic(err) }
		if h.Size > 0 { w.Write([]byte("hi")) }
	}
	w.Close()
	f, _ = os.Create(os.Args[2])
	w = tar.NewWriter(f)
	w.WriteHeader(&tar.Header{Name: "huge", Mode: 0644, Size: 9000000000})
	w.Write(make([]byte, 512))
}
"""


def libarchive():
    """bsdtar's formats, and macOS's `tar`."""
    lib = ctypes.CDLL("libarchive.so.13")
    for name in ["archive_write_new", "archive_entry_new", "archive_read_disk_new"]:
        getattr(lib, name).restype = ctypes.c_void_p

    def make(name, kind, paths, whole=True):
        a = ctypes.c_void_p(lib.archive_write_new())
        getattr(lib, "archive_write_set_format_" + kind)(a)
        lib.archive_write_set_bytes_per_block(a, 512)
        lib.archive_write_open_filename(a, os.path.join(HERE, name).encode())
        disk = ctypes.c_void_p(lib.archive_read_disk_new())
        for path in paths:
            entry = ctypes.c_void_p(lib.archive_entry_new())
            lib.archive_entry_copy_sourcepath(entry, path.encode())
            lib.archive_entry_copy_pathname(entry, path.encode())
            lib.archive_read_disk_entry_from_file(disk, entry, -1, None)
            if not whole:
                lib.archive_entry_sparse_clear(entry)
            lib.archive_write_header(a, entry)
            if not whole:
                lib.archive_write_data(a, bytes(512), ctypes.c_size_t(512))
            elif os.path.isfile(path) and not os.path.islink(path):
                with open(path, "rb") as f:
                    data = f.read()
                lib.archive_write_data(a, data, ctypes.c_size_t(len(data)))
        if whole:
            lib.archive_write_close(a)
        else:
            lib.archive_write_fail(a)
        lib.archive_write_free(a)

    import locale

    locale.setlocale(locale.LC_ALL, "C.UTF-8")
    paths = [path.rstrip("/") for path in D + WIDE]
    make("bsdtar.tar", "pax_restricted", [*paths, "old", "after"])
    make("bsdtar-gnutar.tar", "gnutar", [*paths, "old", "after"])
    make("bsdtar-sparse.tar", "pax_restricted", ["sparse", "after"])
    make("bsdtar-9GB.tar", "pax_restricted", ["huge"], whole=False)
    make("bsdtar-gnutar-9GB.tar", "gnutar", ["huge"], whole=False)
    make("libarchive.zip", "zip", paths)


def git():
    here = ["git", "-c", "user.name=t", "-c", "user.email=t@example.invalid", "-c", "core.hooksPath=/dev/null"]
    os.mkdir("repo")
    run("cp", "-r", "d", "repo")
    for command in [["init", "-q", "-b", "m"], ["add", "."], ["-c", "commit.gpgsign=false", "commit", "-qm", "x", "--date", str(WHEN)]]:
        subprocess.run([*here, *command], cwd="repo", check=True, env=dict(ENV, GIT_COMMITTER_DATE=f"{WHEN} +0000"))
    for kind in ["tar", "zip"]:
        write(f"git-archive.{kind}", run("git", "archive", f"--format={kind}", "HEAD", cwd="repo"))


def zips():
    def zipped(name, *args):
        path = os.path.join(HERE, name)
        if os.path.exists(path):
            os.remove(path)
        run("zip", "-q", "-y", *args[:1], path, *args[1:])

    zipped("infozip.zip", "-D", *D[2:], *WIDE, "after")
    zipped("infozip-folders-encrypted.zip", "-Psecret", "d/", "d/sub/", "d/plain.txt")
    # Without the fields that say the time in UTC.
    zipped("infozip-no-extra.zip", "-X", "d/plain.txt", "after")
    # From a pipe, so with zip64's records.
    with open(os.path.join(HERE, "infozip-pipe.zip"), "wb") as f:
        subprocess.run(["zip", "-q", "-fz", "-", "d/plain.txt"], stdout=f, check=True, env=ENV)
    with zipfile.ZipFile(os.path.join(HERE, "python.zip"), "w") as z:
        z.comment = b"PK\x05\x06, and a comment"
        z.write("d/plain.txt")
        z.write("d/ünï-日本.txt")
        with z.open("huge", "w", force_zip64=True) as f:
            f.write(b"not so")


def record(key, value):
    rest = len(key) + len(value) + 3
    length = rest + 1
    while length != rest + len(str(length)):
        length = rest + len(str(length))
    return f"{length} {key}={value}\n".encode()


def sparse_by_hand():
    """Sparse files in pax format 1.0 that no tar was found to write."""

    def member(name, size, kind, data):
        info = tarfile.TarInfo(name)
        info.size, info.type, info.mtime = size, kind, WHEN
        return info.tobuf(tarfile.USTAR_FORMAT) + data + bytes(-len(data) % 512)

    def tar(size, map_, *records):
        says = [("GNU.sparse.major", "1"), ("GNU.sparse.minor", "0"), ("GNU.sparse.name", "sparse"), ("GNU.sparse.realsize", "100000"), *records]
        pax = b"".join(record(*it) for it in says)
        data = map_ + bytes(-len(map_) % 512) + b"z" * 512
        return b"".join([
            member("x", len(pax), tarfile.XHDTYPE, pax),
            member("GNUSparseFile/sparse", len(data) if size is None else size, tarfile.REGTYPE, data),
            member("after", 0, tarfile.REGTYPE, b""),
            bytes(1024),
        ])

    short = b"1\n0\n512\n"
    write("hand-sparse-size.tar", tar(None, short, ("size", "1024")))
    long = b"0" * 1100 + short
    write("hand-sparse-long-line.tar", tar(None, long))


def empty_by_hand():
    """Entries that hold nothing and give a size all the same."""

    def header(name, size, kind, link=""):
        info = tarfile.TarInfo(name)
        info.size, info.type, info.linkname, info.mtime = size, kind, link, WHEN
        return info.tobuf(tarfile.USTAR_FORMAT)

    file = [header("file", 6, tarfile.REGTYPE), b"hello\n".ljust(512, b"\0")]
    sized = [
        header("d/", 4096, tarfile.DIRTYPE),
        header("hard", 6, tarfile.LNKTYPE, "file"),
        header("soft", 4, tarfile.SYMTYPE, "file"),
        header("char", 512, tarfile.CHRTYPE),
        header("block", 512, tarfile.BLKTYPE),
        header("fifo", 1024, tarfile.FIFOTYPE),
    ]
    after = [header("after", 0, tarfile.REGTYPE), bytes(1024)]
    write("hand-sizes-of-nothing.tar", b"".join([*file, *sized, *after]))
    # GNU's of a folder in a backup has the names in it.
    names = b"Yafter\0\0"
    folder = [header("d/", len(names), b"D"), names.ljust(512, b"\0")]
    write("hand-gnu-folder.tar", b"".join([*folder, *after]))
    # The one kind that may have contents, as POSIX has it.
    link = [header("hard", 6, tarfile.LNKTYPE, "file"), b"hello\n".ljust(512, b"\0")]
    write("hand-link-contents.tar", b"".join([*file, *link, *after]))


def big_sparse():
    with open("stored", "wb") as f:
        for _ in range(9 * 1024):
            f.write(b"x" * (1 << 20))
        f.truncate(10 << 30)
    os.utime("stored", (WHEN, WHEN))
    head("gnutar-pax-9GiB-sparse.tar", "tar", "-S", "--format=pax", "-cf", "-", "stored")
    os.remove("stored")


def tar_says(path):
    """What GNU tar lists, as far as it comes."""
    args = ["tar", "--utc", "--full-time", "--quoting-style=literal", "--show-stored-names", "-tvf", path]
    said = subprocess.run(args, env=ENV, stdout=subprocess.PIPE, stderr=subprocess.DEVNULL)
    for line in said.stdout.decode().splitlines():
        mode, _, size, day, clock, name = line.split(None, 5)
        name = re.split(" -> | link to ", name)[0]
        kinds = {"d": "folder", "l": "link", "h": "link", "c": "special", "b": "special", "p": "special"}
        what = kinds.get(mode[0], size)
        yield f"{day}T{clock[:8]}", what, name


def zipinfo_says(path):
    for line in run("zipinfo", "-T", "-s", "-h", path).decode().splitlines():
        found = re.match(r"(\S)\S+ +\S+ +\S+ +(\d+) \S+ \S+ (\d{8})\.(\d{6}) (.*)", line)
        if found is None:
            continue
        mode, size, day, clock, name = found.groups()
        what = {"d": "folder", "l": "link"}.get(mode, size)
        day = f"{day[:4]}-{day[4:6]}-{day[6:]}"
        yield f"{day}T{clock[:2]}:{clock[2:4]}:{clock[4:]}", what, name


def lists():
    for name in sorted(os.listdir(HERE)):
        path = os.path.join(HERE, name)
        says = {".tar": tar_says, ".gz": tar_says, ".zip": zipinfo_says}
        said = says.get(os.path.splitext(name)[1])
        if said is not None:
            lines = "".join("\t".join(line) + "\n" for line in said(path))
            write(name + ".list", lines.encode())


def main():
    with tempfile.TemporaryDirectory() as scratch:
        os.chdir(scratch)
        tree()
        gnu_tars()
        other_tars()
        libarchive()
        git()
        zips()
        sparse_by_hand()
        empty_by_hand()
        if "--big" in sys.argv[1:]:
            big_sparse()
        lists()
        os.chdir(HERE)


main()
