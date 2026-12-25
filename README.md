# s3glob

s3glob is a fast aws s3 list implementation that basically obeys standard unix
glob patterns.

In my experience (on an ec2 instance) s3glob can list 10s of millions of files
in about 5 seconds, where I gave up on `aws s3 ls` after 5 minutes.

![s3glob in action](./static/s3glob.gif)

## Status

s3glob is basically complete. It does all the things I need. If you have any
feature requests or bug reports please open an issue.

## Usage

These two commands are equivalent:

```bash
s3glob ls "s3://my-bucket/a*/something/1*/other/*"
s3glob ls      "my-bucket/a*/something/1*/other/*"
```

Output is in the same format as `aws s3 ls`, but you can change it with the `--format` flag.
For example, this will output just the `s3://<bucket>/<key>` for each object:

```bash
s3glob ls -f "{uri}" "s3://my-bucket/a*/something/1*/other/*"
```

You can also download objects:

```bash
s3glob dl "s3://my-bucket/a*/something/1*/other/*" my-local-dir
```

Local paths keep the directories that tell objects apart, so two objects with the same filename
don't normally overwrite each other. They can with `--flatten`, and where keys differ only by a doubled
slash (`a/b/c` and `a/b//c`): the file written last wins, without a warning.
By default the directories before the first glob are left out: `logs/2024-*/a*` saves
`logs/2024-01/abc` as `2024-01/abc`, and `foo*` saves `foobar` under its full name.
See `s3glob dl --help` to configure exactly how local paths are created.
A key whose local path contains `..` or is absolute, so that it could land outside the directory, is not
downloaded: it is reported as an error, and the other downloads go on.

To explore a bucket interactively, give `s3glob tui` the same argument. A glob
is put in the pattern box and runs at once; a bare bucket opens with an empty box:

```bash
s3glob tui "s3://my-bucket/a*/something/"
s3glob tui my-bucket
```

`s3glob tui` alone opens on a box to type the bucket in, or the bucket and a glob, above
the searches of earlier runs. Press Enter or click Open to open what you typed; while it
connects, Esc or the same button, which then says Stop, gives up. To run an earlier search
again, click it, or go to it with the arrows and press Enter. "Sign in with" (Tab, then ← and →),
in the desktop app the list beside Open, chooses the credentials: AWS's default ones, a profile of `~/.aws`, or none, for a public
bucket. "Options" has the rest: the endpoint of an S3-compatible store, the region, and the
delimiter. A search you pick brings back the sign-in and the options it was run with, but
s3glob asks before it sends anything to an endpoint that you haven't chosen yourself.

F1, or `?` outside a text box, shows some example patterns and what the keys do, in both apps; so does
a click on "Help".

If you don't know the bucket's name, Ctrl-L lists the buckets of the account you sign in to, in
place of the earlier searches; so does a click on "List buckets". Type part of a name to narrow the
list, then pick a bucket to open it. Ctrl-L again brings the searches back. Some credentials may open
a bucket but not list them: then type its name.

In an open bucket, Ctrl-O or a click on "Back" at the bottom right returns to that screen,
filled in with what was open, so that you can change an option or open another bucket. It asks
first if that would stop a download or clear marked files. Opening the bucket again lists it
afresh. In the desktop app "Back" is beside the pattern box, and on a Mac the key is Cmd-O.

![s3glob tui in action](./static/s3glob-tui.gif)

To look inside a file before you download it, select it in the results and press `p`,
or click "Preview" beside the results. The first 64 kB of a text show, and of a
gzip's text, unpacked; of any other file, what it is, its size and its date. The desktop app
also shows a PNG, JPEG, GIF (its first frame) or WebP of up to 16 MB. Each look sends S3 one
request, or two for an image of more than 64 kB or an archive, or three for some zips, and
nothing of the file is kept. The arrows, Page Up, Page Down, Home, End and the
wheel scroll, and Esc or a click on "Close" goes back. In the desktop app you can select the
text with the mouse and copy it.

A zip, a tar and a tar.gz list the files in them, with each one's size and date. A look reads at
most 16 MB for that. When that isn't all of it, the preview says so and offers to read on:
Ctrl-R, or a click on "List all", which says how much it would read. In the desktop app
Ctrl-R, or a click on "View anyway", shows an image past its limit the same way. Esc, or a click
on "Stop", stops the reading and keeps what is there.

`d`, or a click on "Download", opens the download sheet for the file in the preview. Enter there
downloads it.

To download what matched, press Tab then Enter in the pattern box, `d` in the
results or the history, or click the Download button. A sheet opens with what
will be saved, where, and the first local paths; Enter starts. While a listing
is still running you can take the matches so far or also those still to come. To
starts as `.`, the directory you are in. A desktop app that wasn't started from a
command line starts it as your Downloads folder instead (on Windows that includes
typing `s3glob-gui`; `s3glob gui` starts it as `.`). Existing files of the same
name are overwritten. The query's
entry in the history shows the progress: `x` there cancels, which keeps the
files that are complete. `q` asks before it stops a running download, and so does closing the desktop
app's window.

To pick files one by one, from as many searches as you like, press Space on each
in the results, or Shift+Up and Shift+Down over a run of them; a click left of
the date does the same. Marked files show a `*`, stay marked when you search for
something else, and are counted on the results' bottom border. `d` then offers
"3 marked". The history's first entry is the marked files: Enter there lists
them, where Space unmarks one, and `d` downloads them all. Esc, twice, in the
results clears every mark. Downloading leaves them marked.

The history starts with the queries you ran on the same bucket before, newest
first, below the ones of this session. Enter puts one in the pattern box and `r`
runs it, which asks S3 again: what a query found isn't stored. Each query that
matched something is, with its bucket, endpoint, region, delimiter, time and match count,
whether the bucket went in the path or the host name, whether `?` matches the delimiter,
and how you signed in, a profile's name included, but never a credential. A query you picked from a
result holds that file's key. They are in
`s3glob/queries.jsonl`, under `$XDG_STATE_HOME`, or else `~/.local/state` on Linux,
`~/Library/Application Support` on macOS and `%LOCALAPPDATA%` on Windows. Delete
the file, and `queries.old.jsonl` beside it, to forget them. To neither show nor
store any, use `--no-history` or set `S3GLOB_HISTORY=false`. `s3glob gui` shares
this history.

What you paste is text for the box you are in, and never a key: its line ends are
dropped, and none of them is an Enter. There are two exceptions. A terminal without
bracketed paste, such as the Windows console, sends a paste as if you typed it. And a text
that itself holds the sequence that ends a paste, `ESC[201~`, ends there, and the rest acts
as keys, unless your terminal takes the sequence out, as most do. s3glob can't tell. A text
box takes at most 4,096 bytes, four times as long as an S3 key can be. An argument can be
longer.

In the results and the history, click a row to select it, turn the wheel to
scroll, and drag to select text, which is copied when you let go. The wheel
leaves the selected row selected, on screen or not: the arrows and the paging
keys move from it, and a key that acts on it, such as Space or Enter, first
brings it back into view and acts on the next press. Hold Shift
(Option in iTerm2) to use the terminal's own mouse instead: Shift+drag selects
anything on the screen, and a middle click pastes only with Shift.

The text goes to `xclip`, `xsel`, `wl-copy`, `pbcopy` or `clip.exe` if there is
one, and otherwise to your terminal as an OSC 52 escape sequence, as it does
over SSH without X forwarding. If a copy doesn't arrive:

- Set `TUI_PANEL_SELECT_CLIPBOARD` to choose the way: `osc52`, `x11`, `wayland`,
  `auto`, or `none` to never copy. `osc52` helps when `DISPLAY` is stale, as in a
  tmux session you reattached from another machine.
- In tmux, OSC 52 needs `set -g allow-passthrough on` where s3glob runs. When you
  SSH from inside a local tmux, that tmux needs `set -g set-clipboard on`.

s3glob finds your AWS credentials as the AWS CLI does: in the environment, in
`~/.aws` (SSO included), or from the machine's role. If your profile has a
`credential_process`, s3glob runs that program, which has a minute to answer, and
never shows what it prints. It can ask you for something in the terminal, for which
`s3glob tui` gives the terminal back until the bucket has opened. A window has no
terminal to give: there it can ask by a dialog or in a browser. `--no-sign-request`
uses no credentials.

The region that S3 is asked in first is the first of these that is set: `--region`, or
the Region field of an app's options; `AWS_REGION`; `AWS_DEFAULT_REGION`; the `region` of your
profile, or of its `source_profile`; and else `us-east-1`. S3 then says where the bucket is,
but only within a partition, so a bucket in China or GovCloud needs a region of theirs here. A
store that isn't AWS's may take only its own name for a region: if you have `AWS_REGION`
set for AWS, give such a store its own with `--region`.

TLS certificates are verified using your OS's trust settings (via `rustls-platform-verifier`).
To use the AWS SDK's built-in verifier instead, set `S3GLOB_PLATFORM_TLS=false`. s3glob
then waits without limit for a server that takes a request and never answers it.

### Installation

s3glob is two programs, and you can install either or both. The command line, `s3glob`, has `ls`,
`dl` and the terminal app, `s3glob tui`. The desktop app, `s3glob-gui`, does what `s3glob tui`
does, in a window.

| You have | Command line | Desktop app |
| --- | --- | --- |
| a Mac with Homebrew | `brew install quodlibetor/tap/s3glob` | `brew install --cask quodlibetor/tap/s3glob-gui` |
| a Mac without it | [the shell script](#the-command-line) | [`s3glob-gui-macos.dmg`](https://github.com/quodlibetor/s3glob/releases/latest/download/s3glob-gui-macos.dmg) |
| Windows, x64 | [the PowerShell script](#the-command-line), or [the `.msi`](https://github.com/quodlibetor/s3glob/releases/latest/download/s3glob-x86_64-pc-windows-msvc.msi) | [its own `.msi`](https://github.com/quodlibetor/s3glob/releases/latest/download/s3glob-gui-x86_64-pc-windows-msvc.msi) |
| Linux, x86_64 | [the shell script](#the-command-line), or Homebrew as on a Mac | [the AppImage](https://github.com/quodlibetor/s3glob/releases/latest/download/s3glob-gui-linux-x86_64.AppImage) |
| Linux, arm64 | [the shell script](#the-command-line), or Homebrew as on a Mac | [build it](#the-desktop-app) |

If you don't know which: on a server, or over SSH, you want the command line.

#### Updating

| You installed it with | Update it with |
| --- | --- |
| the shell or PowerShell script | `s3glob self-update` |
| Homebrew | `brew upgrade quodlibetor/tap/s3glob`, and `brew upgrade --cask quodlibetor/tap/s3glob-gui` for the desktop app |
| an `.msi`, the `.dmg` or the AppImage | the same file from the [newest release](https://github.com/quodlibetor/s3glob/releases/latest) |
| cargo | the same `cargo install` command again |

`s3glob self-update` replaces the command line with the newest release, and never installs a prerelease. If one of
the scripts didn't install the copy you run, it changes nothing and says how to update it. It
doesn't update the desktop app. No other command looks for a new version. If your s3glob has no
`self-update` yet, run the script again.

On Windows, an update that is interrupted can leave you without `s3glob.exe`. Run the
[PowerShell script](#the-command-line) again to put it back.

#### The command line

On macOS and Linux:

```bash
curl --proto '=https' --tlsv1.2 -LsSf https://github.com/quodlibetor/s3glob/releases/latest/download/s3glob-installer.sh | sh
```

On Windows:

```powershell
powershell -ExecutionPolicy ByPass -c "irm https://github.com/quodlibetor/s3glob/releases/latest/download/s3glob-installer.ps1 | iex"
```

Both put `s3glob` in `~/.cargo/bin`, or in `$CARGO_HOME/bin` if you have set that, and put the
directory on your PATH. You don't need Rust.

To build it yourself:

```console
cargo install --git https://github.com/quodlibetor/s3glob s3glob --locked
```

#### The desktop app

![the s3glob desktop app in action](./static/s3glob-gui.gif)

`s3glob-gui my-bucket`, or `s3glob gui my-bucket` if you have the command line too, shows what
`s3glob tui` shows, in a window, and takes
the same keys, clicks and wheel. Without a bucket, as when you open the app by a
click, it lets you type one, choose the credentials to use, list your buckets, and open a
bucket or a recent search with one click.

- **macOS 12 and newer:** Homebrew's cask also puts `s3glob-gui` on your PATH. From the `.dmg`,
  drag the app to Applications.
- **Windows, x64:** the `.msi` adds s3glob to the Start menu and `s3glob-gui` to your PATH.
- **Linux, x86_64:** make the AppImage executable
  (`chmod +x`) and run it. It needs glibc 2.35 or newer (Ubuntu 22.04, Debian 12,
  Fedora 36), a graphics driver with Vulkan or OpenGL ES, and FUSE's `fusermount3` or
  `fusermount`; without FUSE, start it with `--appimage-extract-and-run`.

`s3glob gui` starts the program `s3glob-gui`, which has to be beside `s3glob` or on
your PATH. Windows' installer and Homebrew's cask see to that. On Linux give the AppImage that
name; for the Mac's disk image link to the one in the app:

```console
ln -s /Applications/s3glob.app/Contents/MacOS/s3glob-gui ~/.local/bin/s3glob-gui
```

Or build it yourself:

```console
cargo install --git https://github.com/quodlibetor/s3glob s3glob-gui --locked
```

On Linux the build needs the development files of wayland, xkbcommon and
fontconfig (`libwayland-dev libxkbcommon-dev libfontconfig-dev` on Debian and
Ubuntu). It opens windows under Wayland; add `--features x11`, and
`libxkbcommon-x11-dev`, for X11 too.

Its text boxes have your system's own editing keys: to move and delete by
character, by word and to either end, to select with Shift, to undo and redo, and
to copy, cut and paste. The emacs and shell keys work beside them (`C-a`, `C-e`,
`C-w`, `C-k`, `M-b` and the rest) wherever the system has no other use for the key:

- Ctrl-A selects everything on Windows. On Linux it goes to the start of the line,
  and Ctrl-/ selects everything. On a Mac Cmd-A selects everything, and Ctrl-A goes
  to the start.
- Ctrl-K deletes to the end of the line and puts that on the clipboard. Ctrl-Y puts
  it back, but on Windows, where it is redo.
- A double click selects a word and a triple click everything; dragging selects,
  Shift-click extends, and the right button opens a menu.
- Dead keys and input methods work under Wayland. Nobody has tried them on the
  other systems yet.

Outside a text box, copying copies the selected result's key. Ctrl-C never quits the
window as it does the TUI.

### Syntax

Glob syntax supported:

- `*` matches any number of non-delimiter characters. The default delimiter is `/`.
  A `*` that is a whole path component (between delimiters, or at the
  start or end of the pattern) matches at least one character, as in a
  shell: `foo/*` matches what is inside `foo/`, not `foo/` itself, and
  `a/*/b` does not match `a//b`. A `*` inside a component (`a*`, `*.txt`)
  may still match nothing.
- `?` matches any single character. By default this includes the
  delimiter; pass `--no-cross-delim` to restrict `?` to a single
  segment.
- `[abc]`/`[!abc]` matches any single character in/not in the set. By
  default the negated form `[!abc]` may also match the delimiter; pass
  `--no-cross-delim` to keep it single-segment.
- `[a-z]`/`[!a-z]` matches any single character in/not in the range,
  with the same `--no-cross-delim` rule for the negated form.
- `{a,b,c}` matches any of the comma-separated options (but nested globs are not
  supported). Empty alternatives are allowed: `{a,}` matches either `a` or
  the empty string. A pattern without `**` that matches the empty string
  lists the folder with an empty name, shown as just the delimiter, if any
  key starts with it.
- `**` matches any number of characters, including the delimiter. At a `**`,
  `s3glob` discovers sub-prefixes via a bounded breadth-first walk so it can
  list them in parallel; if your bucket shape isn't suited to that, pass
  `--no-recursive-auto-parallel` to skip the walk.
- A pattern (or any brace alternative) ending in `/` implicitly matches
  everything inside that directory: `s3glob ls 'foo/'` lists what is inside
  `foo/`, like `foo/*`. To name the directory `foo/` itself, use `foo`.

To match one of `*`, `?`, `[` or `{` itself, put it in brackets: `a[*]b`
matches `a*b`, and `[[]a]` matches `[a]`. Brackets are the only escape: a
backslash is an ordinary character. Inside braces every character but `,` and
`}` is already plain, so `{a*b,c}` matches `a*b` or `c`.

`--delimiter` takes any one character. If it is one of those four it keeps its
glob meaning, and in brackets it is the delimiter: with `--delimiter '*'`,
`logs[*]a*` matches `logs*abc`, as `logs/a*` matches `logs/abc` with the
default.

### Differences from standard glob and globset

`s3glob`'s syntax overlaps with traditional Unix glob, but with a few
intentional deviations driven by the S3-listing model:

- **`**` works anywhere, not only as a path component.** Most glob
  implementations require `**` to stand alone between delimiters (e.g.
  `a/**/b`). In `s3glob`, `**` compiles to "any chars including the
  delimiter" wherever it appears: `a**b` matches `a/x/y/b`, and `{x,y}**`
  matches anything starting with `x` or `y`.
- **Negated character classes and `?` can be made single-segment.** By default
  `?` matches any character, and `[!a]` matches any non-`a` character including
  the delimiter. Pass `--no-cross-delim` (or set `S3GLOB_CROSS_DELIM=false`) to
  restrict `[!a]` to a single segment. A future major version will flip this
  default to single-segment.
- **Empty brace alternatives are first-class.** `{a,}`, `{,a}`, and
  `{a,,b}` are all valid; the empty alt matches the empty string. Many
  glob implementations reject these.
- **Trailing `/` is "match everything inside this directory".** Pattern
  `foo/` is internally rewritten to `foo/*`-equivalent.

### Algorithm and performance implications

The tl;dr is that, up until the point a pattern has a `**` in it, `s3glob` will
search within directories filtering by any constants in the pattern to reduce
the number of objects that need to be scanned:

- fastest: `bucket/a*/b*/**`
- fast: `bucket/*a*/*b*/**`
- full scan: `bucket/**a**/b**`

AWS S3 allows us to enumerate objects within a prefix, but it does not natively
allow any filtering. `s3glob` works around this by enumerating prefixes and
matching them recursively against the provided glob pattern.

I have observed s3glob to be able to list hundreds of thousands of objects in a
couple of seconds from within an ec2 instance.

A `**` is where prefix-narrowing ends — segments after it can't be turned
into prefix filters. But `s3glob` still tries to parallelize the recursive
listing itself: at the `**`, it walks one directory level at a time with
delimiter-aware `LIST` calls and then scans the discovered sub-prefixes
concurrently. For buckets with a broad subtree under `**` this turns a
single-stream recursive list into a parallel scan. For buckets with extremely
wide it can cost extra `LIST` calls without much payoff. Pass
`--no-recursive-auto-parallel` to force `**` to immediately become a serial
list.

What this means in general is that, if you have a keyspace that looks like:

```
2000_01_01-2024_12_31/a-z/0-999/OBJECT_ID.txt
```

where each `-` represents the values in between, then you can roughly determine
how many objects S3Glob will need to list by multiplying the number of
values in each range. Adding a filter can reduce that number.

Some example approximate numbers:

| Pattern | Approximate number of objects | Reason |
|---------|--------------------------------|--------|
| `s3glob ls 2000_01_01/a/*/OBJECT_ID.txt` | 1,000 | 0-999 = 1000 |
| `s3glob ls 2000_01_01/[abc]/*/OBJECT_ID.txt` | 3,000 | (a + b + c) * 0-999 = 3 * 1000 |
| `s3glob ls 2000_01_01/*/*/OBJECT_ID.txt` | 26,000 | a-z * 0-999 = 26 * 1000 |
| `s3glob ls 2000_01_01/[!xyz]/*/OBJECT_ID.txt` | 23,026 | (list all of a-z) = 26 => (filter out x,y,z) => 23 * 1,000 = 23,000 |
| `s3glob ls 2000_01_*/*/*/OBJECT_ID.txt` | 806,000 | 01-31 * a-z * 0-999 = 31 * 26 * 1000 |

## Copying

All code is available under the MIT or Apache 2.0 license, at your option.

## Development

### Performing a release

See [RELEASING.md](RELEASING.md).
