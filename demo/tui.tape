# Renders static/s3glob-tui.gif. Run through `mise run demo tui`, which puts
# the freshly built target/release/s3glob first on PATH.
#
# Every wait is on screen content, so a slow network still records the
# finished result. The drill-down goes to a radar with exactly one 23:58
# scan, which not every radar has, so the download is a single file.
Output static/s3glob-tui.gif

# A demo neither shows the history of who records it nor adds to it.
Env S3GLOB_HISTORY "false"

Set Shell "bash"
Set FontSize 20
Set Width 1900
Set Height 900
Set Padding 20
Set Theme "Catppuccin Mocha"
Set TypingSpeed 60ms
Set WaitTimeout 120s

Hide
Type `export PS1='$ '` Enter
# Downloads go to the directory s3glob was started in.
Type `D=$(mktemp -d); cd "$D"` Enter
Type "clear" Enter
Show

Sleep 500ms
# The glob is pre-filled and runs at once, as with `ls`.
Type `s3glob tui --no-sign-request 's3://unidata-nexrad-level2/2013/05/20/K*/*_2358*'`
Sleep 500ms
Enter
Wait+Screen /27 matches/
Sleep 2s

# Walk down into the matches, then back up to the pattern.
Down
Sleep 400ms
Down
Sleep 400ms
Down
Sleep 1500ms
Up
Up
Up
Up
Sleep 500ms

# Widen the pattern to the radars themselves.
Backspace 8
Wait+Screen /PRE /
Sleep 2500ms

# Narrow to one radar, go down to it, and Tab drills into it.
Type "TLX"
Wait+Screen /Results: .*K\*TLX · 1 /
Sleep 1s
Down
Sleep 1s
Tab
Wait+Screen /_V0[67]\.gz/
Sleep 2500ms

# Back to the pattern, and narrow to the 23:58 scan.
Up
Sleep 500ms
Backspace
Type "*_2358*"
Sleep 500ms
Enter
Wait+Screen /Results: .*KTLX\/\*_2358\* · 1 /
Sleep 2500ms

# Download that one file: the sheet opens filled in, and Enter starts.
Tab
Sleep 800ms
Enter
Sleep 3s
Enter
Wait+Screen /saved 1 file/
Sleep 2500ms

# That moved to the history; recall the first search from there.
Down
Sleep 500ms
Down
Sleep 500ms
Down
Sleep 500ms
Down
Sleep 1500ms
Enter
Sleep 1500ms
Enter
Wait+Screen /Results: .*K\*\/\*_2358\* · 27/
Sleep 4s

# Quit, and the file is there.
Down
Sleep 500ms
Type "q"
Sleep 1s
Type "find . -type f"
Sleep 300ms
Enter
Sleep 4s

Hide
Type `cd / && rm -r "$D"` Enter
Sleep 500ms
