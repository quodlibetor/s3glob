# Renders static/s3glob-tui.gif. Run through `mise run demo tui`, which puts
# the freshly built target/release/s3glob first on PATH.
#
# Every wait is on screen content, so a slow network still records the
# finished result. Which radar the drill-down lands on depends on the order
# S3 answers in; every radar has a 23:58 scan, so the rest of the tape does
# not care.
Output static/s3glob-tui.gif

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

# Down to a radar, Tab drills into it.
Down
Sleep 400ms
Down
Sleep 400ms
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
Wait+Screen /Results: .*_2358\* · [0-9]/
Sleep 2500ms

# History: Shift+Tab jumps there; recall the first search.
Shift+Tab
Sleep 1500ms
Down
Sleep 800ms
Down
Sleep 800ms
Down
Sleep 1500ms
Enter
Sleep 1500ms
Enter
Wait+Screen /Results: .*K\*\/\*_2358\* · 27/
Sleep 4s
