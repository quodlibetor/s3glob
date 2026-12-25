# Renders static/s3glob.gif. Run through `mise run demo ls`, which puts the
# freshly built target/release/s3glob first on PATH.
Output static/s3glob.gif

Set Shell "bash"
Set FontSize 20
Set Width 1900
Set Height 900
Set Padding 20
Set Theme "Catppuccin Mocha"
Set TypingSpeed 40ms
Set WaitTimeout 120s

Hide
Type `export PS1='$ '` Enter
Type "clear" Enter
Show

Sleep 500ms
# Every NEXRAD radar's scan near 23:58 UTC on the day of the 2013 Moore tornado.
Type `s3glob ls --no-sign-request 's3://unidata-nexrad-level2/2013/05/20/K*/*_2358*'`
Sleep 500ms
Enter
Wait+Screen@120s /Matched [0-9]+ objects/
Sleep 4s
