# Changelog

## [0.5.0](https://github.com/quodlibetor/s3glob/compare/vtry-windows-2...v0.5.0) - 2026-12-27

### 🚀 Features

- s3glob self-update runs the newest release's installer (task gui/012) by [@quodlibetor](https://github.com/quodlibetor) in [d792de4](https://github.com/quodlibetor/s3glob/commit/d792de40fc64ae691611143e300a71f8045bfa4d)
- Sign in with lists the profiles in alphabetical order (task gui/010) by [@quodlibetor](https://github.com/quodlibetor) in [b97b3db](https://github.com/quodlibetor/s3glob/commit/b97b3db6ff6fd252633eab4384658328612665ab)
- the window's lists of choices are gpui-component's Select (task gui/010) by [@quodlibetor](https://github.com/quodlibetor) in [1a54694](https://github.com/quodlibetor/s3glob/commit/1a54694f33529ea14eae5e8c4fd2660323d3a0f8)
- every download carries the licences of the code in it (task gui/014) by [@quodlibetor](https://github.com/quodlibetor) in [c663739](https://github.com/quodlibetor/s3glob/commit/c663739525880a1b574febca2a5b5fac5ccaf93f)
- an open bucket shows the settings in force after its name (task gui/007) by [@quodlibetor](https://github.com/quodlibetor) in [782d57b](https://github.com/quodlibetor/s3glob/commit/782d57bbb4b50e51cfe747acec551349229469d5)
- a search in the history brings back the settings it ran with (task gui/007) by [@quodlibetor](https://github.com/quodlibetor) in [01134e8](https://github.com/quodlibetor/s3glob/commit/01134e8438d4303809f77a9e0d7c5d5b598d6939)
- Ctrl-O goes back from an open bucket to the start screen (task gui/015) by [@quodlibetor](https://github.com/quodlibetor) in [c9eb5cd](https://github.com/quodlibetor/s3glob/commit/c9eb5cd07ceaeea57ff329e4068f8d08c97c3751)
- a Back button goes from an open bucket to the start screen in the window (task gui/015) by [@quodlibetor](https://github.com/quodlibetor) in [8c72dba](https://github.com/quodlibetor/s3glob/commit/8c72dbad3c2045051f25d922563dd5790c09ff32)
- a paste in the TUI is plain text, read to its end, and a box takes at most 4 KB (task gui/016) by [@quodlibetor](https://github.com/quodlibetor) in [505c734](https://github.com/quodlibetor/s3glob/commit/505c7341068daa17fa3bdb28c93698e83a46fb29)
- the window's questions have buttons, and the TUI's answers take a click (task gui/017) by [@quodlibetor](https://github.com/quodlibetor) in [2387531](https://github.com/quodlibetor/s3glob/commit/23875313b88ad84348e1172f84b46c4f7234e158)
- the region comes from AWS_REGION or the profile when --region isn't given (persistence task 061) by [@quodlibetor](https://github.com/quodlibetor) in [83f9ed0](https://github.com/quodlibetor/s3glob/commit/83f9ed0adfc074b331cdb230250b4d4c4d86831f)
- what a file's first bytes are, and its text as rows that are safe to draw (task gui/019) by [@quodlibetor](https://github.com/quodlibetor) in [5d1e9a9](https://github.com/quodlibetor/s3glob/commit/5d1e9a94577e15bbb6908a6ce83f39be935321f3)
- Ctrl-L or a click shows what is in a file in the TUI, before it is downloaded (task gui/019) by [@quodlibetor](https://github.com/quodlibetor) in [6cfc836](https://github.com/quodlibetor/s3glob/commit/6cfc836af7d16358780e3f36d69265f92eab2eef)
- Ctrl-L on the start screen lists the account's buckets, to pick one (task gui/018) by [@quodlibetor](https://github.com/quodlibetor) in [8837a18](https://github.com/quodlibetor/s3glob/commit/8837a189fbda8d95df33fd136c7017d4b489de89)
- the window has a button that lists the account's buckets (task gui/018) by [@quodlibetor](https://github.com/quodlibetor) in [d6b37b2](https://github.com/quodlibetor/s3glob/commit/d6b37b2f70cacea3c73f98967804b3c42e8da07e)
- Ctrl-L or a click on Preview shows what is in a text in the window, before it is downloaded (task gui/019) by [@quodlibetor](https://github.com/quodlibetor) in [f40d241](https://github.com/quodlibetor/s3glob/commit/f40d241ed9bdb1fea6dd91ecab0cb7f01f4c8da5)
- the window shows a PNG, JPEG, GIF or WebP before it is downloaded (task gui/019) by [@quodlibetor](https://github.com/quodlibetor) in [12aaad9](https://github.com/quodlibetor/s3glob/commit/12aaad91b2e2b97a590c5ae32ca1ad9ae0ac729a)
- the window's key hints name Ctrl-L, and Download is dimmed under a preview (task gui/019) by [@quodlibetor](https://github.com/quodlibetor) in [eac7470](https://github.com/quodlibetor/s3glob/commit/eac7470da5c2b38c6be4451ecb9760a403588edb)
- a preview lists what is in a zip, a tar or a tar.gz (task gui/020) by [@quodlibetor](https://github.com/quodlibetor) in [7fa4060](https://github.com/quodlibetor/s3glob/commit/7fa40602f54d6ed8164337961417d80ce658e787)
- a preview reads on past its limits when asked, and offers the download (task gui/020) by [@quodlibetor](https://github.com/quodlibetor) in [9476fb6](https://github.com/quodlibetor/s3glob/commit/9476fb652f9827af3c50dd43de39207b27bd4d76)
- a search in an app that got no answer names what is missing, and how much more (persistence task 062) by [@quodlibetor](https://github.com/quodlibetor) in [bb01901](https://github.com/quodlibetor/s3glob/commit/bb019014a5b80c85c61212c68e2b6701b249b80c)
- each run keeps a record of what its requests wait for, with one decider of what to say (persistence task 062) by [@quodlibetor](https://github.com/quodlibetor) in [e6a999a](https://github.com/quodlibetor/s3glob/commit/e6a999a18ddf085d01950eafad7455fb26ed4509)
- a search, a download and the start screen say what they wait for: an answer, a slower S3, a slot or the sign-in program (persistence task 062) by [@quodlibetor](https://github.com/quodlibetor) in [2f81c4e](https://github.com/quodlibetor/s3glob/commit/2f81c4e990ae9a5b6d79010e0cffe744ee614847)
- the window lists what is in a zip or a tar, and has buttons to read on and to download (task gui/020) by [@quodlibetor](https://github.com/quodlibetor) in [17770ab](https://github.com/quodlibetor/s3glob/commit/17770ab8f38074e6087d09cb72cea98982d16e95)
- `p` previews a file in the results, and what is typed over a preview goes to the pattern box by [@quodlibetor](https://github.com/quodlibetor) in [0ea887f](https://github.com/quodlibetor/s3glob/commit/0ea887f5bc8918b5f88b8151785c09d3f314e2da)
- a help over the lists shows example patterns and the keys, by `?` and F1 by [@quodlibetor](https://github.com/quodlibetor) in [1435f6b](https://github.com/quodlibetor/s3glob/commit/1435f6b3ca03a93e80446d132533c7b1efbae264)
- the window shows the help in a popup beside the pattern box by [@quodlibetor](https://github.com/quodlibetor) in [75eac5f](https://github.com/quodlibetor/s3glob/commit/75eac5fe0585d7f60f0eef3d2fb795aa63c41775)
- a TUI, a desktop GUI, and the shared engine under them by [@quodlibetor](https://github.com/quodlibetor) in [#122](https://github.com/quodlibetor/s3glob/pull/122)

### 🐛 Bug Fixes

- the Windows lints and the Mac's test of an open list pass by [@quodlibetor](https://github.com/quodlibetor) in [484df2f](https://github.com/quodlibetor/s3glob/commit/484df2fe314394190771393e5167fe25879b88b5)
- a log level for everything is for s3glob too, and -q wins over -v (persistence task 058) by [@quodlibetor](https://github.com/quodlibetor) in [584c4e2](https://github.com/quodlibetor/s3glob/commit/584c4e2663080e225f449536b5761ff2e7fcf059)
- a held Esc or q doesn't answer what it asked, where repeats look like presses (task gui/017) by [@quodlibetor](https://github.com/quodlibetor) in [bd194db](https://github.com/quodlibetor/s3glob/commit/bd194db60026ed9c38e4b257930b3b49dd289045)
- a download of many files doesn't run out of open files (persistence task 063) by [@quodlibetor](https://github.com/quodlibetor) in [de38aee](https://github.com/quodlibetor/s3glob/commit/de38aeefb67fe77ab15f9dc2ed76638931e784a5)
- a server that never answers is given up on, in words (persistence task 060) by [@quodlibetor](https://github.com/quodlibetor) in [c715354](https://github.com/quodlibetor/s3glob/commit/c715354aee42df2500b0a2796dd026a7d5fc148b)
- a silent request lowers the parallelism only when the server is slow (persistence task 064) by [@quodlibetor](https://github.com/quodlibetor) in [16db053](https://github.com/quodlibetor/s3glob/commit/16db0537421e0a7c3d58644164f948d9c092f2d9)
- a silence that lasts ends a big download, and says what is missing (persistence task 064) by [@quodlibetor](https://github.com/quodlibetor) in [8e739c3](https://github.com/quodlibetor/s3glob/commit/8e739c301fad1fa9085f2ceb393e6bdf33f92cec)
- a narrow list keeps its names, and zeros in a link's contents are no end mark (task gui/020) by [@quodlibetor](https://github.com/quodlibetor) in [817e920](https://github.com/quodlibetor/s3glob/commit/817e9208bccc0e9d7b9537aa3db26f63e8723b15)
- macOS's sure limit of open files is declared only where it is used, so clippy passes for Windows (persistence task 065) by [@quodlibetor](https://github.com/quodlibetor) in [e82fef3](https://github.com/quodlibetor/s3glob/commit/e82fef372e11d6a0da00ea428630495bab7937fa)
- the window's sign-in control has no label and is as wide as its longest choice by [@quodlibetor](https://github.com/quodlibetor) in [56a556c](https://github.com/quodlibetor/s3glob/commit/56a556cd2234e0e4dd3bdcfa802bae12ade0d071)

### 📚 Documentation

- the README says what to install, and how each is updated (task gui/012) by [@quodlibetor](https://github.com/quodlibetor) in [c7dcf33](https://github.com/quodlibetor/s3glob/commit/c7dcf3326544d4d5da70dc05a1f38f0a1e406c44)
- design the way back from an open bucket to the start screen (task gui/015) by [@quodlibetor](https://github.com/quodlibetor) in [4202a52](https://github.com/quodlibetor/s3glob/commit/4202a527a14a3e5a15c943f1b0a27f7979f30527)
- the design of a region from the environment and ~/.aws (persistence task 061) by [@quodlibetor](https://github.com/quodlibetor) in [7a597a9](https://github.com/quodlibetor/s3glob/commit/7a597a9aea46e0bff778f912bccc59b0a920c76e)
- design the preview of a file in both apps (task gui/019) by [@quodlibetor](https://github.com/quodlibetor) in [4d1f29a](https://github.com/quodlibetor/s3glob/commit/4d1f29ad620f6d2d0f44a8e13ad2f8f11c638132)
- design the start screen's list of the account's buckets (task gui/018) by [@quodlibetor](https://github.com/quodlibetor) in [9c47400](https://github.com/quodlibetor/s3glob/commit/9c47400c1c077e47121c48b5ebf6408d6ba89524)
- design the list of what is in a zip or a tar, and a preview past its limits (task gui/020) by [@quodlibetor](https://github.com/quodlibetor) in [d456cb9](https://github.com/quodlibetor/s3glob/commit/d456cb91b78e8c2c917952b2539ee5686083c5ef)
- design what the apps say while a search or a download waits (persistence task 062) by [@quodlibetor](https://github.com/quodlibetor) in [3f50876](https://github.com/quodlibetor/s3glob/commit/3f50876c7f737e56826d6dfc8c6e8d90df15ae86)
- the README shows the desktop app, and `mise run demo gui` records it by [@quodlibetor](https://github.com/quodlibetor) in [03bb605](https://github.com/quodlibetor/s3glob/commit/03bb605e49ad1c96e48af7c43ac808813b1e0240)

### 🧪 Testing

- nothing compares the two apps any more (task gui/010) by [@quodlibetor](https://github.com/quodlibetor) in [3b7f134](https://github.com/quodlibetor/s3glob/commit/3b7f1345ce5dfef29ef8d8104c8495969a5beb7f)

### ⚙️ Miscellaneous Tasks

- a release submits the Windows installers to winget, once that is turned on (task gui/013) by [@quodlibetor](https://github.com/quodlibetor) in [ff51637](https://github.com/quodlibetor/s3glob/commit/ff51637348bffa996c1c1401c378e55054d3e904)
- the AWS SDK is at its newest release, with the defaults it had for credentials that can't be renewed (persistence task 065) by [@quodlibetor](https://github.com/quodlibetor) in [4f8c24d](https://github.com/quodlibetor/s3glob/commit/4f8c24dae2eb991950443a495fa2d249523b0d14)
- every dependency that has a compatible newer release is at it (persistence task 065) by [@quodlibetor](https://github.com/quodlibetor) in [3ccd2c0](https://github.com/quodlibetor/s3glob/commit/3ccd2c03a5314aa767b94c1863b72458f5141fce)
- dirs is at version 7 (persistence task 065) by [@quodlibetor](https://github.com/quodlibetor) in [ef2878e](https://github.com/quodlibetor/s3glob/commit/ef2878e12cd391dce341df073db052a9adc41743)
- signal-hook is at version 0.4 (persistence task 065) by [@quodlibetor](https://github.com/quodlibetor) in [0605b87](https://github.com/quodlibetor/s3glob/commit/0605b873bd6a7415fa4e2a8d9f52a6e6de924fe6)
- itertools is at version 0.16 (persistence task 065) by [@quodlibetor](https://github.com/quodlibetor) in [074da49](https://github.com/quodlibetor/s3glob/commit/074da49981b30c509a851f2dec16fc922265444b)
- parking_lot is at version 0.13 (persistence task 065) by [@quodlibetor](https://github.com/quodlibetor) in [7f6d30c](https://github.com/quodlibetor/s3glob/commit/7f6d30c1a7e809ac65297a4452cc10cc90dd5efb)
- testcontainers is at version 0.29 (persistence task 065) by [@quodlibetor](https://github.com/quodlibetor) in [b5623a9](https://github.com/quodlibetor/s3glob/commit/b5623a9483309bcf57ff8408324bbe2f1ed436ad)

## [try-windows-2](https://github.com/quodlibetor/s3glob/compare/vtry-mac...vtry-windows-2) - 2026-12-23

### 🚀 Features

- the start screen sets the endpoint, the region and where the bucket goes (task gui/007) by [@quodlibetor](https://github.com/quodlibetor) in [b4c7572](https://github.com/quodlibetor/s3glob/commit/b4c757265face588830911bdc98f22d0287791d6)
- the start screen sets the delimiter and what ? and [!a] match (task gui/007) by [@quodlibetor](https://github.com/quodlibetor) in [2767906](https://github.com/quodlibetor/s3glob/commit/2767906b4071af8da71b3d62721375664d356455)

### 📚 Documentation

- what the command line sets can be set on the start screen (task gui/007) by [@quodlibetor](https://github.com/quodlibetor) in [9637e14](https://github.com/quodlibetor/s3glob/commit/9637e14a9d92f89faad532562e27a43b4f50bf1f)

### ⚙️ Miscellaneous Tasks

- a signed release publishes the Mac app as a Homebrew cask (task gui/011) by [@quodlibetor](https://github.com/quodlibetor) in [607fea8](https://github.com/quodlibetor/s3glob/commit/607fea89dbb6d333992728dad460e83070690463)
- a tag vtry-windows… tries the signing for Windows before a release (task gui/005) by [@quodlibetor](https://github.com/quodlibetor) in [c7cef69](https://github.com/quodlibetor/s3glob/commit/c7cef69fd9b3c68af5a049160ef2754aa65e5698)

## [try-mac](https://github.com/quodlibetor/s3glob/compare/v0.4.19...vtry-mac) - 2026-12-23

### 🚀 Features

- one RunControl per run owns error policy and cancellation; one spawn chokepoint by [@quodlibetor](https://github.com/quodlibetor) in [ea6dd5a](https://github.com/quodlibetor/s3glob/commit/ea6dd5a9ad70b4636aa3d48182b770eb67662e63)
- cache records and their one writer, apply (task 005) by [@quodlibetor](https://github.com/quodlibetor) in [3d32ae1](https://github.com/quodlibetor/s3glob/commit/3d32ae12b7455691776ae9fbcfefd0372591899b)
- the caching listing source: plans, the hit table and coverage entries (task 005) by [@quodlibetor](https://github.com/quodlibetor) in [14d9915](https://github.com/quodlibetor/s3glob/commit/14d9915416185479e8d6f790398e7ffd1f9b4b9e)
- the session query lifecycle: supersession, drain wait, terminal status and events (task 006) by [@quodlibetor](https://github.com/quodlibetor) in [434312c](https://github.com/quodlibetor/s3glob/commit/434312c4d52025b951cd4b01daafd071e371df25)
- Cache::stats(), the one source of the cache's counts (task 008) by [@quodlibetor](https://github.com/quodlibetor) in [47bd5b1](https://github.com/quodlibetor/s3glob/commit/47bd5b16e18c728147b99d19d7c348eef8e2a5a1)
- s3glob daemon serves a session per connection over one shared cache (task 008) by [@quodlibetor](https://github.com/quodlibetor) in [e66eb1c](https://github.com/quodlibetor/s3glob/commit/e66eb1c875345b516d06dddac8e8bba143b0c8cc)
- s3glob tui opens the pattern, results, history and status layout (task 011) by [@quodlibetor](https://github.com/quodlibetor) in [8e6fcc4](https://github.com/quodlibetor/s3glob/commit/8e6fcc4cb04994f11c864b83f86226e39c86cf11)
- hold what s3glob writes to stderr while the TUI owns the terminal (task 012) by [@quodlibetor](https://github.com/quodlibetor) in [d222424](https://github.com/quodlibetor/s3glob/commit/d22242476b925aef84e47e90771ee0d1f56e9b0e)
- the cache reports the bytes it stores, and the daemon's stats carry them (task 012) by [@quodlibetor](https://github.com/quodlibetor) in [62bb903](https://github.com/quodlibetor/s3glob/commit/62bb903058438a19007cf6420ff04eef1d2af688)
- s3glob tui lists as you type: debounced queries, streamed results, a status line (task 012) by [@quodlibetor](https://github.com/quodlibetor) in [2689087](https://github.com/quodlibetor/s3glob/commit/268908729b1a4b77c24bb8d31fa8ddda951f604b)
- the session keeps a history of the globs it ran, checked by the session oracle (task 013) by [@quodlibetor](https://github.com/quodlibetor) in [af94847](https://github.com/quodlibetor/s3glob/commit/af94847fba393912a98439cd1423d08c2dcd9d59)
- four focusable controls cycled by Tab and Shift-Tab, and a scrolling results selection (task 013) by [@quodlibetor](https://github.com/quodlibetor) in [2412cd5](https://github.com/quodlibetor/s3glob/commit/2412cd59b87cfb0191cc5351774b445bfdb512ec)
- the TUI's history pane: past queries from the session, recall and re-run (task 013) by [@quodlibetor](https://github.com/quodlibetor) in [3075bb4](https://github.com/quodlibetor/s3glob/commit/3075bb4138494b2868f208520e247a5272c40bdd)
- glob_matcher::pattern_for_match turns a picked match into a literal pattern (task 028) by [@quodlibetor](https://github.com/quodlibetor) in [58f6999](https://github.com/quodlibetor/s3glob/commit/58f69994ebefbde9d994b2aad5f76d01d95c6064)
- line_edit::LineBox, every text box edits through tui-input plus a small additions table (task 028) by [@quodlibetor](https://github.com/quodlibetor) in [6ddbf3f](https://github.com/quodlibetor/s3glob/commit/6ddbf3f0c89bd371c7e986a2dd61c4292f355c85)
- Down into the results, and Tab or Enter there picks a match into the pattern (task 028) by [@quodlibetor](https://github.com/quodlibetor) in [f9dc631](https://github.com/quodlibetor/s3glob/commit/f9dc63175d647d76635b03ba9aff3e50837e0d38)
- push the kitty keyboard protocol where the terminal has it, and pop it on every way out (task 028) by [@quodlibetor](https://github.com/quodlibetor) in [258666b](https://github.com/quodlibetor/s3glob/commit/258666b34fbc30795b5ed6de954da6edb2e6abfd)
- fold empty history entries a later run has settled past (task 030) by [@quodlibetor](https://github.com/quodlibetor) in [00eca93](https://github.com/quodlibetor/s3glob/commit/00eca934b0de47bd9d01511ae4220b7a4d6f9be5)
- s3glob tui takes a bucket/glob pattern like ls, and runs it at once (task 032) by [@quodlibetor](https://github.com/quodlibetor) in [66cc517](https://github.com/quodlibetor/s3glob/commit/66cc51710c38412371d302d1d2f4533269056a95)
- the TUI status line shows the total size of the matched objects (task 037) by [@quodlibetor](https://github.com/quodlibetor) in [5b2646d](https://github.com/quodlibetor/s3glob/commit/5b2646df80031a12fa66c14b713648aa5fafd086)
- raise the prefix limit from the TUI when it stops a query (task 038) by [@quodlibetor](https://github.com/quodlibetor) in [f5147ea](https://github.com/quodlibetor/s3glob/commit/f5147ea731618bf771e1d9937ac2c3c2127cf3e3)
- select, copy, click and scroll with the mouse in the TUI (task 040) by [@quodlibetor](https://github.com/quodlibetor) in [717a0ef](https://github.com/quodlibetor/s3glob/commit/717a0ef4fa89979b74b37b506ae0862a2d54a299)
- download the matches from the TUI (task 026) by [@quodlibetor](https://github.com/quodlibetor) in [4f1a151](https://github.com/quodlibetor/s3glob/commit/4f1a15151ad2eefa9ffe2cb280d48d44f5c8624e)
- mark files in the TUI's results and download just those (task 046) by [@quodlibetor](https://github.com/quodlibetor) in [49b98ee](https://github.com/quodlibetor/s3glob/commit/49b98ee4baf2b686822201ffc7d81274865908d8)
- the wheel scrolls without moving the selected row (task 049) by [@quodlibetor](https://github.com/quodlibetor) in [2b2bf74](https://github.com/quodlibetor/s3glob/commit/2b2bf747e7923e4da700df7827724c232e095950)
- the core driver can be polled (task gui/002) by [@quodlibetor](https://github.com/quodlibetor) in [d977d24](https://github.com/quodlibetor/s3glob/commit/d977d2464dc9111f27f90cfd1683e25164763bd0)
- the session's history can hold what earlier runs left (task 052) by [@quodlibetor](https://github.com/quodlibetor) in [665ef81](https://github.com/quodlibetor/s3glob/commit/665ef81716f5e6042937557355412b5e1c064760)
- a log of the queries that apps have run (task 052) by [@quodlibetor](https://github.com/quodlibetor) in [664af3b](https://github.com/quodlibetor/s3glob/commit/664af3b4cbe7be4c547eabe5803f5337788e5002)
- the history of past queries survives a restart (task 052) by [@quodlibetor](https://github.com/quodlibetor) in [de9acb6](https://github.com/quodlibetor/s3glob/commit/de9acb6796a868ef1f289223a40c3e7e2c06f72d)
- s3glob gui opens a window that connects (task gui/003) by [@quodlibetor](https://github.com/quodlibetor) in [f5b220a](https://github.com/quodlibetor/s3glob/commit/f5b220ad708e30640c0419ae20fac7092394b287)
- the GUI shows and drives all that the TUI does (task gui/003) by [@quodlibetor](https://github.com/quodlibetor) in [a57a866](https://github.com/quodlibetor/s3glob/commit/a57a86670a757643684a01a412daab8795bb1307)
- the screens always say what is going on (task 054) by [@quodlibetor](https://github.com/quodlibetor) in [4f792bf](https://github.com/quodlibetor/s3glob/commit/4f792bfed16de3b81d86945be5f1faf80b6ee4a9)
- the GUI scrolls and takes clicks (task gui/003) by [@quodlibetor](https://github.com/quodlibetor) in [59f3831](https://github.com/quodlibetor/s3glob/commit/59f383185dee00c7c57d811018f3557057b4e381)
- every way out of the GUI stops its downloads (task gui/003) by [@quodlibetor](https://github.com/quodlibetor) in [b760b25](https://github.com/quodlibetor/s3glob/commit/b760b258ed9373479841c7aee73887bef0c7a920)
- the core's text boxes select, undo and have each system's keys (task gui/003) by [@quodlibetor](https://github.com/quodlibetor) in [ebe12ea](https://github.com/quodlibetor/s3glob/commit/ebe12eaf347c84fc8a7d74ae46ff31732340c6ef)
- AWS profiles with a credential_process work (task 057) by [@quodlibetor](https://github.com/quodlibetor) in [819e0b9](https://github.com/quodlibetor/s3glob/commit/819e0b91f15de9c641254b3599615f0f22921771)
- the query log says how each search was signed in to (task gui/004) by [@quodlibetor](https://github.com/quodlibetor) in [4f1ea9f](https://github.com/quodlibetor/s3glob/commit/4f1ea9f43b0e1a786e6a080592108ea63d7e05a6)
- the GUI's text boxes select, compose and take the mouse (task gui/003) by [@quodlibetor](https://github.com/quodlibetor) in [9c5a685](https://github.com/quodlibetor/s3glob/commit/9c5a68557b59775ce173b82274b8a9152ea121c1)
- the GUI's text boxes copy, cut, paste and have a menu (task gui/003) by [@quodlibetor](https://github.com/quodlibetor) in [1bf2eee](https://github.com/quodlibetor/s3glob/commit/1bf2eee4badf70bdd087c685959418d992560919)
- the start screen's core: type a bucket, or pick a search (task gui/004) by [@quodlibetor](https://github.com/quodlibetor) in [155c887](https://github.com/quodlibetor/s3glob/commit/155c887dd3dbd1c18d6c57810348843947b9e11b)
- `s3glob tui` with no argument opens on the start screen (task gui/004) by [@quodlibetor](https://github.com/quodlibetor) in [6fd9740](https://github.com/quodlibetor/s3glob/commit/6fd9740e64fff6e9096f35ba8e8a4898e3130c6a)
- the GUI with no bucket opens on the start screen (task gui/004) by [@quodlibetor](https://github.com/quodlibetor) in [dea2dad](https://github.com/quodlibetor/s3glob/commit/dea2dad2d461c4165c29231574adef7182cb6b7a)
- the GUI opens its argument on the start screen (task gui/004) by [@quodlibetor](https://github.com/quodlibetor) in [a7a5a41](https://github.com/quodlibetor/s3glob/commit/a7a5a41f94e7253c91799d3c33dd93ca96005198)
- the TUI's start screen has an Open button, which is Stop while it connects (task gui/006) by [@quodlibetor](https://github.com/quodlibetor) in [286601c](https://github.com/quodlibetor/s3glob/commit/286601cc6fff79649765058a19ec2d573616e95d)
- the GUI's start screen has the Open button, which is Stop while it connects (task gui/006) by [@quodlibetor](https://github.com/quodlibetor) in [c4cc93a](https://github.com/quodlibetor/s3glob/commit/c4cc93a600b14b146eed35024c9294f3596e6ffa)
- the desktop app has an icon (task gui/005) by [@quodlibetor](https://github.com/quodlibetor) in [e6d22b3](https://github.com/quodlibetor/s3glob/commit/e6d22b305599b90deed8b9e2bbf0be96084b0d0c)
- an AppImage of the desktop app for Linux (task gui/005) by [@quodlibetor](https://github.com/quodlibetor) in [fe28410](https://github.com/quodlibetor/s3glob/commit/fe28410be8d9f7c7ac0ea167bc1880d235c99f67)
- releases hold the desktop app for macOS, Windows and Linux (task gui/005) by [@quodlibetor](https://github.com/quodlibetor) in [cd60972](https://github.com/quodlibetor/s3glob/commit/cd609727e397855e0c957395a3fa46cb47f275b2)
- an app opened by a click saves to the Downloads folder (task gui/009) by [@quodlibetor](https://github.com/quodlibetor) in [60b6c2c](https://github.com/quodlibetor/s3glob/commit/60b6c2c419f49b9501119f1b9b98b7c4d40b1d44)

### 🐛 Bug Fixes

- **(test)** make mise test tasks run under POSIX sh; fix stale MinIO names by [@quodlibetor](https://github.com/quodlibetor) in [f9b72f5](https://github.com/quodlibetor/s3glob/commit/f9b72f55fe6ec94479390de28c717f3181072a13)
- the matcher emits each match once however discovery reaches it (task 016) by [@quodlibetor](https://github.com/quodlibetor) in [2a728e2](https://github.com/quodlibetor/s3glob/commit/2a728e2949f00778c5ccb56b50305049431cf206)
- discovery reports its prefix limit instead of losing matches (task 017) by [@quodlibetor](https://github.com/quodlibetor) in [2c9a4c2](https://github.com/quodlibetor/s3glob/commit/2c9a4c2e6e5bddf95cdcf6aeb2aa77dce40060e2)
- a `*` after a filter matches within the level a scan returned, so deeper literals are found (task 018) by [@quodlibetor](https://github.com/quodlibetor) in [c7dbeb1](https://github.com/quodlibetor/s3glob/commit/c7dbeb1533a9154f466024167ca2aeefecec3fbd)
- a literal after a listed level is anchored where the pattern before it ends, so deeper literals are found (task 021) by [@quodlibetor](https://github.com/quodlibetor) in [2ecd727](https://github.com/quodlibetor/s3glob/commit/2ecd727bf13bb2b871576963917677aaffa6839b)
- with cross_delim on, a ? or [!x] that consumes the delimiter after a scan loses no matches (task 020) by [@quodlibetor](https://github.com/quodlibetor) in [fe978f0](https://github.com/quodlibetor/s3glob/commit/fe978f04a6596b6bae1634d05695b39b9a858e0c)
- a panicked task fails its run and names what it lost (task 022) by [@quodlibetor](https://github.com/quodlibetor) in [253536f](https://github.com/quodlibetor/s3glob/commit/253536f3c49ee919d18a256569b4c907585ac2cf)
- a listing covers its level for every later step, so overlapping alternatives repeat nothing (task 024) by [@quodlibetor](https://github.com/quodlibetor) in [26f40e5](https://github.com/quodlibetor/s3glob/commit/26f40e52b672109c961cc827609975ea3c112e23)
- every proptest takes its case count from PROPTEST_CASES, else its default (task 025) by [@quodlibetor](https://github.com/quodlibetor) in [da81f69](https://github.com/quodlibetor/s3glob/commit/da81f69a1f9c0ee6186edbe882f410f0495d4fc1)
- a * that is a whole path component never matches an empty component (task 027) by [@quodlibetor](https://github.com/quodlibetor) in [6b9af3a](https://github.com/quodlibetor/s3glob/commit/6b9af3a06ef2e82e53486daf7812b3f55c8964fa)
- dl refuses keys that would be written outside the destination (task 039) by [@quodlibetor](https://github.com/quodlibetor) in [29d0fc4](https://github.com/quodlibetor/s3glob/commit/29d0fc461957293722a28b390bbe28c1573b4a7e)
- quitting the TUI prints no line for each query (task 044) by [@quodlibetor](https://github.com/quodlibetor) in [dcf0eaf](https://github.com/quodlibetor/s3glob/commit/dcf0eaf373b37f4018d67b796e4b2ca2ed9b50a4)
- a killed TUI restores the terminal, and one whose input ends exits (task 043) by [@quodlibetor](https://github.com/quodlibetor) in [9ecfe66](https://github.com/quodlibetor/s3glob/commit/9ecfe66b9a8b3b5d9e92e4d73765611b3b583d8e)
- a closed terminal can't leave the TUI running (task 047) by [@quodlibetor](https://github.com/quodlibetor) in [0767d25](https://github.com/quodlibetor/s3glob/commit/0767d25bcc41069e2f111f996510a31a08de6717)
- any delimiter and any class character means itself in a match (task 031) by [@quodlibetor](https://github.com/quodlibetor) in [9905cf3](https://github.com/quodlibetor/s3glob/commit/9905cf3bcb45947fe3644385f909a66ff1581448)
- a match that ends in the delimiter doesn't take another (task 034) by [@quodlibetor](https://github.com/quodlibetor) in [6a7df01](https://github.com/quodlibetor/s3glob/commit/6a7df0101f63bbb7547da49b14dc96a1f51baff2)
- an empty alternative matches the folder with an empty name (task 035) by [@quodlibetor](https://github.com/quodlibetor) in [877bfd1](https://github.com/quodlibetor/s3glob/commit/877bfd19afb4b497717692b63dd52d4a44aea808)
- from-first-glob strips the directories of the pattern's literal lead (task 029) by [@quodlibetor](https://github.com/quodlibetor) in [da8b33a](https://github.com/quodlibetor/s3glob/commit/da8b33a443fb19528b17576644ba92c375d8b956)
- `s3glob parallelism` no longer panics (task 050) by [@quodlibetor](https://github.com/quodlibetor) in [5f723ea](https://github.com/quodlibetor/s3glob/commit/5f723ea9cffaaa0112203777b627f9ea6c156eec)
- --no-cross-delim works with S3GLOB_CROSS_DELIM set (task 053) by [@quodlibetor](https://github.com/quodlibetor) in [2b49e10](https://github.com/quodlibetor/s3glob/commit/2b49e1001e4f36f2612322dc9a64bf87cf6b0328)
- --flatten replaces every separator, / on Windows too (task gui/003) by [@quodlibetor](https://github.com/quodlibetor) in [b461846](https://github.com/quodlibetor/s3glob/commit/b46184649e4f42bbc81da36ed483d23b3b0a2f2c)
- a server that never answers is given up after the connect time limit (task 056) by [@quodlibetor](https://github.com/quodlibetor) in [543ac4b](https://github.com/quodlibetor/s3glob/commit/543ac4bcc1bcba92fa2036bcd24e111562d665f7)
- the Windows build has no unused import by [@quodlibetor](https://github.com/quodlibetor) in [259d4ac](https://github.com/quodlibetor/s3glob/commit/259d4ac97da545e980032f5844d498c9233d9f1b)
- a text box's menu that loses the keys leaves the screen at once (task gui/004) by [@quodlibetor](https://github.com/quodlibetor) in [873b46b](https://github.com/quodlibetor/s3glob/commit/873b46b7191ad2e0f32ba3f9f1561cc3463d81cd)
- the query log names the profile that AWS_PROFILE chose (task persistence/059) by [@quodlibetor](https://github.com/quodlibetor) in [54ab240](https://github.com/quodlibetor/s3glob/commit/54ab2409cb51b05635b1867f38c82a40bea703b8)
- a refusal of the start screen names "no credentials" where it could help (task persistence/059) by [@quodlibetor](https://github.com/quodlibetor) in [d2fd499](https://github.com/quodlibetor/s3glob/commit/d2fd4993990fdc86e56ea385081fff95336aef77)
- Ctrl-C in the terminal ends s3glob gui on macOS (task gui/008) by [@quodlibetor](https://github.com/quodlibetor) in [15dd1a2](https://github.com/quodlibetor/s3glob/commit/15dd1a2c24972af32ad25d24595d0a9fa623930b)
- a saved file's path has the platform's separators on Windows (task gui/008) by [@quodlibetor](https://github.com/quodlibetor) in [5c204fa](https://github.com/quodlibetor/s3glob/commit/5c204fa4b444bd309ff0fa91748e77be4ccfb2d1)

### 💼 Other

- futures-util on every platform, and clippy on Windows in CI (task 012) by [@quodlibetor](https://github.com/quodlibetor) in [77dc966](https://github.com/quodlibetor/s3glob/commit/77dc966bbb6aad79b2059f53b588ad75fa073499)
- lint away every print macro, so nothing writes around stderr_capture or over the TUI (task 012) by [@quodlibetor](https://github.com/quodlibetor) in [d1b3f53](https://github.com/quodlibetor/s3glob/commit/d1b3f53e13f9392f0fa1059e20e36d3eea131095)

### 📚 Documentation

- design the page-level session cache in ARCHITECTURE.md by [@quodlibetor](https://github.com/quodlibetor) in [27d8eb1](https://github.com/quodlibetor/s3glob/commit/27d8eb14d96fd9a284ca427352dff0a0122b0789)
- one RunControl owns the error policy; pin today's --fail-fast behaviour by [@quodlibetor](https://github.com/quodlibetor) in [fbcf554](https://github.com/quodlibetor/s3glob/commit/fbcf554f54578d3ebd4e904e3cf9ed64e5d91635)
- discovery limits are reported, and --max-prefixes raises them (task 017 design) by [@quodlibetor](https://github.com/quodlibetor) in [74a6697](https://github.com/quodlibetor/s3glob/commit/74a6697c70b5062d572f792a5b469b60abec8d1b)
- settle the session cache's open rules before building it (task 005 design) by [@quodlibetor](https://github.com/quodlibetor) in [0e8772f](https://github.com/quodlibetor/s3glob/commit/0e8772f3f717c97dcf52789bb3a573e28a998e5f)
- design the session query lifecycle, supersession and error policy (task 006) by [@quodlibetor](https://github.com/quodlibetor) in [96b017c](https://github.com/quodlibetor/s3glob/commit/96b017c42ae33a0f93f13e7d6d50bf3385b94349)
- design how a panicked task fails its run and names what it lost (task 022) by [@quodlibetor](https://github.com/quodlibetor) in [e3e86a9](https://github.com/quodlibetor/s3glob/commit/e3e86a920689992a2e7aafaa65ced20f5a18f0ea)
- design the daemon's wire protocol, connection lifecycle and shared cache (task 008) by [@quodlibetor](https://github.com/quodlibetor) in [b7de9e5](https://github.com/quodlibetor/s3glob/commit/b7de9e5327b65af1df0d4358a156315e82183d96)
- design a listing that covers its level for every later step (task 024) by [@quodlibetor](https://github.com/quodlibetor) in [16f3dde](https://github.com/quodlibetor/s3glob/commit/16f3dde3239d6a2a2f7cf3fc8eb846561b8247a7)
- design the TUI query loop: debounced queries, session events, the status line (task 012) by [@quodlibetor](https://github.com/quodlibetor) in [a49dfe7](https://github.com/quodlibetor/s3glob/commit/a49dfe7d1ef4a0ae03b06608fb1ef08f36f31f1f)
- design the TUI history pane and results scrolling (task 013) by [@quodlibetor](https://github.com/quodlibetor) in [d2b8fde](https://github.com/quodlibetor/s3glob/commit/d2b8fdecabf76544691374ada7786b2627fe8ae9)
- design picking a match into the pattern and shared line editing (task 028) by [@quodlibetor](https://github.com/quodlibetor) in [faf3bf0](https://github.com/quodlibetor/s3glob/commit/faf3bf0560a61678d850d8d7e97da01ec9889a20)
- design history coalescing of non-matches (task 030) by [@quodlibetor](https://github.com/quodlibetor) in [2874e0d](https://github.com/quodlibetor/s3glob/commit/2874e0d7cc0e548c300321efb5027da525f2ef61)
- design * never matching an empty path component (task 027) by [@quodlibetor](https://github.com/quodlibetor) in [fbb4091](https://github.com/quodlibetor/s3glob/commit/fbb409153aa1ab43aba2bb4fba0e46d2c7487ce5)
- drop a false TUI drill-down sentence and a tautological prefix test (task 027 review) by [@quodlibetor](https://github.com/quodlibetor) in [41358f6](https://github.com/quodlibetor/s3glob/commit/41358f612d8269fa4f95fdc301ea17d2939392a4)
- design raising --max-prefixes from the TUI (task 038) by [@quodlibetor](https://github.com/quodlibetor) in [6ab4d6d](https://github.com/quodlibetor/s3glob/commit/6ab4d6d894f84d0f78f1344ef9513b1ac7695fb8)
- design selecting and copying with the mouse in the TUI (task 040) by [@quodlibetor](https://github.com/quodlibetor) in [22a1c3e](https://github.com/quodlibetor/s3glob/commit/22a1c3e0bf6dfc08a00effea3e379878e8c28758)
- design the TUI download (task 026) by [@quodlibetor](https://github.com/quodlibetor) in [fcb06df](https://github.com/quodlibetor/s3glob/commit/fcb06df6aff98c589df202d8cca9c595efa869c3)
- design the delimiter, path-stripping and edge-component rules (tasks 029, 031, 034, 035) by [@quodlibetor](https://github.com/quodlibetor) in [8335c99](https://github.com/quodlibetor/s3glob/commit/8335c9948e88d4f4ff978da388c5f11b9df30015)
- design marking several files in the TUI (task 046) by [@quodlibetor](https://github.com/quodlibetor) in [5594e4c](https://github.com/quodlibetor/s3glob/commit/5594e4c77bd0e04605189c2be78d951927a1d818)
- no MCP server is planned by [@quodlibetor](https://github.com/quodlibetor) in [279aa47](https://github.com/quodlibetor/s3glob/commit/279aa47384a1a2ba45b1a71107cf505f17e60ebf)
- design a wheel that leaves the selected row selected (task 049) by [@quodlibetor](https://github.com/quodlibetor) in [f5b79de](https://github.com/quodlibetor/s3glob/commit/f5b79de36dda6a7deb4ed20bafe93fd2774aee40)
- design the app core the TUI and the GUI share (task gui/002) by [@quodlibetor](https://github.com/quodlibetor) in [01d7377](https://github.com/quodlibetor/s3glob/commit/01d7377735a78f73e19b29b87dfc7ae267233e90)
- record the demos with the current TUI by [@quodlibetor](https://github.com/quodlibetor) in [075ce52](https://github.com/quodlibetor/s3glob/commit/075ce52476458712f0d4859b2ef08b3d03dd5f05)
- the shared app core knows a window the wheel moved (task gui/002) by [@quodlibetor](https://github.com/quodlibetor) in [ef09591](https://github.com/quodlibetor/s3glob/commit/ef0959177706743f2a53c8c3338cce0b6309a635)
- design the history that survives a restart (task 052) by [@quodlibetor](https://github.com/quodlibetor) in [2590ec4](https://github.com/quodlibetor/s3glob/commit/2590ec42bb575cdbe3a0d76bd768436d7e1f971d)
- how the apps start without an argument (task gui/004) by [@quodlibetor](https://github.com/quodlibetor) in [52bdaf6](https://github.com/quodlibetor/s3glob/commit/52bdaf66dc4e26a5338b4d79f12f69dc0089b943)
- the GUI's text box is our own, behind an interface another could fill (task gui/003) by [@quodlibetor](https://github.com/quodlibetor) in [a9f3648](https://github.com/quodlibetor/s3glob/commit/a9f3648503080d65bef5f8c8488639e6971d8a19)
- the start screen's Open button, which is Stop while it connects (task gui/006) by [@quodlibetor](https://github.com/quodlibetor) in [cc29790](https://github.com/quodlibetor/s3glob/commit/cc297909af78a2da853885185ef9ee8feee74c90)

### 🧪 Testing

- stabilize integration tests against Docker Desktop port-forward races by [@quodlibetor](https://github.com/quodlibetor) in [352b955](https://github.com/quodlibetor/s3glob/commit/352b955da3b9e8da4330186fa627ec08fed45cf5)
- session oracle — a long-lived session matches the uncached matcher (task 003) by [@quodlibetor](https://github.com/quodlibetor) in [e59e651](https://github.com/quodlibetor/s3glob/commit/e59e6518ece7a2ba24dc742b947ee76d339f8b58)
- reproduce discovery stopping at max_prefixes losing and repeating matches (task 017, stage 1) by [@quodlibetor](https://github.com/quodlibetor) in [6c5b052](https://github.com/quodlibetor/s3glob/commit/6c5b05251a0bd503987a9f37368ed51ea54b7a58)
- the fake addresses a fault by max_keys and lineage too (task 005) by [@quodlibetor](https://github.com/quodlibetor) in [13f4b6e](https://github.com/quodlibetor/s3glob/commit/13f4b6ee8724e5d6de9645df49ab4f8bbd44e2b8)
- the session oracle runs over the real cache, and catches its breaks (task 005) by [@quodlibetor](https://github.com/quodlibetor) in [d1cc895](https://github.com/quodlibetor/s3glob/commit/d1cc89550ff0641dd76823e957d145ad05f9a3cc)
- Pages' page ends, the lock lint, and a covered repeat making no requests (task 005) by [@quodlibetor](https://github.com/quodlibetor) in [00034ef](https://github.com/quodlibetor/s3glob/commit/00034ef4d8d92d4f26ab7044beeccdc8593da7b6)
- the session oracle's limit checks excuse a stale query (task 005) by [@quodlibetor](https://github.com/quodlibetor) in [182416c](https://github.com/quodlibetor/s3glob/commit/182416c6134e5d1b433f7feaf473dbfb00b7a5c7)
- a hidden --page-size flag, and FaultProxy token faults and a request log (task 008) by [@quodlibetor](https://github.com/quodlibetor) in [bb884f1](https://github.com/quodlibetor/s3glob/commit/bb884f1d2d5f663a4e74f77ac46cd1b017e16d4f)
- the daemon against the S3 container: acceptance, and a StartAfter resume through Bucket (task 008) by [@quodlibetor](https://github.com/quodlibetor) in [3ac0b7d](https://github.com/quodlibetor/s3glob/commit/3ac0b7df7db47098a2e28f7bc03e5810e95fddc4)
- one test per row of the TUI's query table, with an exhaustiveness guard (task 012) by [@quodlibetor](https://github.com/quodlibetor) in [df667f6](https://github.com/quodlibetor/s3glob/commit/df667f60fd563a7c12bd1d4f296bb7ac3e9d35ec)
- park two pre-existing empty-component losses (tasks 034, 035) by [@quodlibetor](https://github.com/quodlibetor) in [b60ddb4](https://github.com/quodlibetor/s3glob/commit/b60ddb44ca5a256c01f305d4c9088c06227008fa)
- a key ending in three delimiters is the known loss 034 (task 034) by [@quodlibetor](https://github.com/quodlibetor) in [60561c9](https://github.com/quodlibetor/s3glob/commit/60561c917de95996464bd46c4040704b456995b3)
- the pty tests find the program when run from an archive (task 043) by [@quodlibetor](https://github.com/quodlibetor) in [0506df0](https://github.com/quodlibetor/s3glob/commit/0506df00f83d01aaa24f6041c8277cf4e70deda5)
- both apps are run against the core, key by key, by what they draw (task gui/003) by [@quodlibetor](https://github.com/quodlibetor) in [62f5d0a](https://github.com/quodlibetor/s3glob/commit/62f5d0abf7c7ff496319f36d3933ee1b262c3b9f)
- the window's tests pass on macOS and Windows runners (task gui/008) by [@quodlibetor](https://github.com/quodlibetor) in [6a85bbb](https://github.com/quodlibetor/s3glob/commit/6a85bbb9871b1cb65f6970b42be2ef2b25ac1161)

### ⚙️ Miscellaneous Tasks

- render the demo gifs from VHS tapes with mise run demo, and add one for the TUI (task 033) by [@quodlibetor](https://github.com/quodlibetor) in [87cc506](https://github.com/quodlibetor/s3glob/commit/87cc50663203188f338b76b6096be66aacc153c8)
- sign Windows releases, or not, by one repository variable (task gui/005) by [@quodlibetor](https://github.com/quodlibetor) in [d115eba](https://github.com/quodlibetor/s3glob/commit/d115eba8dca8580ae6fc179f74d3675c1523cb5f)
- package the Mac app, signed and notarized or not (task gui/005) by [@quodlibetor](https://github.com/quodlibetor) in [4a95c19](https://github.com/quodlibetor/s3glob/commit/4a95c19788b3fadbbfb359ae40775dfa3564f06e)
- a label on a pull request builds the packages to try (task gui/005) by [@quodlibetor](https://github.com/quodlibetor) in [0cf8d5e](https://github.com/quodlibetor/s3glob/commit/0cf8d5e55ea5912dd181f4f8e685aa122415e079)
- the Windows packages to try install dist as the release does (task gui/005) by [@quodlibetor](https://github.com/quodlibetor) in [3e4ddac](https://github.com/quodlibetor/s3glob/commit/3e4ddacbb2585c22c21a18abf8513ede1faa303f)
- a tag vtry-… tries the Mac app's signing before a release (task gui/005) by [@quodlibetor](https://github.com/quodlibetor) in [83e83f3](https://github.com/quodlibetor/s3glob/commit/83e83f32a9ec07a135a15d522fcb74deeecf40fd)

## [0.4.19](https://github.com/quodlibetor/s3glob/compare/v0.4.18...v0.4.19) - 2026-12-14

### ⚙️ Miscellaneous Tasks

- Make the coverage report independent of cargo's build layout by [@quodlibetor](https://github.com/quodlibetor) in [d32b596](https://github.com/quodlibetor/s3glob/commit/d32b5961d0ec52ee4c8f29845465fa78f5433b9d)

## [0.4.18](https://github.com/quodlibetor/s3glob/compare/v0.4.17...v0.4.18) - 2026-10-21

### 🚀 Features

- Retry throttled S3 requests and adapt parallelism by [@quodlibetor](https://github.com/quodlibetor) in [7bf5969](https://github.com/quodlibetor/s3glob/commit/7bf59695eaf97fcd7dfc2f0ba960e935eb7e4e1f)
- Verify TLS with the OS verifier by default by [@quodlibetor](https://github.com/quodlibetor) in [0ac66f3](https://github.com/quodlibetor/s3glob/commit/0ac66f312d50b8e46a88b2741a979c7d18d724f7)

### 🐛 Bug Fixes

- **(security)** Upgrade dependencies for RUSTSEC-2026-0382 by [@quodlibetor](https://github.com/quodlibetor) in [b522afc](https://github.com/quodlibetor/s3glob/commit/b522afcbe6d59c6693e49bc7ba2e14c927680dd8)
- Exit non-zero when S3 errors truncate results by [@quodlibetor](https://github.com/quodlibetor) in [f5869c5](https://github.com/quodlibetor/s3glob/commit/f5869c519f7029b757a40ba45318deb5ecd1954c)
- Keep going after prefix-discovery errors by default by [@quodlibetor](https://github.com/quodlibetor) in [a2bedac](https://github.com/quodlibetor/s3glob/commit/a2bedac565b7a6c2d2fd0a08de99f9c53fb1cbc7)

### 🧪 Testing

- Run integration tests against versitygw instead of MinIO by [@quodlibetor](https://github.com/quodlibetor) in [bc28ba2](https://github.com/quodlibetor/s3glob/commit/bc28ba2de5b3faabcaa9fce85d78e1ba2ade2aef)
- Stop running s3glob twice per integration test by [@quodlibetor](https://github.com/quodlibetor) in [c6ff264](https://github.com/quodlibetor/s3glob/commit/c6ff264da6c4e5e2d09b5922b3e6353d1d8d1e1b)
- Let unit tests pass under plain `cargo test` by [@quodlibetor](https://github.com/quodlibetor) in [9441d37](https://github.com/quodlibetor/s3glob/commit/9441d370cef2545a2d574b2e9c637e4550544749)

## [0.4.17](https://github.com/quodlibetor/s3glob/compare/v0.4.16...v0.4.17) - 2026-05-15

### 🚀 Features

- add JSON output to ls and dl by [@quodlibetor](https://github.com/quodlibetor) in [5bde7b9](https://github.com/quodlibetor/s3glob/commit/5bde7b9c34ceb789b6d790bd8a563bb58084ecf4)

## [0.4.16](https://github.com/quodlibetor/s3glob/compare/v0.4.15...v0.4.16) - 2026-05-14

### 🚀 Features

- replace ad-hoc progress with indicatif bars by [@quodlibetor](https://github.com/quodlibetor) in [eaa2788](https://github.com/quodlibetor/s3glob/commit/eaa27884bf6360ea8d51a8a7f4f0e907befab5de)

### 🐛 Bug Fixes

- **(security)** Upgrade astral-tokio-tar by [@quodlibetor](https://github.com/quodlibetor) in [153f095](https://github.com/quodlibetor/s3glob/commit/153f0957938fe6d53bc47b63b919389b8064f04f)
- exit cleanly on broken pipe and still emit the summary by [@quodlibetor](https://github.com/quodlibetor) in [1aa6e72](https://github.com/quodlibetor/s3glob/commit/1aa6e725e1cdef35767317dc8abf51b025ba914e)
- count objects and prefixes separately in ls summary by [@quodlibetor](https://github.com/quodlibetor) in [3e72761](https://github.com/quodlibetor/s3glob/commit/3e727616307137001e222339691dab81305a4ba9)

## [0.4.15](https://github.com/quodlibetor/s3glob/compare/v0.4.14...v0.4.15) - 2026-05-10

### 🚀 Features

- parallelize `**` listings via bounded BFS expansion by [@quodlibetor](https://github.com/quodlibetor) in [#104](https://github.com/quodlibetor/s3glob/pull/104)

### 🐛 Bug Fixes

- **(glob)** Fix two single-character may match delim bugs by [@quodlibetor](https://github.com/quodlibetor) in [47c82e4](https://github.com/quodlibetor/s3glob/commit/47c82e4a9f55488f4a573e12200c4b206ca8601b)
- **(matcher)** fix deadlock in prefix discovery by [@quodlibetor](https://github.com/quodlibetor) in [#102](https://github.com/quodlibetor/s3glob/pull/102)
- **(matcher)** canonical S3-correct prefix output by [@quodlibetor](https://github.com/quodlibetor) in [c2e4d7f](https://github.com/quodlibetor/s3glob/commit/c2e4d7fe0023e6f01990a5766d656f33de904218)

### 📚 Documentation

- README section on differences from globset and standard glob by [@quodlibetor](https://github.com/quodlibetor) in [2a23eb7](https://github.com/quodlibetor/s3glob/commit/2a23eb71ae9adaa6dfc8a413fee378d62f40fcf9)

### 🧪 Testing

- **(matcher)** Add proptests by [@quodlibetor](https://github.com/quodlibetor) in [#103](https://github.com/quodlibetor/s3glob/pull/103)

## [0.4.14](https://github.com/quodlibetor/s3glob/compare/v0.4.13...v0.4.14) - 2026-03-21

### 💼 Other

- Update aws-lc-rs for recent exploits by [@quodlibetor](https://github.com/quodlibetor) in [#94](https://github.com/quodlibetor/s3glob/pull/94)

## [0.4.13](https://github.com/quodlibetor/s3glob/compare/v0.4.12...v0.4.13) - 2026-03-16

### 🚀 Features

- Add --force-path-style flag for S3-compatible servers accessed by hostname by [@quodlibetor](https://github.com/quodlibetor) in [#93](https://github.com/quodlibetor/s3glob/pull/93)

## [0.4.12](https://github.com/quodlibetor/s3glob/compare/v0.4.11...v0.4.12) - 2026-03-14

### 🚀 Features

- **(tls)** Add experimental alternative platform-native TLS verification by [@quodlibetor](https://github.com/quodlibetor) in [#92](https://github.com/quodlibetor/s3glob/pull/92)

### 🐛 Bug Fixes

- Handle multiple log directives in S3GLOB_LOG env var by [@quodlibetor](https://github.com/quodlibetor) in [#91](https://github.com/quodlibetor/s3glob/pull/91)

## [0.4.11](https://github.com/quodlibetor/s3glob/compare/v0.4.10...v0.4.11) - 2026-03-08

### 🐛 Bug Fixes

- **(security)** Upgrade dependencies including aws-lc-rs by [@quodlibetor](https://github.com/quodlibetor) in [#89](https://github.com/quodlibetor/s3glob/pull/89)

## [0.4.10](https://github.com/quodlibetor/s3glob/compare/v0.4.9...v0.4.10) - 2026-02-21

### 🐛 Bug Fixes

- Re-enable AWS SSO after the recent upgrade by [@quodlibetor](https://github.com/quodlibetor) in [#80](https://github.com/quodlibetor/s3glob/pull/80)

### ⚙️ Miscellaneous Tasks

- upgrade cargo dist to back to axodotdev by [@quodlibetor](https://github.com/quodlibetor) in [#81](https://github.com/quodlibetor/s3glob/pull/81)

## [0.4.9](https://github.com/quodlibetor/s3glob/compare/v0.4.8...v0.4.9) - 2026-02-02

### 🚀 Features

- Handle --format for prefixes, add a new {kind} format by [@quodlibetor](https://github.com/quodlibetor) in [#68](https://github.com/quodlibetor/s3glob/pull/68)

### ⚙️ Miscellaneous Tasks

- Use BehaviorVersion::latest for aws client by [@quodlibetor](https://github.com/quodlibetor) in [#77](https://github.com/quodlibetor/s3glob/pull/77)

## [0.4.8](https://github.com/quodlibetor/s3glob/compare/v0.4.7...v0.4.8) - 2025-09-07

### 🐛 Bug Fixes

- Handle invalid RUST_LOG directives without panicking by [@quodlibetor](https://github.com/quodlibetor) in [#59](https://github.com/quodlibetor/s3glob/pull/59)

### ⚙️ Miscellaneous Tasks

- **(clippy)** Fix clippy::collapsible_if by [@quodlibetor](https://github.com/quodlibetor) in [#57](https://github.com/quodlibetor/s3glob/pull/57)

## [0.4.7](https://github.com/quodlibetor/s3glob/compare/v0.4.6...v0.4.7) - 2025-06-06

### 🐛 Bug Fixes

- Prefixes end with their delimiter by [@quodlibetor](https://github.com/quodlibetor) in [6ca0080](https://github.com/quodlibetor/s3glob/commit/6ca0080a695596ea68700a57f5937dfb32254d33)
- Include prefixes when an Any terminates a prefix by [@quodlibetor](https://github.com/quodlibetor) in [6df864b](https://github.com/quodlibetor/s3glob/commit/6df864b957c8e447079b4078c31cbdbc6db15ba4)
- handle objects and prefixes more consistently by [@quodlibetor](https://github.com/quodlibetor) in [f153df6](https://github.com/quodlibetor/s3glob/commit/f153df6bbcafc463c6a234047269b118c4ae8d7e)

### ⚙️ Miscellaneous Tasks

- Add cli color to tests run under mise by [@quodlibetor](https://github.com/quodlibetor) in [33eba8c](https://github.com/quodlibetor/s3glob/commit/33eba8cdfe5fd6a461645f52368b2b223fc0db35)

## [0.4.6](https://github.com/quodlibetor/s3glob/compare/v0.4.5...v0.4.6) - 2025-05-11

### 🐛 Bug Fixes

- Ensure that no non-matching prefixes are emitted by [@quodlibetor](https://github.com/quodlibetor) in [#40](https://github.com/quodlibetor/s3glob/pull/40)

## [0.4.5-prerelease.2](https://github.com/quodlibetor/s3glob/compare/v0.4.5-prerelease1...v0.4.5-prerelease.2) - 2025-05-04

### 📚 Documentation

- Mention the status of the project in the README by [@quodlibetor](https://github.com/quodlibetor) in [659d7c3](https://github.com/quodlibetor/s3glob/commit/659d7c3714e1180f48c7b751c2c48a45cd9911db)

## [0.4.5-prerelease1](https://github.com/quodlibetor/s3glob/compare/v0.4.4...v0.4.5-prerelease1) - 2025-05-04

### 🐛 Bug Fixes

- **(release)** Attempt to fix the brew publish command by [@quodlibetor](https://github.com/quodlibetor) in [#39](https://github.com/quodlibetor/s3glob/pull/39)

## [0.4.4](https://github.com/quodlibetor/s3glob/compare/v0.4.3...v0.4.4) - 2025-05-03

### 📚 Documentation

- Fix dl description in README by [@quodlibetor](https://github.com/quodlibetor) in [8cc2052](https://github.com/quodlibetor/s3glob/commit/8cc2052870dd9e602490de3d225b87e298ec01ac)
- Fix README description of glob rules by [@quodlibetor](https://github.com/quodlibetor) in [7b76d0c](https://github.com/quodlibetor/s3glob/commit/7b76d0cb69afcb203c0181187c65ddbd077b47d1)

### ⚡ Performance

- Don't double check or scan literal objects by [@quodlibetor](https://github.com/quodlibetor) in [#38](https://github.com/quodlibetor/s3glob/pull/38)

### ⚙️ Miscellaneous Tasks

- Remove unnecessary struct pattern in match by [@quodlibetor](https://github.com/quodlibetor) in [ffb3fed](https://github.com/quodlibetor/s3glob/commit/ffb3fed9c5821343ee911f80238b553ecc1416d4)
- Update release github runners to 22.04 by [@quodlibetor](https://github.com/quodlibetor) in [#35](https://github.com/quodlibetor/s3glob/pull/35)

## [0.4.3](https://github.com/quodlibetor/s3glob/compare/v0.4.2...v0.4.3) - 2025-03-01

### 🐛 Bug Fixes

- LCP message needs a newline prepended by [@quodlibetor](https://github.com/quodlibetor) in [79bbe08](https://github.com/quodlibetor/s3glob/commit/79bbe08382f812d786dbee85c2307a76f9e72149)
- Remove workaround for minio in tests by [@quodlibetor](https://github.com/quodlibetor) in [6e7777f](https://github.com/quodlibetor/s3glob/commit/6e7777f9749c43bfb8a60a88a32d8e7116f42cf2)
- Get rid of Docker login in CI to get dependabot working by [@quodlibetor](https://github.com/quodlibetor) in [#23](https://github.com/quodlibetor/s3glob/pull/23)

### 📚 Documentation

- Improve error message for no matches found by [@quodlibetor](https://github.com/quodlibetor) in [36a4ef8](https://github.com/quodlibetor/s3glob/commit/36a4ef8dcc0e7fe0a4f3ef5638fe68bf842de916)

### ⚙️ Miscellaneous Tasks

- Remove dead code from early experimentation by [@quodlibetor](https://github.com/quodlibetor) in [e21bb7d](https://github.com/quodlibetor/s3glob/commit/e21bb7d413fc14aaf7e02ea69de47ca29770d0e1)
- Update to edition 2024 by [@quodlibetor](https://github.com/quodlibetor) in [465f9f5](https://github.com/quodlibetor/s3glob/commit/465f9f53b696070ac7ba6d56902e19ff8dbba697)

## [0.4.2](https://github.com/quodlibetor/s3glob/compare/v0.4.1...v0.4.2) - 2025-02-28

### 🚀 Features

- Add a --quiet/-q flag to suppress progress messages by [@quodlibetor](https://github.com/quodlibetor) in [1730ef8](https://github.com/quodlibetor/s3glob/commit/1730ef8603695e10e50297982bb129243dc1c495)
- Add a --max-parallelism flag, defaulting to 10,000 by [@quodlibetor](https://github.com/quodlibetor) in [eb86ae4](https://github.com/quodlibetor/s3glob/commit/eb86ae49d71a293a3e9ddff2a92b5633ffc13d4a)

### 📚 Documentation

- Add a gif of s3glob in action to the README by [@quodlibetor](https://github.com/quodlibetor) in [27f8dbe](https://github.com/quodlibetor/s3glob/commit/27f8dbe0d203ec6185ae0dec73d31a17efbbc226)

### ⚙️ Miscellaneous Tasks

- Keep track of the max prefixes seen for better messaging by [@quodlibetor](https://github.com/quodlibetor) in [a7ebb41](https://github.com/quodlibetor/s3glob/commit/a7ebb4158fc3d9f34500dd534cbe7990df6df4b5)

## [0.4.1](https://github.com/quodlibetor/s3glob/compare/v0.4.0...v0.4.1) - 2025-02-26

### 🚀 Features

- **breaking** Prefix prefix display with PRE prefix by [@quodlibetor](https://github.com/quodlibetor) in [f99adf1](https://github.com/quodlibetor/s3glob/commit/f99adf1e2b37fa2a44e33b48de2b21dff668818e)
- Add a "shortest" algorithm for --path-mode by [@quodlibetor](https://github.com/quodlibetor) in [14c1376](https://github.com/quodlibetor/s3glob/commit/14c13762679acba0600be39b74ece515a620aaa0)
- Add a --flatten download arg that replaces / with - by [@quodlibetor](https://github.com/quodlibetor) in [bc9ae52](https://github.com/quodlibetor/s3glob/commit/bc9ae52451f8196df5832ec20958ce2f031bedf6)

### ⚙️ Miscellaneous Tasks

- Fix link in CHANGELOG.md by [@quodlibetor](https://github.com/quodlibetor) in [6813927](https://github.com/quodlibetor/s3glob/commit/6813927f5cdee1a42b44481a060c682fbbacd9e4)
- Split unit and integration test jobs by [@quodlibetor](https://github.com/quodlibetor) in [de6e56f](https://github.com/quodlibetor/s3glob/commit/de6e56feddad0be98d35c40ae7585feab2ffbae5)
- Fix changelog template by [@quodlibetor](https://github.com/quodlibetor) in [09e3e80](https://github.com/quodlibetor/s3glob/commit/09e3e8069b22d4f8ac4b76d139a7109943220bd3)

## [0.4.0](https://github.com/quodlibetor/s3glob/compare/v0.3.1...v0.4.0) - 2025-02-26

### 🚀 Features

- **breaking** Support listing intermediate prefixes, not just full objects by [@quodlibetor](https://github.com/quodlibetor) in [8ba6dc6](https://github.com/quodlibetor/s3glob/commit/8ba6dc621f5859e65aba3f4e2eae2d6f241c7b87)

### 🐛 Bug Fixes

- Return a useful error if a glob filters out all prefixes by [@quodlibetor](https://github.com/quodlibetor) in [5708291](https://github.com/quodlibetor/s3glob/commit/570829165ebf3992881e15b757e037d7e532305d)
- Correctly end when there are no more files to download by [@quodlibetor](https://github.com/quodlibetor) in [a25564b](https://github.com/quodlibetor/s3glob/commit/a25564bc7acbccddad56c0904359e237f30ac317)

### 📚 Documentation

- Add comment explaining downloader pools by [@quodlibetor](https://github.com/quodlibetor) in [25b1411](https://github.com/quodlibetor/s3glob/commit/25b14110ae2ebfe1fa077476527b2014adce3018)

### ⚙️ Miscellaneous Tasks

- Improve changelog generation with github links by [@quodlibetor](https://github.com/quodlibetor) in [9f7f93b](https://github.com/quodlibetor/s3glob/commit/9f7f93bca87d3d74a0f127f1602a6ab4151e688e)

## [0.3.1](https://github.com/quodlibetor/s3glob/compare/v0.3.0...v0.3.1) - 2025-02-22

### ⚡ Performance

- Download objects in parallel for (potentially) huge speedups by [@quodlibetor](https://github.com/quodlibetor) in [#13](https://github.com/quodlibetor/s3glob/pull/13)

## [0.3.0](https://github.com/quodlibetor/s3glob/compare/v0.2.7...v0.3.0) - 2025-02-20

### 🚀 Features

- Add --path-mode and change default download behavior to only keep paths after glob patterns by [@quodlibetor](https://github.com/quodlibetor) in [958fc6e](https://github.com/quodlibetor/s3glob/commit/958fc6e26e44755b42d83b07316525250561e1c5)

## [0.2.7](https://github.com/quodlibetor/s3glob/compare/v0.2.6...v0.2.7) - 2025-02-19

### 🚀 Features

- Better error when all generated prefixes become invalid by [@quodlibetor](https://github.com/quodlibetor) in [8c54af1](https://github.com/quodlibetor/s3glob/commit/8c54af1c945ecf47c332a1d74d5f2eddfe554349)

### 🐛 Bug Fixes

- Small improvements to progress output by [@quodlibetor](https://github.com/quodlibetor) in [d071674](https://github.com/quodlibetor/s3glob/commit/d07167461c3452aa737594b06bc11f3e130cf7fe)
- -vvv should generate a directive that parses by [@quodlibetor](https://github.com/quodlibetor) in [f6876c6](https://github.com/quodlibetor/s3glob/commit/f6876c6f2635c5d14a1df79e339612dd9ebe54f1)

### ⚡ Performance

- Use a set for some "prefix contains" queries by [@quodlibetor](https://github.com/quodlibetor) in [bf50c5c](https://github.com/quodlibetor/s3glob/commit/bf50c5c27356f41b3cc399f176876d221a89c9a9)

### ⚙️ Miscellaneous Tasks

- Reduce toomanyrequests Docker Hub errors in CI by [@quodlibetor](https://github.com/quodlibetor) in [#9](https://github.com/quodlibetor/s3glob/pull/9)
- Add github attestations to dist release config by [@quodlibetor](https://github.com/quodlibetor) in [#11](https://github.com/quodlibetor/s3glob/pull/11)

## [0.2.6](https://github.com/quodlibetor/s3glob/compare/v0.2.5...v0.2.6) - 2025-02-17

### 🐛 Bug Fixes

- Support character ranges [a-c] in prefix generation by [@quodlibetor](https://github.com/quodlibetor) in [f3b1393](https://github.com/quodlibetor/s3glob/commit/f3b139351ce22c3065b4ba804a881147bf7a0bc6)

## [0.2.5](https://github.com/quodlibetor/s3glob/compare/v0.2.4...v0.2.5) - 2025-02-15

### 🚀 Features

- Add the ability to stream output by [@quodlibetor](https://github.com/quodlibetor) in [bcfc81a](https://github.com/quodlibetor/s3glob/commit/bcfc81a3ea2e29c528a23cb2dde3f25170b19612)
- Warn when a large number of prefixes are being discovered by [@quodlibetor](https://github.com/quodlibetor) in [a5c5d1c](https://github.com/quodlibetor/s3glob/commit/a5c5d1c86fcab44eb9754e81f0ae1ea8c93459f8)

### 🐛 Bug Fixes

- Support actual aws cli option --no-sign-request by [@quodlibetor](https://github.com/quodlibetor) in [04b718a](https://github.com/quodlibetor/s3glob/commit/04b718a54f0170ad7f660d5d70f80e066e10460d)

## [0.2.4](https://github.com/quodlibetor/s3glob/compare/v0.2.3...v0.2.4) - 2025-02-14

### 🐛 Bug Fixes

- Don't try to find prefixes in file parts by [@quodlibetor](https://github.com/quodlibetor) in [359331b](https://github.com/quodlibetor/s3glob/commit/359331bf3878eac953d9578e36052f8e0e1e3898)

### 📚 Documentation

- Point out the parallelism help when few prefixes are found by [@quodlibetor](https://github.com/quodlibetor) in [f07d3b1](https://github.com/quodlibetor/s3glob/commit/f07d3b129df0b8c20fab9428163b399830ea8ff1)

## [0.2.3](https://github.com/quodlibetor/s3glob/compare/v0.2.2...v0.2.3) - 2025-02-13

### 🐛 Bug Fixes

- Skip prefix discovery in the file part of keys by [@quodlibetor](https://github.com/quodlibetor) in [9d7726a](https://github.com/quodlibetor/s3glob/commit/9d7726a3446f922fee072918d28528ce05249f8b)
- Show full errors for bucket discovery by [@quodlibetor](https://github.com/quodlibetor) in [038451d](https://github.com/quodlibetor/s3glob/commit/038451d71613530f0da63b8aa78c7f92f9540fdb)

### 📚 Documentation

- Add an s3glob help parallelism command by [@quodlibetor](https://github.com/quodlibetor) in [d0c5a65](https://github.com/quodlibetor/s3glob/commit/d0c5a6590eb419a3961e6fa1502c3c59ebb8e0ac)

## [0.2.2](https://github.com/quodlibetor/s3glob/compare/v0.2.1...v0.2.2) - 2025-02-13

### 🐛 Bug Fixes

- Improve error messages by [@quodlibetor](https://github.com/quodlibetor) in [ec42518](https://github.com/quodlibetor/s3glob/commit/ec42518ce077eac246739c00f3c4c653ac753236)
- Handle globs at the end of keys better by [@quodlibetor](https://github.com/quodlibetor) in [50fcd20](https://github.com/quodlibetor/s3glob/commit/50fcd209b23af3e800e3d6b14d46c4a57f020f6b)

### ⚡ Performance

- Ensure reasonable concurrency as base for scan by [@quodlibetor](https://github.com/quodlibetor) in [3fce5b2](https://github.com/quodlibetor/s3glob/commit/3fce5b2be0d944b3196c1cf8fc169aeb611efea7)
- Parallelize "directory" scanning for prefixes by [@quodlibetor](https://github.com/quodlibetor) in [ab4aba0](https://github.com/quodlibetor/s3glob/commit/ab4aba0931f13b18ce2477761dc2f967232e1ae1)

### ⚙️ Miscellaneous Tasks

- Add cargo nextest test timeouts by [@quodlibetor](https://github.com/quodlibetor) in [626c6c3](https://github.com/quodlibetor/s3glob/commit/626c6c339eefbc2e28a8cf9f04954639e56034ee)

## [0.2.1](https://github.com/quodlibetor/s3glob/compare/v0.2.0...v0.2.1) - 2025-02-12

### 🚀 Features

- Do region auto-discovery for buckets by [@quodlibetor](https://github.com/quodlibetor) in [ed7cc9d](https://github.com/quodlibetor/s3glob/commit/ed7cc9d2a3bd41cf0264a964f3bb6ff027346394)
- Improve documentation in the README and cli by [@quodlibetor](https://github.com/quodlibetor) in [49469a9](https://github.com/quodlibetor/s3glob/commit/49469a96cc57bca706706453c2a4bf8720805eae)
- Provide a --no-sign-requests flag for public buckets by [@quodlibetor](https://github.com/quodlibetor) in [9c69788](https://github.com/quodlibetor/s3glob/commit/9c697886baa784ef107c59a2f3e4285ce058ee03)

### ⚙️ Miscellaneous Tasks

- Add mise config for dev tools by [@quodlibetor](https://github.com/quodlibetor) in [09115f0](https://github.com/quodlibetor/s3glob/commit/09115f08c0dad7699c5eef5e131218e7b3fb9b92)

## [0.2.0](https://github.com/quodlibetor/s3glob/compare/v0.1.1...v0.2.0) - 2025-02-11

### 🚀 Features

- Add support for downloading matches by [@quodlibetor](https://github.com/quodlibetor) in [712df04](https://github.com/quodlibetor/s3glob/commit/712df04fc2523e2c86f6ed9dfa63ff2e5d0ee4ee)
- Add {uri} as a list format token by [@quodlibetor](https://github.com/quodlibetor) in [ba1b599](https://github.com/quodlibetor/s3glob/commit/ba1b599573c5b02874d96f825e0398c2d0a49f39)
- Dramatically improve performance for early patterns by [@quodlibetor](https://github.com/quodlibetor) in [01e17a1](https://github.com/quodlibetor/s3glob/commit/01e17a11822f803774b1eaa59dbc4ca22d66256b)

### ⚙️ Miscellaneous Tasks

- Recognize more release comments in cliff by [@quodlibetor](https://github.com/quodlibetor) in [179e750](https://github.com/quodlibetor/s3glob/commit/179e7501c38c113b3baf7d024440cda3069c5fd9)
- Use cargo-nextest in CI by [@quodlibetor](https://github.com/quodlibetor) in [13c56b9](https://github.com/quodlibetor/s3glob/commit/13c56b9b89d3ab2677bc9ff13e57e716471c2780)

## [0.1.1](https://github.com/quodlibetor/s3glob/compare/v0.1.0...v0.1.1) - 2025-01-20

### 🚀 Features

- Add the ability for users to specify the output format by [@quodlibetor](https://github.com/quodlibetor) in [7efdcef](https://github.com/quodlibetor/s3glob/commit/7efdcef774c5f61dcd27605190ec46869ae180ce)

### 🐛 Bug Fixes

- Ensure that globs in the file part still get searched by [@quodlibetor](https://github.com/quodlibetor) in [25179a4](https://github.com/quodlibetor/s3glob/commit/25179a47e84772bf272187b75c4a6a00ca1e42d7)

<!-- generated by git-cliff -->
