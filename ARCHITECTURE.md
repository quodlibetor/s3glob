# Architecture

## Overview

`s3glob` turns a glob into S3 listings, filters the results, and streams
them to `ls` or `dl`.

- `main` parses options and reads results from the matcher's channel. The
  options every command takes are `GlobalOpts`
  (`crates/s3glob-core/src/options.rs`), and `connect_bucket`
  (`crates/s3glob-core/src/connect.rs`) builds the S3 client from them (see
  *Credentials*).
- `S3GlobMatcher` (`crates/s3glob-core/src/glob_matcher.rs`) does discovery:
  it walks the glob part by part and turns it into a set of prefixes, using
  `find_prefixes` and, at `**`, `expand_recursive_frontier`. It then fans
  out over those prefixes (`get_objects`) and sends `MatchBatch`es down an
  unbounded channel. A `MatchBatch` is `Ok(results)` or `Err(error)`. An
  error means part of the keyspace could not be listed.
- `Engine` / `S3Engine` (`crates/s3glob-core/src/glob_matcher/engine.rs`)
  turn the matcher's questions (scan a level, probe a prefix, check that
  prefixes exist, get exact matches, list everything under a prefix) into
  requests. `S3Engine` is generic over a `ListingSource`, its only way to
  reach S3.
- The listing seam (`crates/s3glob-core/src/listing.rs`) holds the
  `PageSource` and `ListingSource` traits, `Pages`, which follows
  continuation tokens and turns a stuck listing into an error, and `Direct`,
  the uncached `ListingSource` that `ls` and `dl` use. See *Session cache §
  The seam*.
- `Bucket` (`crates/s3glob-core/src/bucket.rs`) is the only holder of the S3
  client and the `PageSource` for real S3. Every request goes through the
  shared `Retrier` (`crates/s3glob-core/src/retry.rs`), which retries and
  adapts parallelism.
- The session cache (`crates/s3glob-core/src/cache.rs`): `Cache<S>` owns a
  `PageSource` and keeps listing and head records; `CachedSource` is the
  `ListingSource` one query lists through. See *Session cache*.
- The daemon (`src/daemon.rs`): a Unix-socket NDJSON
  server over one `Cache` shared by every connection, one `Session` per
  connection. See *Daemon*.
- The TUI (`src/tui.rs`): an interactive terminal app for one bucket.
  See *TUI*.
- `s3glob self-update` (`src/self_update.rs`): the only code that asks
  GitHub for anything. See *Self-update*.
- The shared app core: what the TUI and the GUI both run on, and the
  crates that keep it free of terminal types. See *The shared app core*.

### How long a request may take

A server can take the connection and then say nothing. No request of s3glob's own client
(`platform_tls`) is waited for without end, and none is cut off while its answer keeps
coming. The SDK's client, which `S3GLOB_PLATFORM_TLS=0` asks for, has no second limit:

| What is waited for | Limit | Whose it is |
| --- | --- | --- |
| the connection, TLS included | the SDK's default, a few seconds | the SDK sets it; its client and ours each keep it |
| the head of the answer | 60 s, as the AWS CLI has it (`connect::load::ANSWER_LIMIT`) | `build_s3_client` sets it, for S3 alone and our client alone |
| the body, of an object, a listing or an error | five seconds with less than a byte a second | the SDK's stalled stream protection, over either client |

S3 can be slow to begin on a prefix with many deleted versions, so the second isn't
shorter, on the start screen either.

**Our client speaks HTTP/1.1 only**, as S3 itself does, so that the second limit measures
the server. Over h2 all requests share a connection, and those past the server's limit of
streams wait in the client until the body of another has ended. That wait would count, and a
download from a healthy store would fail. The SDK's client offers h2 and has no supported way
not to, so it waits for the head of an answer without end.

**Each is a transient error, which `Retrier` retries** as often as `--max-retries` says, but
for an answer that never began: such a request is sent again at most three times
(`SILENT_RETRIES`), or as often as is left of `--max-retries` if that is less. So a silent
server is given up after four minutes. On the start screen a person is told after one
(*Connecting, and why it fails*). An object's body isn't retried: that file fails.

**An unlucky request or too many of them.** A connection can die unseen, as while a laptop
sleeps, and one prefix can take S3 minutes to list. A server can also queue more requests
than it can answer within a minute. Only that server is helped by fewer at once, and the
answers tell them apart, since a server that queues answers all of them late. **So a silence
halves the limit, as throttling does (`Retrier::lower`), when the answers have lately taken
more than ten seconds each** (`OVERLOADED_WAIT`, over a running mean), and else is only sent
again. Each decrease is followed by another if what was sent after it is silent too. A
request that was alone never lowers it. The requests that fail together halve it
once, and those that are then answered raise it again.

**Such a retry is said** when the limit falls, and else once a minute
(`SILENCE_NOTICE_INTERVAL`): "the server did not answer within 60s; trying again (1 of 3)",
and "with at most 250 requests at once" when it fell. A retry that uses up none (below) has
no count. It is a line on stderr, as throttling's notices are, by the same
`progress::get().error`. `-q` leaves it, and `-qq` doesn't. The TUI holds it until it ends
(*The TUI*), and what either app has on its screen is in *What a run waits for*. The error that
comes in the end says how many retries there were.

**A silence that lasts is given up for all that wait in it.** A server can die in the middle of a
download of a million files. If each request had only its own retries, each would find that
out again, four minutes at a time. `Life::judge` decides it for all, at the end of an
attempt that got no answer. There is one `Retrier` for the whole program, so an app's
searches and downloads share what is known.

- **A sign of life** is the beginning of any answer, a refusal too, and each piece of a body
  that is being downloaded. Without the second, one long download would be no evidence that
  the server lives. An opened connection is none: a server that hangs still takes them.
- **The limit is 210 s** (`QUIET_LIMIT`) since the first attempt that got no answer after the
  last sign (`Life::unanswered`), and since the request itself began to want one
  (`Wait::wanted`). With less, two minutes without a network would lose files. With more than
  240 s the four attempts of a silent request would be over first. From the last sign alone,
  a wait that S3 asked for, which can be five minutes, would count as its silence. Without
  the request's own beginning, a search that follows a long silence would end at its first
  lost connection, though the network is back.
- **A server that queues too much, as above, has 420 s** (`QUIET_LIMIT_IF_OVERLOADED`). It
  first works through requests that were given up long ago, and can be silent for longer than
  210 s while it does.
- **A retry is free if no sign came since the request last paid for one** (`Wait::charged`),
  unless `--max-retries` is 0. Failures to connect are quick: without it ten retries are over
  in a minute, and an outage of two minutes loses every file. With it for any attempt that
  heard nothing itself, a request that fails at once has retries without end beside a body
  that comes in pieces.
- **None is free when the last sign is older than the limit**: a person who searches with no
  network is told after the request's own retries.

The SDK's client has no second limit, so a silent server never ends its attempts, and is
waited for.

**The first download that is given up so (`RetryError::no_answer`) ends its run**, whatever
the policy: `RunControl::no_answer` fires the run's root, and what the run had found is still
shown. Another run ends when a request of its own is given up, within a minute, so nothing has
to tell it.

**A listing request that is given up ends its own stage, and no more** (`run_control::Stage`,
`listing::end_if_no_answer`). A stage is what is asked together: the existence checks or the
scans of one part of the pattern, a round of `**`'s expansion, or the listings that were begun
when it was given up. The run goes on with what did answer, is incomplete, and exits with 1. If
it ended there, `dl 's3://bkt/{a,c}/*'` would save nothing of `a/` on a healthy S3 that never
answers for `c/`: once the other checks are answered nothing gives a sign.

- Discovery's checks that weren't begun are named as missing, like those that got no answer.
  The final listing's prefixes that weren't begun are found already, so they are still listed.
- **The next stage's requests take over the time since which there was no sign**
  (`retry::in_run`, a task-local that the spawn helper sets from the stage's token). The
  first of them that gets no answer too has nothing left to wait for, and ends the run. Without
  that a dead server is waited for 210 s in each part of a deep pattern.
- **Such a request must have waited for 55 s itself** (`OWN_WAIT`), just under one silent
  attempt. Else one connection that is lost at the beginning of a stage, on a healthy server,
  ends the run with nothing.
- **A sign makes the time that was taken over void, and the next silence counts from its own
  beginning.** That silence can be another run's, and older than the request: then the request
  is given up after 55 s of its own instead of 210 s. Only its stage ends.
- With `--fail-fast` the first ends the run, its downloads too.

The words are what is known, "no answer for 3.5 min" (`retry::NO_ANSWER`), since the server
needn't be dead: if S3 is slow with two files of a thousand and has answered for the rest,
nothing else gives a sign, and the run ends in the same way. **So a run that gave something up
names what is missing** (`RunEnd::unfinished`): the first ten in order, a line each, and how
many more. A task that got no answer names its object or prefix, the spawn helper names that
of each task that the stop cut off, and a download pool those that it had not begun. `dl`
then says "no answer for 3.5 min, and 2500 of the 5000 files found are missing: download is
incomplete", and `ls` "no answer for 3.5 min: listing is incomplete". Both exit with 1. The
apps say "no answer for logs/api/ and 3 more" (*What is missing in the end*).

**The credentials are loaded within an attempt.** Their servers' silence isn't S3's: it
fails the request at once, in the SDK's words. So does a silent answer to `CreateSession`,
which the SDK sends by itself for a bucket of S3 Express: after its 60 s the request isn't
tried again.

**The words are s3glob's**: "the server did not answer within 60s", and "the server
stopped in the middle of its answer". `retry::silence` is the one that knows these errors,
for a request (`RetryError`) and for an object's body. Of a request that got no answer it is
asked only if the request itself timed out. It knows them by their text, since the
SDK's types are private, and it isn't asked about an error that S3 answered with, which can
quote anything.

### What a run waits for

While a search, a download or an attempt to connect gets nowhere, its line in an app says why. A
preview doesn't. `ls` and `dl` write to stderr what they write without this.

| What a run can wait for | Said | In these words |
| --- | --- | --- |
| S3 asked to slow down | yes | "S3 asks to slow down, trying again in 12s"; once that time is over, "S3 asks to slow down, trying again", and 5 s later it is "no answer for 5s" |
| S3 answered with an error of its own, a 500 or an answer that broke off, and is asked again | yes: "no answer" would be false | "S3 had an error, trying again in 12s", and as above |
| an answer | yes | "no answer for 14s"; once an attempt got none, "no answer for 75s, trying again", or "trying again (1 of 3)" if that retry counts |
| the rest of a body that stalls | no | It is over in 5 s, when a reason would begin, by the SDK's error for a stalled stream (*How long a request may take*). A request that is sent again for it is said as above |
| a slot, while other requests have them all | yes | "waiting for a free request slot" |
| room for an open file | no | It is over within 30 s (`WAIT_FOR_ROOM`), by going on or by an error that names it |
| a `credential_process` that runs again, as the credentials end | yes | "waiting for the sign-in program" |
| one that runs while the app connects | by the start screen's own words | *Connecting, and why it fails* |

"No answer for" are the words that such a wait ends with too (`NO_ANSWER`), so the seconds lead
up to "no answer for 3.5 min". In an open bucket the count is rare: a retry is free while the
last sign of life is newer than the limit.

**From when on.** A reason is said once the run has got nowhere for 5 s (`SAID_FROM`). Most
answers take less than a second, and a connection that is lost once is made again in less. A
search whose other requests are answered shows no reason, however long one of them takes: its
count grows.

#### What is kept

`Waits` (`crates/s3glob-core/src/waits.rs`) is one run's record. `RunControl` makes it, each
`RunToken` has it, and the spawn helper gives it to the run's requests in the task-local that
carries `waiting_since`. `Retrier::send_holding` writes it. A request outside any run, as when
`ls` looks for the bucket's region, has none.

```text
Waits  = Mutex<{ moved: Option<Instant>, asked: Group, in_line: Group,
                 told: BTreeMap<u64, Told>, said: Option<Instant>, trying: Option<(Instant, Trying)> }>
Group  = { requests: usize, since: Instant }              since: when their number last left 0
Told   = { why: SlowDown | Error, until: Instant }        said: the last such answer
Trying = { count: Option<(u32, u32)> }                    None of a free retry
Reason = SignIn | Told { why, again_in: Option<Duration> } | NoAnswer { lasted: Duration, trying: Option<Trying> } | InLine
```

**The run moves** when S3 gives it something: the end of a request by an answer, a refusal too, or
a piece of a body. That isn't `Life`'s sign of life, which is the whole program's and which a
throttled answer is too. A group has got nowhere since the last move, or since its number left 0, if
that is later. So nothing counts from before the run asked.

The lock is the run's own, and is held for a few assignments. `Retrier` locks its own state, which
all runs share, several times for each request already.

A request is in one place, held by a guard (`waits::Request`) that takes it out when it is dropped.
`send_holding` holds the guard across every await, and hands a `Slot` over only after W3:

| # | Its place | Event | Its place then | Also |
| --- | --- | --- | --- | --- |
| W1 | none | the first poll of `acquire` finds no slot | in line | |
| W2 | none, in line | its first attempt is sent | asked | |
| W3 | asked, told | an answer that isn't retried: a success, a refusal, or the last that `--max-retries` or the start screen's patience allows | gone | the run moves |
| W4 | asked, told | S3 says to slow down, or answers with an error, and it is sent again | told, `until` the end of the delay | when it is told no more, `said` is that end, or the present if that comes first |
| W5 | asked, told | no answer, and it is sent again | asked | `trying` is now, with the count that the retrier charged |
| W6 | any | it gets no answer and is given up, or it is dropped, as its stage or its run is cancelled | gone | |
| W7a | asked, told | it is to be sent again, and the first poll of `acquire` finds no slot | in line | |
| W7b | asked, told | the same, and there is a slot | the same | |
| W7c | in line | it gets the slot to be sent again | asked | |
| W8 | — | a piece of a body comes (`Slot::heard`) | — | the run moves |

A request that is told counts among `asked`, since it still wants an answer.

![Where a request waits, and what is said of it](docs/diagrams/waits.svg)

Source: [`docs/diagrams/waits.d2`](docs/diagrams/waits.d2).

#### Which is said

**`Waits::reason() -> Option<Reason>` is the one decider.** The first of these that holds:

1. The credentials' helper runs, some request is asked, and the run hasn't moved for 5 s: `SignIn`.
   S3 wasn't asked then, and a person may have to do something.
2. Some request is told, and the run hasn't moved for 5 s: `Told`, of the request that is sent
   again soonest; of one whose time is over only if there is no other. It comes before a silence,
   since S3 has said it, and a person can't see a throttled S3 any other way. One whose time has
   been over for 5 s is a silence like any other: it was sent again, and has no answer.
3. Some request is asked, and for 5 s there was no move, no delay that S3 asked for and no helper:
   `NoAnswer`, for that long. `trying` counts only if it is newer than all of them.
4. None is asked, and some are in line for 5 s: `InLine`.

**Whether the helper runs is one fact for a connection** (`credential_process::HelperRuns`), with the
time at which the last run ended. `OneRun`'s task tells it, and the connection's `Retrier` has it
(`Loaded::retrier`) and gives it to the record with each request. A run can't know it from its own
requests: the SDK's identity cache lets one request ask for the credentials, and all others wait for
that one, whatever run of the connection they are of. A helper of a bucket that was left runs on, and
is never named in the next one.

Of the downloads of one entry, which the line sums, `downloads::of_entry` gives a reason only if
each live one has one, and then the oldest download's: if one moves, the sum does.

**Who asks it.** `Driver::apply` and `Start::apply` ask after every input, and put the answer beside
what it is of. So the line is made from the app's state alone, and nothing is drawn more often: the
one-second tick is an input, and makes the seconds count. A reason comes, changes or goes up to a
second late.

| What waits | The answer is kept in |
| --- | --- |
| the current search | `Running`. `Ending` and `Ended` have no place for one, and the next search is another `Running`, so no search shows another's |
| a download | its `State::Live` |
| an attempt to connect, or to list buckets | `Connecting` |

#### Where it stands

`waits::Reason::words` has the words, in two parts: what is waited for, and from "trying again" on,
what comes next. Where a line has no room for both, the second goes whole. The two ways to say
"trying again" are `Trying`'s `Display`, which stderr's notice of a silence uses too.

| Place | The line |
| --- | --- |
| the search | after "listing", before the counts. What gives way, in this order: the cache and the age, the size, its second part, the listing errors and "prefix limit", the counts, the news. Its first part is never cut |
| a download's details | after the counts and "still listing". What gives way, in this order: the destination, the sizes, its second part, "still listing". Its first part is never cut |
| the start screen | the second message line, which is empty while it connects. While the helper runs, or is about to, that line is about it, in the start screen's own words. `NoAnswer` is said there only once an attempt has failed, since the first line counts the seconds already |
| a preview | not: its heading says "reading" |
| the history's entries, the news at the right end, the results' title | not: they have no room |

While a question is up, while the person types, and in the history on an entry with a download, the
status line is about that, as it is without a reason. The key hints, a refusal and the copy notice
have the line below, and never meet it. The tone is `Plain`: nothing has failed yet. A window has
the same words, from the same functions.

At 80 columns, a search that waits for an answer; one that S3 slows down, with a download that runs
beside it; a download behind a search that holds the only slot; and the start screen:

```text
┌ s3://team-data ────────────────────────────────────────────── ◂ Back: Ctrl-O ┐
│listing · no answer for 134s, trying again · 1204 matches · 142.80 MB  listing│

│listing · S3 asks to slow down · 1204 matches       downloading 12 of 42 files│

│downloading 0 of 42 files · waiting for a free request slot · to out          │

│Connecting to s3://slow… 9s                                                   │
│S3 asks to slow down, trying again in 5s                                      │
```

"listing · S3 asks to slow down, trying again in 12s · 1204 matches · 142.80 MB" takes the 78
columns. With "in 300s" the size goes.

#### What is missing in the end

A search that gave up a part ends `Incomplete`, and its line names the first such part and how many
more there are. `Failure::Incomplete` carries the run's `Unfinished` beside the messages, so that the
line needn't begin with "1 listing error: ", after which 80 columns have no room for the name:

```text
│1204 matches · 142.80 MB · incomplete · no answer for logs/api/ and 3 more    │
```

- `Why::NoAnswer` comes before the other reasons. The prefix limit has its control beside the
  pattern box, and other errors are counted after the name, "· 2 listing errors".
- The bucket is left out, since the block's title has it. The bucket itself, which `*` and `**` list, is
  "no answer for the bucket". A run that can name nothing says "no answer for 3.5 min".
- What gives way, in this order: the cache and the age, the size, the other errors, the name down to 20
  columns, the news, and then the rest of the name. A name is cut in its middle, and the number after
  it never. It goes through `Fit::symbols` first.
- The apps don't list the other names, as `ls` does for ten. Running the search again, by Enter in
  the pattern box or `r` in the history, asks S3 only for what the cache lacks.
- The daemon's reply keeps its words: `wire` puts `Unfinished`'s `Display` at the end of `messages`.

#### What holds it

Each test runs on a paused clock. `listing::silent::SilentAbout` is a listing over a real `Retrier`,
to some of whose requests S3 gives no answer, or says to slow down.

| Invariant | Held by |
| --- | --- |
| Nothing is said before 5 s, and a move takes the words away | `a_reason_comes_after_five_seconds_and_goes_with_an_answer`; for a piece of a body, `a_body_that_comes_leaves_nothing_to_say` |
| An error that isn't sent again moves the run | `an_error_that_is_not_sent_again_moves_the_run` |
| A download that isn't stuck takes the words from its entry | `an_entrys_downloads_wait_only_if_each_does` |
| The seconds count up through the retries, and only the retries that were charged have a number | `the_words_count_up_through_a_silence` |
| "No answer" is never said for longer than the run has asked in vain: not for its time in line, the first or a later one, or idle, nor for the time before S3 last said something, that in which it said to wait, or that before the helper ended | `no_answer_counts_from_what_was_asked`; for a request that is dropped while it is to wait, `a_dropped_request_hides_no_silence` |
| Each pair of reasons is decided | `which_reason_is_said`, a table over the helper, told, asked and in line |
| A request is counted in one place, and in none once it is gone | the guard; `a_dropped_request_leaves_nothing`, which drops one in each place |
| One run's wait is never another's | `a_search_shows_no_other_searchs_wait`: a silent search is replaced by one that is answered, and by one that is silent, whose seconds begin anew. By type: only `Running` has a place |
| A search with a request in line behind a download says so, at `--max-parallelism 1` | `a_search_behind_a_download_says_that_it_waits` |
| The words come, count and go in each app at 80 columns, for a silent server and one that slows down | `the_status_line_says_why_a_search_waits` in the TUI's tests, and one of the same name in the window's |
| What is waited for is never cut at 80 columns, beside news and with the longest words; what gives way is the order above | `a_reason_fits_beside_the_news`, `a_reason_fits_a_downloads_line` |
| A helper that runs is said before all else, and its time is no silence of S3's | `a_running_helper_is_what_is_waited_for` |
| A helper is named only for its own connection, and moves no other's seconds | `a_helper_is_named_only_for_its_own_connection`; that an attempt's requests know their helper, `attempt_of_a_child`, which each test of an attempt runs |
| On the start screen a helper's words come first while it runs, and the attempt's end takes them away | `the_start_screen_says_that_s3_slows_down` |
| An incomplete search names a part and the number of the rest, beside news too, and has words for the bucket and for no name | `an_unanswered_part_is_named_at_eighty_columns` |
| stderr is as it is | `connect/tests/silence.rs` and `retry`'s tests of its lines, unchanged |

### Credentials

The SDK's own chain finds them: the environment, the profile, a web identity, a
container's or a machine's role. `--no-sign-request` leaves the chain out, so nothing
in it is read or run.

**A profile's `credential_process` is a program that prints credentials.** The SDK
runs it, by `sh -c` or `cmd.exe /C`, and no other program is started. It is trusted
to run, as the AWS CLI trusts it, but what it prints is a secret.
`credential_process::guard` (`crates/s3glob-core/src/credential_process.rs`) wraps the
chain of every connection:

- **Nothing that it printed is shown.** The SDK's error quotes its stderr. `helper_failure`
  puts words of s3glob's in its place, which keep only the exit status or the name of
  a missing field. It knows the error by its text, for every connection, whether or not
  a helper was found in the profile, and leaves any other provider's as it is. The SDK
  also logs that error itself, so `logging` drops every event of `aws_config` that has
  an `error` field, whatever filter is asked for.
- **At most one run is in flight for a connection, and it is the guard's** (`OneRun`), in
  a task of its own. A caller that goes away, as a query does that the next key replaces,
  doesn't end it. Whoever asks next joins it, or takes the answer that it left, unless
  those credentials have expired since or have lain there for 15 minutes
  (`UNTAKEN_KEPT_FOR`). The client for the bucket's own region has the
  same guard and the same identity cache as the one that asked where the bucket is.
- **A helper is looked for where the credentials come from**: in the profile that was
  chosen on the start screen, or in the environment's, unless keys in the environment
  come before that. The start screen has to know before one runs (below).
- **A run has a minute** (`HELPER_LIMIT`), since it may ask a person for something. The
  limit is the run's, not the caller's, and is for all of it: a role that is assumed with
  the helper's credentials too. The identity cache's own limit, which starts with each
  caller, is set past it. For a profile with no helper there is no `OneRun`, and the
  SDK's shorter limit holds.
- **A renewal that fails is run once more**, a second later (`AGAIN_AFTER`), and only then
  counts: a failed request for credentials isn't retried, so each would be an object
  lost. A first run that fails counts at once, since a person is waiting at the prompt.
  So does one that is given up at its limit: the SDK doesn't stop its process, and
  another would run beside it.
- **A failure answers those who ask within the second after it** (`FAILURE_ANSWERS_FOR`).
  The identity cache lets those who waited through one by one, once the run has ended,
  and each would start another. Who asks later starts a new run.
- Nothing waits for a run to end: not Ctrl-C, not quitting, and not the runtime, which
  drops the task. The helper's process then runs on.

| The guard has | Asked for credentials, it |
| --- | --- |
| nothing, or a failure of a second ago or more | starts a run |
| a run in flight | joins it; if its task panics, fails, and the next to ask starts a run |
| an answer that nobody has taken | gives it, and has nothing; if it has expired or is 15 minutes old, starts a run |
| a failure of less than a second ago | gives that |

The identity cache asks when it has no credentials, when they are about to expire, and,
if they have no expiry, after 15 minutes.

**Credentials that can't be renewed fail the request that asked for them**, in the words of
what issues them, and the next request asks again: so a run goes on as soon as the issuer is back,
and a person who has to sign in is told so. The SDK's newer defaults would use a role's, an SSO
login's, a container's or a machine's credentials past their end, and for up to 90 s after S3
has refused them, in which a download loses all that it asks for. `connect::load::behaviour`
therefore names the defaults before those. By them a machine's credentials alone are used past
their end, if the machine can't give new ones.

**The helper has s3glob's stdin**, as the SDK starts it. Before the TUI opens that lets it
ask in the terminal, and the start screen gives the terminal back while one runs (*The
start screen § Connecting, and why it fails*). The GUI's stdin is empty, and it has no terminal
(there, too). A renewal in the open TUI that reads its stdin or the terminal takes
keys that the person types to s3glob, and what it writes to the terminal draws over the
screen. One that opens a browser, or only fetches, does neither.

## Glob semantics

README.md § *Syntax* is the user's description of the glob language.
This section covers what decides a match, what the delimiter may be, and
the rules about empty names that a per-part regex cannot express by
itself.

### One matcher decides every match

`S3GlobMatcher::parse` compiles the parts into one regex,
`^(?:` + each part's regex in order + `)$`, and wraps it with the
delimiter in an `EntityMatcher`. **`EntityMatcher::is_match` is the only
judge of what matches.** An entity `e` (a key or a common prefix)
matches when either holds:

1. the regex matches `e`;
2. `e` is a name `x` followed by one delimiter, `x` does not itself end
   in the delimiter, and the regex matches `x`.

The second arm is what lets a pattern that names `x` also accept the folder
`x/`. The regex crate has no look-behind to ask what `x` ends in, so the arm
is code around the regex (`strip_suffix`, `ends_with`), not text in it.
`EntityMatcher` lives in a leaf module of its own,
`crates/s3glob-core/src/glob_matcher/entity.rs`, with private fields, one
constructor (`EntityMatcher::new(part_res, delimiter)`), `is_match` and the
text for a debug line. So asking the regex alone doesn't compile anywhere
else, `glob_matcher.rs` and `engine.rs` included.

Discovery may hold looser candidates while it walks the parts, but every
entity the matcher emits has passed `is_match` first, whichever path
emits it: `find_prefixes`, `held_output`, `scanned_dir_matches`,
`match_obj`, and the engine's `get_exact` and `get_all_children`, which
take the `EntityMatcher`. `S3GlobMatcher::matches_key` exposes it to the
tests. The oracle of `full_pipeline_equals_oracle` is
`logical_universe(keys)` (every key and every delimiter-ending proper
prefix of one) filtered by `matches_key`. So any rule written into
`EntityMatcher` reaches the pipeline and the oracle together, and needs
no special case in either.

### A match may be a folder, once

**The optional trailing delimiter means "the match may be a folder". It
is not added to a match that already ends in the delimiter.** That is
arm 2's condition on `x`. A part that matches the delimiter itself, or
nothing after one, already names the folder, and `p//` is another
folder: the one with an empty name inside `p/`. A pattern reaches it
only when its own parts match both delimiters.

| Pattern | Over | Matches |
| --- | --- | --- |
| `a` | `a`, `a/`, `a//` | `a`, `a/` |
| `[!x]`, `cross_delim` on | `//` | `/` |
| `*/?`, `cross_delim` on | `a///` | `a//` |
| `a?`, `cross_delim` on | `a//` | `a/` |
| `a??`, `cross_delim` on | `a//` | `a//`: each `?` takes a delimiter |
| `a?*`, `cross_delim` on | `a//x` | `a/` |
| `a{/,}*`, `a/{x,}` | `a//x` | `a/` |
| `a/`, `a/*` | `a/`, `a//`, `a/b/`, `a/b//` | `a/b/` |
| `a/**`, `a/**/` | `a/`, `a//`, `a/b//` | all three: `**` takes delimiters |
| `**/*` | `a/`, `a//` | `a/` |
| `**b?`, `cross_delim` on | `b/`, `b//` | `b/` |

- **A pattern that ends in the delimiter** has a `SyntheticAny` after it.
  When that is a whole component, its match never ends in the delimiter,
  so arm 2 applies and the condition changes nothing. When a brace
  alternative keeps it from being whole, it may match nothing, the match
  is then the folder itself, and nothing more is added.
- **`**`** takes any number of delimiters, so a pattern ending in it
  matches such keys through arm 1. Only parts after a `**` can meet the
  condition, as in the last row. A recursive pattern outputs keys only,
  so there it decides whether a folder-marker key is a match.
- **With `cross_delim` off** a `?` or `[!x]` never matches the
  delimiter, so besides `**` only an alternative ending in the delimiter, or a `*`
  matching nothing after one, can end a match in it.

The condition costs no requests, since it only filters what listings
returned.

**Accepted cost.** Some patterns could name `p//` through the optional
delimiter alone, and don't: `a?*`, `a{/,}*`, `a/{x,}` and `{a/,b}*` over
`a//x` don't report the folder `a//`, `{a/,b}` doesn't report it either,
and `**b?` over `b//` doesn't report that key. The folder an empty name
makes inside `a/` is asked for by a pattern that writes both delimiters.

### An empty alternative matches an empty name

**A complete pattern (one with no `**`) that matches the empty string
matches the folder `/`, the one whose name is empty.** It follows from arm
2 with an empty `x`: `{bac,}` over `/b` gives `PRE /`, and so do `{}` and
the empty pattern. In a complete pattern that isn't empty, only an
alternative can do this. A `*` that is a whole component never matches an
empty one (below), so `*` over `/b` still gives nothing. A recursive
pattern outputs keys only, so `**` alone matches the empty string and
reports no `PRE /`.

An empty string is not a key, so `get_exact` never sends a HeadObject for
the candidate `""`. It makes the directory check alone, one page with
`max_keys = 1` under the delimiter, and sends the folder when that finds a
key. The check runs in a spawned task under a permit, as every other
candidate's does, and its error goes through `MatchSender::send_error`, so
a keep-going run goes on past it. Such a candidate reaches it only from a pattern that is one `Choice`
with an empty alternative, or from the empty pattern: after any `*`, `?`
or `[!x]` the common prefix comes from a scan, and `{a,}*` gets its
`PRE /` that way. So the cost is one request a run, and only for those
patterns.

### The delimiter is any one character

**`--delimiter` refuses no character, and a character's meaning in a
pattern never depends on which one is the delimiter.** `*`, `?`, `[` and
`{` (`GLOB_CHARS`) are always glob syntax outside brackets and braces. A
delimiter that is one of them is written as a one-character class, as any literal
use of them is. With `--delimiter '*'`:

| Pattern | Means |
| --- | --- |
| `foo[*]*` | `foo`, the delimiter, then a whole-component `*` |
| `foo[*]` | the same: a pattern ending in the delimiter gets a `SyntheticAny` |
| `foo*` | `foo`, then any characters that are not the delimiter |
| `**[*]*` | what `**/*` means when the delimiter is `/` |

**A bracketed delimiter is the delimiter.** The parser turns `[*]` into
the same one-text `Choice` a plain character gives, and merges it with
its neighbours before anything asks about the delimiter. Every rule reads
the parsed parts and never the pattern's text: component boundaries,
`SyntheticAny`, the optional delimiter after `**`, `step_cost`,
`continues_past_a_delimiter`, and the literal lead (*Downloads*). The
same holds for `[/]` and `/`.

**What needs brackets, and what can be in them.** Outside a brace or a
class, every character but `GLOB_CHARS` is literal, so any other
delimiter is written as it is.

| Character | In a one-character class |
| --- | --- |
| `*` `?` `[` `{` | `[*]` `[?]` `[[]` `[{]` |
| `]` | `[]]`: a `]` in first place is a member |
| `^` `-` `\` `}` `,` | `[^]` and so on: `^` never negates, and `-` in first place is a member |
| `!` | none: `[!]` starts a negated class and is an error, "no closing bracket" |

`!` needs no class, since it is syntax only straight after a `[`: with
`--delimiter '!'`, `foo!*` is the pattern. `[a!]` holds it as a member
too. Reading `[!]` as a literal would make `[!]a]` ("neither `]` nor
`a`") ambiguous, so the parser has no rule for it.

Inside a brace, glob characters are plain text and a class is not read:
`{a*b,c}` has the alternative `a*b`, and `{[*],b}` the alternative `[*]`.
So a delimiter from `GLOB_CHARS` is written bare in an alternative.
An alternative can hold neither `,` nor `}`, which end it, so with one of
those as the delimiter it holds no delimiter.

**One exception: the newline** (task 045). `**`, and `?` with
`cross_delim` on, render as `.`, which matches any character but a
newline. So neither matches a newline in a key, and with a newline as the
delimiter neither crosses it. Every other rule holds for that delimiter
too.

**There is no other escape.** A backslash is an ordinary character:
`\*` is a backslash and then a `*`, and `\[a\]` is a backslash and then
one of `a` or `\`. The text `[a]` is written `[[]a]`.

### A `*` that is a whole component never matches an empty component

**A `*` that is a whole path component matches one or more characters,
never none.** `foo/*` matches what is inside `foo/`, as `ls foo/*` does in
a shell. It does not match `foo/` itself: not the common prefix `foo/`
of `foo/a`, and not a folder-marker key `foo/`. `a/*/b` does not match
`a//b`.

A `*` is a whole component when the parsed part on each side of it is a
boundary. On the left, a boundary is the start of the pattern or a
literal delimiter. On the right, it is the end of the pattern or a
literal delimiter. Whether a `*` is whole is fixed by the parsed parts,
at parse time, and does not depend on the key. Which parts are literal
is the parser's: a character class `[...]` parses to a `Choice`, and
adjacent `Choice`s merge into one, so `foo[/]*` is `foo/*` and its `*` is
whole. `?` and `[!x]` parse to `Any` parts, which are never boundaries.

- **A `*` inside a component still matches empty.** In `a*`, `*.txt`,
  `x*y` or `*{a,b}*`, a neighbour is a literal character or another
  wildcard. So `a*` still matches the key `a`, and its common prefix
  `a/`.
- **A trailing delimiter is a whole `*`.** A pattern ending in the
  delimiter parses with a `SyntheticAny` after it, which README.md
  documents as `foo/` ≡ `foo/*`. The rule applies to it too, so that
  equivalence holds: `foo/` lists what is inside `foo/`, not `foo/`
  itself. `foo` (the literal and its optional trailing delimiter) is the
  pattern that names the common prefix `foo/`, or a folder-marker key
  `foo/`.
- **Except after `**/`.** The `SyntheticAny` of a pattern ending in
  `**/` (`a/**/`) is exempt and may match empty, so `a/**/` reads like
  `a/**` and matches a folder-marker key `a/`, as bash's globstar does. A
  `*` the user writes there (`foo/**/*`) follows the rule.
- **Brace neighbours.** A `*`'s neighbour is one `Choice` or another
  kind of part, since adjacent `Choice`s are merged. A `Choice` neighbour
  is a boundary when **every** alternative is one. On the left, an
  alternative is a boundary when it ends with the delimiter, or when it
  is empty and the `Choice` starts the pattern. On the right, it is a
  boundary when it starts with the delimiter, or when it is empty and the
  `Choice` ends the pattern. When the alternatives are mixed
  (`{a/,b}*`), the `*` is not whole and may match empty, so `{a/,b}*`
  matches `a/`. Deciding per alternative would mean expanding each run of
  `Choice * Choice * …` into the product of its alternatives' boundary
  classes, because the regex crate has no lookaround that could ask about
  the neighbouring characters. A brace whose alternatives disagree about
  a delimiter, right beside a `*`, is rare enough in real patterns that
  this cost buys nothing.
- **`**` is unchanged.** `**` matches any number of characters including
  none and the delimiter, so `foo/**` still matches a folder-marker key
  `foo/`. That is the shell's meaning too: under globstar, `foo/**`
  lists `foo/` itself and everything below it. A recursive pattern
  outputs keys only, so `foo/**` never sends a `PRE foo/`. A `*` after
  `**/` is whole (its left neighbour is the literal delimiter), and
  because the delimiter right after `**` is optional, `**/*` still
  matches a folder-marker key `a/`: the `*` takes `a`, and the match may be
  a folder.
- **`cross_delim` changes nothing here.** `*` compiles to "any
  non-delimiter characters" in both modes, and whole-ness is read from
  the parsed parts. A `?` or `[!x]` that matches a delimiter with
  `cross_delim` on is not a literal delimiter. So with `cross_delim` on,
  `a?*` still matches `a/` (the `?` takes `/`, the `*` takes nothing).
- **The empty prefix.** `*` alone over `[root.txt, dir/x]` gives
  `root.txt` and `dir/`, and never the empty prefix `""`: that `*` is
  whole, so the rule itself excludes `""`.

### One rendering of each part

**`glob_matcher::part_regexes(parts, delimiter, cross_delim) ->
Vec<String>` renders each part's regex once, and everything else reads
it.** It runs in `S3GlobMatcher::parse` over the full parts, never a
truncated slice, because a `*`'s whole-ness depends on the part after
it. The result is stored on the matcher as `part_res`. In it, a whole
`*` (decided by `is_whole_component(parts, i, delimiter)`, written or
synthetic) is one or more of `not_in_regex` of the delimiter, the
delimiter right after `**` is an optional `literal_regex`, and
every other part is `Glob::re_string`.

- **Two functions put pattern text into a regex**, both in
  `glob_matcher::glob`, and nothing else does: `literal_regex(text)`, a
  text to match as it is, and `not_in_regex(chars)`, one character not in
  the set, `[^...]`. Each escapes every character (`regex::escape`, whose
  escapes also hold inside a class: `]`, `^`, `-`, `\`, `[`, and the
  `&&`, `--` and `~~` set operators). `re_string` and `part_regexes`
  build the alternatives, the delimiter, `[^d]` and the members of a
  `[!...]` from them, so `[!\]`, `[![]` and `[!&&]` mean what they say.
- The full regex is `^(?:` + `part_res` joined + `)$`, in the
  `EntityMatcher`.
- `find_prefixes` reads `part_res[i]` wherever it needs part `i`'s
  regex: the viability DFA of `split_reached`, the negated-class filter,
  `ChoiceStep` (which decides what a `Choice` keeps and continues), and
  `regex_so_far`. So discovery's partial regexes and the final decider
  read one rendering of the rule.
- `Glob::re_string` keeps its signature, since `step_cost` and
  `can_match_the_delimiter` ask what a part can match alone, and the
  rule doesn't change that.
- Discovery and the final decider read one rendering of each part by
  construction: both index the one `part_res` built in `parse`, and no
  `find_prefixes` site calls `re_string`. The oracle properties catch a
  site that drifts, as a missing or extra match.

### What the rule changes

These follow from the rule, and the tests below pin them:

- `a/*` over `[a/, a/x]` gives `OBJ a/x` alone. The marker key `a/` and
  the prefix `a/` are `a/` itself.
- `*{a,b}*/` over `[ab/a]` gives `OBJ ab/a` alone. Its trailing
  `SyntheticAny` is whole, so `ab/` does not match.
- `foo/**/*` over `[foo/, foo/a]` gives `OBJ foo/a` alone: the written
  `*` after `**/` is whole.
- `*/*` and `*d/*`, stopped at their first `*` by `--max-prefixes`, hold
  no output: the first-level directories they held (`a/`, `bd/`) match
  `*/*` only through an empty last `*`.
- `data/a/*` over `data/a/{x,y}.txt` gives the two keys and no
  `PRE data/a/`.
- `ls p/*/RUN0/*CLONE997/*` no longer sends the three `*CLONE997/`
  directories. It sends one object and the two `results/` prefixes.
- A picked folder's pattern, `pattern_for_match` of `foo/bar/` →
  `foo/bar/*`, matches `foo/bar/`'s children and not `foo/bar/` itself.
  So drilling into a folder in the TUI shows no row for the folder.

The changed fixtures kept guards that the old expectations held. Each
replacement keeps the mechanism running, and the mixed-brace ones depend
on the every-alternative approximation above. If that approximation were
replaced by per-alternative boundaries, these fixtures would need another
way to make a `*` match empty:

- `each_match_is_emitted_once`, the folder-marker case:
  `a/{,b}*` over `[a/, a/x]` gives `OBJ a/`, `OBJ a/x`, `PRE a/`. The
  mixed brace lets the `*` match empty, so the marker key `a/` and the
  directory `a/` are both matches, and the directory comes from
  `scanned_dir_matches` beside the scan that lists the key.
- `each_match_is_emitted_once`, "a directory match is not scanned again
  by a later `Any`": `*{a,b}*{/,}` over `[ab/a]` gives `OBJ ab/a`,
  `PRE ab/`. The brace's empty alternative keeps the trailing
  `SyntheticAny` from being whole, so `ab/` is a directory match of the
  whole pattern, again through `scanned_dir_matches`.
- `discovery_stopped_at_max_prefixes_reports_the_limit` keeps `*/*`
  (limit 3) and `*d/*` (limit 1) with their empty output, and adds
  `*{/,}*` (limit 3) and `*d{/,}*` (limit 1). In those, the stopped
  step's common prefixes match the whole pattern, so they exercise
  `held_output`'s path that sends a stopped scan's matching prefixes.

### Tests

The independent checks of the rule are the example table,
`picked_should_match` and the CLI case. `full_pipeline_equals_oracle`
and `find_prefixes_returns_every_oracle_match` check that the pipeline
equals the regex, which keeps discovery honest under the stricter
partial regexes. They do not check which `*`s are whole: a wrong
classification is in both the pipeline and the oracle.

- `glob_matcher::tests::a_star_component_never_matches_an_empty_component`:
  one table, each row run in both `cross_delim` modes through the real
  `S3Engine` over a `FakeKeyspace`, comparing the sorted `(kind, key)`
  list against a per-mode expectation. The rows:
  - `parent_prefix`: `foo/*` over `[foo/a, foo/b, foo/c]` gives the
    three keys, and no `PRE foo/`.
  - `folder_marker`: `foo/*` over `[foo/, foo/a]` gives `OBJ foo/a`
    alone.
  - `empty_middle`: `a/*/b` over `[a//b, a/x/b]` gives `OBJ a/x/b`
    alone.
  - `trailing_delimiter`: `foo/` over `[foo/, foo/a]` gives `OBJ foo/a`
    alone.
  - `class_is_a_literal`: `foo[/]*` over `[foo/, foo/a]` gives
    `OBJ foo/a` alone.
  - `brace_left`: `{a/,b/}*` over `[a/, a/x, b/y]` gives `OBJ a/x` and
    `OBJ b/y`.
  - `brace_right`: `*{/a,/b}` over `[/a, x/a, x/c]` gives `OBJ x/a`.
  - `empty_alternative_left`: `{,a/}*` over `[/, a//, b]` gives `OBJ b`
    and `PRE a/`.
  - `empty_alternative_right`: `*{/a,}` over `[/, /a, x, x/a]` gives
    `OBJ x`, `OBJ x/a` and `PRE x/`. The same test checks
    `matches_key` directly: `*{/a,}` matches neither `/a` nor `/`.
  - `star_alone`: `*` over `[root.txt, dir/x]` gives `OBJ root.txt` and
    `PRE dir/`.
  - `star_after_recursive_delimiter`: `**/*` over `[a/]` gives `OBJ a/`.
  - `star_after_recursive`: `foo/**/*` over `[foo/, foo/a]` gives
    `OBJ foo/a` alone.
  - `synthetic_after_recursive`: `a/**/` over `[a/, a/x]` gives both
    keys.
  - `question_takes_the_delimiter`: `a?*` over `[a/x]` gives nothing
    with `cross_delim` off, and `OBJ a/x` and `PRE a/` with it on.
  - The controls, which must keep matching empty: `inside_a_component`
    (`a*` over `[a/x]` gives `PRE a/`), `recursive` (`foo/**` over
    `[foo/, foo/a]` gives both keys), `literal` (`foo` over `[foo/a]`
    gives `PRE foo/`), and `mixed_brace` (`{a/,b}*` over `[a/x]` gives
    `OBJ a/x` and `PRE a/`).
- `tests/integration.rs` `test_canonical_prefix_output` has
  `star_component_skips_the_parent_prefix`. It runs `ls 'foo/*'` over
  `[foo/a, foo/b, foo/c]`, the CLI path against the S3-compatible
  server, and its output must hold no `PRE`.
- `pattern_for_match_matches_exactly_its_key`: a near key matches a
  folder's picked pattern when it is the folder followed by one or more
  non-delimiter characters, then at most one delimiter.
- The proptests' key generator (`key_strategy`) sometimes makes an
  empty segment, so a key can hold two delimiters in a row or start with
  one. `generators_produce_folder_markers_and_delimiter_alternatives`
  counts such keys and fails if there are none, so the oracle properties
  always see empty components.
- `a_match_may_be_a_folder_once`: the table of *A match may be a folder,
  once*, in the modes it names, through the real `S3Engine`, comparing the
  sorted `(kind, key)` list. The oracle can't check this rule, since it
  reads the same `EntityMatcher`.
- `an_empty_alternative_matches_the_folder_with_an_empty_name`: `{bac,}`
  over `/b`, `/` and `//b` gives `PRE /`, over `b` gives nothing, and `*`
  over `/b` gives nothing. Both engines' `get_exact` are run.
- `the_empty_candidate_is_checked_like_the_others`: the fake's request log
  holds one listing under `/` with `max_keys = 1` and no HeadObject of
  `""`, and when that listing fails the run goes on with one error.
- `prop_renaming_the_delimiter_changes_nothing` is the check of the
  delimiter that doesn't read the regex on both sides. It generates a
  token pattern and keys with `/`, writes both again with another
  delimiter, sometimes in brackets, and requires the same output with the
  delimiter renamed, for both `cross_delim` modes. The delimiter is drawn
  from the characters special to the glob parser or to the regex crate:
  `* ? [ {`, `] } , ! -`, and `. | ^ \ $ ( + & ~ #`. It skips an
  alternative that would hold a `,` or `}` delimiter. It fails unless a
  minimum share of its cases has output, so it can't pass on listings that
  are empty on both sides.
- `prop_a_negated_class_matches_what_it_does_not_hold`: over sets of those
  same characters, `not_in_regex(set)` matches `c` exactly when `set`
  doesn't hold it.
- `a_bracketed_delimiter_is_the_delimiter`: `foo[*]*` and `foo[*]` with
  `*`, `foo[[]*` with `[`, and, with `.` and `|`, a pattern ending in `*`
  and one with a `*` component, in both modes. `[!]` is refused.
- The same property checks each case against the oracle, so the oracle
  runs over those delimiters too. `case_strategy` keeps its two delimiters, because the
  committed seeds replay that exact strategy. No property excuses a
  disagreement: the seeds for `[!a]` over `::` and `*:?` over `a:::`
  replay against plain equality. The oracle properties also check that
  every reported entry starts with the pattern's literal lead
  (*Downloads*).

## Session cache

**Status: the seam, the fake keyspace, the run's cancellation and error
control (`RunControl`), a minimal session
(`crates/s3glob-core/src/session.rs`), the cache that stores nothing
(`PassThrough`), the page cache (`crates/s3glob-core/src/cache.rs`) and the
session oracle over both are built. No subcommand runs a session yet.** This
section is the design for the persistent-mode work: a long-lived session
that caches what it has listed. Implementation tasks build against it. A
rule decided during implementation is changed here first.

### Scope

What this design adds:

- a **listing seam**: two traits below `S3Engine`, one with continuation
  tokens (`PageSource`) and one without (`ListingSource`);
- a **cache** of listing records. Each record has a lifecycle (Absent,
  Open, Stopped, Exhausted), and one function writes all of them;
- **derived answers**: when a record determines S3's answer to a request,
  the cache serves that request without calling S3;
- **freshness**: when each page was listed, reported with every answer;
- a **session** that runs queries over the cache, with a supersession
  policy chosen at construction;
- **one owner for the error policy**.

Out of scope: refresh policy, eviction and on-disk storage (task 015),
and what history annotations mean (task 007). The representation must
not rule out on-disk storage later (see *Freshness and storage*).

### The seam

```
Session<C> ──► S3GlobMatcher ──► S3Engine<L: ListingSource>
   │                                     │
   │                       ┌─────────────┴─────────────┐
   │                  Direct<S>                 CachedSource<S> (per-query handle)
   │               (ls, dl, oracles)                   │
   └── Arc<C: SessionCache> = Arc<Cache<S>> ◄──────────┘
                           │      (owns S)
                  S: PageSource
            ┌───────────┴────────────┐
         Bucket                 FakeKeyspace (tests)
   (Retrier, adaptive
    parallelism)
```

**`PageSource`** is one ListObjectsV2 call and one HeadObject call. `Bucket`
implements it (retried by the `Retrier`), and the test fake (`FakeKeyspace`,
`crates/s3glob-core/src/listing/fake.rs`) implements it with real
ListObjectsV2 semantics. It is the only trait that carries continuation
tokens.

- `list_page(request) -> Result<RawPage, PageError>`. The request is
  prefix, optional delimiter, optional `max_keys`, and an optional
  position: a continuation token or a `StartAfter` key. The page has the
  objects, the common prefixes, `is_truncated`, and the next token.
- `head_object(key) -> Result<Option<S3Object>, PageError>`. Not-found is
  `None`, not an error. `Bucket` decides it from the SDK's
  `is_not_found`, so neither the engine nor the cache has to build SDK
  errors.
- `page_size()`: how many entries a full page holds. That is 1000 for
  `Bucket` (S3's default and maximum `max-keys`) and the configured value
  for the fake.
- `identity() -> BucketIdentity`: bucket name, region and endpoint. The
  endpoint is a best-effort label: the client resolves its own endpoint,
  and `connect::load::s3_endpoint_url` repeats the SDK's precedence to name it, so
  a new SDK endpoint source could make the two differ. On-disk storage
  (task 015) must settle exactly how the identity is obtained before a
  cache outlives its process.

`PageError` has **no cancelled variant**. Task 004 cancels by dropping
the future, so a cancel never reaches the cache as an error. It can never
take a `Failed` row of the event table and drop a good token.

**`Pages<S: PageSource>`** follows tokens one call at a time and sorts
each page's end into a `PageEnd`: `More(token)`, `Done`, or `Stuck` (S3
said there was more but gave no token, or gave the token it was sent). It reports `Stuck` as an error
after the last good page. `Pages` is the one decider for whether a
listing continues. The cache reads its `PageEnd` and never classifies a
page itself.

**`ListingSource`** is what `S3Engine` is generic over. It has no tokens:

- `list_pages(prefix, delimiter) -> stream of Result<Page>`. Its
  `has_more()` is true while the listing may return more pages.
- `list_first_page(prefix, max_keys) -> Result<FirstPage>`: no
  delimiter. The page has the objects and `truncated`.
- `any_key_under(prefix) -> Result<bool>`: the existence check that
  `check_prefixes` and `get_exact` make: one page with `max_keys = 1`,
  reading only `key_count > 0`.
- `head_object(key) -> Result<Option<S3Object>>`.
- `page_size()`: forwarded from the `PageSource`.
  `S3Engine::scan_prefixes`'s flat-dense cutoff divides by `page_size()`;
  the engine has no literal page size.
- `identity()`: forwarded from the `PageSource`. The engine names the
  bucket in its error messages with it.

The single-request methods return errors with no context: the engine
says what it was doing ("checking that … exists", "listing …"), as one
method serves several purposes. A listing's errors name the listing.

`Page` and `FirstPage` hold `S3Object`s and common-prefix strings. They are
allowlists: only the fields the engine reads cross the seam, as plain data.
They never carry the SDK output type or a continuation token. The matcher's
own object lists, `ScanResult.objects` and `PrefixSearchResult.objects`,
hold `S3Object` too, not the SDK `Object`. The conversion from the SDK type
happens once, in `Bucket`: the conversion functions are private to
`crates/s3glob-core/src/bucket.rs`, so outside tests no other module can
build an `S3Object` from SDK output (tests use a `test-support` helper).

Two types implement `ListingSource`:

- **`Direct<S>`** has no cache: each question is one request, or one
  listing, to `S`. `ls` and `dl` use `Direct<Bucket>`. The oracles use
  `Direct<FakeKeyspace>`.
- **`CachedSource<S>`** is a cheap per-query handle: a clone of the
  `Cache<S>` plus that query's `CoverageReport`.

**`Cache<S>` owns its source.** It is a handle on shared state (an
`Arc` inside), so `SessionCache::source(&self, ..)` can hand each query
a `CachedSource` that shares the records. It is keyed by the
`BucketIdentity` it takes from `S`. A session reaches S3 only through its `SessionCache`:
`Session<C>` holds an `Arc<C>` and no `S`. `Cache<S>` is that cache in
a session that caches; `PassThrough<S>`, which sends every question to
`S`, is another (see *Session and supersession*).

**S3 Express directory buckets are not cached.** They don't list in byte
order, so `covers_run` is unsound for them. For a bucket whose name ends
in `--x-s3`, `Cache::new` builds a pass-through cache: `plan` answers
every question with Miss and no lease, and the `CoverageReport` gives the
reason `DirectoryBucket`. If a bucket is misnamed, the order check in
`apply` (row 26) is the backstop: the first out-of-order page switches
the cache to pass-through for the rest of the process. Heads have no
order, so only pages are checked.

`download` keeps calling `Bucket::get_object` directly. Downloads are not
listings and are not cached.

### Listing records

The cache stores **listing records**. A record is what one listing
lineage saw, and its key is the request that produced it:

- `RecordKey::Recursive { prefix }`: listings with no delimiter. Its
  entries are the keys under `prefix`.
- `RecordKey::Delimited { prefix, delimiter }`: listings with a
  delimiter. Its entries are one level: the direct objects and the common
  prefixes, in one sequence.

A record holds:

- its pages, in order. Each page is an `Arc` chunk of entries in S3 order
  (UTF-8 byte order, which is `str`'s `Ord`), with its `listed_at` and
  whether it was fetched at full `page_size()`. An empty listing still
  stores its one empty page, so an answer read from an empty Exhausted
  record has an age;
- a `RecordState`;
- a generation number, which increases each time `apply` creates or
  replaces the record.

| `RecordState` | Meaning |
| --- | --- |
| `Open(Resume::Token(t))` | Listed from the start through the last entry `f`. S3 said there is more. `t` resumes right after `f`. |
| `Open(Resume::StartAfter)` | As above, but resuming with `StartAfter = f`. Recursive records only: the constructor refuses a delimited key, because AWS doesn't document how `StartAfter` combines with a delimiter (it may repeat a common prefix). The cache never sends that combination, and the fake refuses it. |
| `Stopped` | Listed from the start through `f`. S3 said there is more, but there is no usable way to resume. |
| `Exhausted` | Every entry of the request was listed. Terminal while there is no refresh policy. |

A request with no record is **Absent**. Every record starts at the
beginning of its request, because only a listing from the beginning (or
a single page) creates one.

**What each page proves.** A page proves the entries from just after the
previous page's last entry through its own last entry, as of its
`listed_at`. The first page's interval starts at the beginning of the
request. The last page of an Exhausted record proves through the end of
the request. A resumed page proves its interval at the later time it was
fetched, because a token or `StartAfter` lists from that position as the
bucket is then.

A record **knows** a key `K` (`ListingRecord::knows`) when the record is
Exhausted, or `f ≥ K`. For a delimited record this is counted in
entries: a common prefix up to `f` is known to exist, but nothing is
known about what is under it.

The **run** of a prefix `P` is all the strings that start with `P`. They
are contiguous in byte order. A record **covers the run of `P`**
(`ListingRecord::covers_run`) when it is Exhausted, or when its `f` is
greater than `P` and does not start with `P`. In the second case, `f`
sorts after every string in the run. The run of `""` is covered only by
an Exhausted record.

The cache also keeps **head records**. Each one is a `Found(S3Object)` or
`NotFound` outcome of HeadObject for one key, with its `listed_at`.

### Serving a request

`Cache::plan(question)` decides how a `CachedSource` serves each call.
The question is one of: `Listing { prefix, delimiter }`,
`FirstPage { prefix, max_keys }`, `AnyKeyUnder { prefix }`, or
`Head { key }`. Under **one lock acquisition**, `plan` picks the mode
and, for a live mode, takes the key's `Lease` if no one else holds it.
It picks exactly one mode:

1. **Hit**: some record's `ListingRecord::answer` returns an answer. The
   cache replays it and calls nothing below. If several records answer,
   it uses the one whose pages read have the newest oldest-`listed_at`.
   On a tie, the first record met in this walk wins: each prefix of the
   subject (the listing's prefix, or the head's key), shortest first
   from `""`. At each prefix it meets the recursive record, then the
   delimited records in delimiter order. The head record comes last.
   Tied answers hold the same entries, and the coverage entry records no
   record, so the order decides only the page boundaries the replay
   uses. An exact replay keeps the record's stored page ends; a derived
   answer is cut again at `page_size()`.
2. **Resume**: the question is a `Listing`, the record with exactly
   its key is `Open`, and `plan` takes its lease. The cache replays that
   record's stored pages, then lists from its `Resume` position. The
   lease is `Lease::resumed`.
3. **Miss**: the cache lists from the beginning (`Lease::fresh`), or
   fetches one page or one head (`Lease::single`, or no lease for heads).
   A question whose key's lease another query holds is a Miss with no
   lease (row 28), **including one that would otherwise Resume**: it
   lists from the beginning and records nothing. So a Resume always
   holds its record's lease, and no replay is ever followed by a live
   listing that records nothing.

`plan` returns `Plan::{Hit(Replay), Resume(Lease, Replay), Miss(Option<Lease>)}`.
A Resume carries its lease in the type, so a Resume without the lease
cannot be built; a Miss carries `None` exactly when another query holds
the key's lease, the question is a `Head`, or the cache is pass-through.

A **`Lease`** carries the record key, the lineage kind (`Fresh`,
`Resumed { via: Token | StartAfter }`, `Single`), whether it has
delivered a page yet, and the record generation `plan` saw. Its
constructors are private to the cache module and check the state they
were given:

- `Lease::fresh` accepts only Absent or Stopped;
- `Lease::resumed` accepts only Open;
- `Lease::single` accepts anything but Exhausted.

So a fresh listing over an Open or Exhausted record cannot be
constructed. A listing that doesn't get the lease is served normally and
records nothing. A Lease cannot be cloned, and it is released when it is
dropped, which also happens on a cancel and on a panic unwind.

The modes never mix. No mode merges a replay with a live listing from
the beginning, so no entry is emitted twice. Resume continues from the
position recorded with the page whose last entry is `f`, and S3 yields
only entries after `f`. `apply` checks that (see *Invariants*).

Candidate records for a question about `P` are: the recursive records of
every prefix of `P` (including `P` and `""`), the delimited records of
every prefix of `P`, and, for `Head`, the head record of the key.
Finding them takes one map lookup per prefix length. An exact replay
(the record's own request, every page full) clones the `Arc` page chunks
under the lock, so it costs O(pages), not O(entries). A derived answer (a
narrower prefix, one level of a recursive record, or pages re-cut to the
page size) filters the record's run under the lock, so it costs
O(entries in the run).

### How a listing ends, and what it records

`cache::record::apply` is the **only writer of records**. Its logic lives in the
`cache::record` submodule, and that submodule exposes one mutating entry
point, `pub(super) fn apply(lease, event) -> Applied`. `plan` lives in
the parent module and cannot write. `Applied` is `#[must_use]`: it
carries the entry's new reason as an `Option<Recording>`, where `None`
means unchanged, and, after row 26, the order-violation error.

`apply` takes the `Lease` by value and hands it back only after
`Page(More(_))`, the one event after which the lineage can continue.
After `Page(Done)`, `Page(Stuck)` or `Failed` no lease remains, so a call
after `Stuck` (row 12a) does not compile. Row 27 keeps a `debug_assert`:
that leases are exclusive across queries is a property of `plan`, which
no local type can express. The listing path and the single-page path both forward what
`apply` decided, so the order check and what follows it have one
decider.

`apply` receives a lease and one event:

- `Page(More(t))`, `Page(Done)` or `Page(Stuck)`, with the page;
- `Failed`: a request to the inner source returned an error after
  retries.

The seam's errors map onto events like this. `Pages::next` returns a
`listing::ListingError` (`crates/s3glob-core/src/listing.rs`), and a single
page or a head returns a `PageError`:

| Error | Event |
| --- | --- |
| `listing::ListingError::Failed { source: PageError, .. }` | `Failed` |
| `listing::ListingError::Stuck`, the error `Pages` makes itself after a `Stuck` page | none: no request was sent. It is forwarded, and `apply` is not called; row 12a is impossible by type (below). |
| `PageError` from a single page or a head | `Failed` (rows 25 and 31) |

`glob_matcher::ListingError { Request, PrefixLimit }` is a different
type, above the seam: it is what the match stream carries (see
*Discovery limits*). The cache never sees `PrefixLimit`. Every error the
cache forwards, its own order-violation error included, reaches the
match stream as `Request`.

Stopping early (a cap or a cancel) is not an event: the caller drops the
stream, and nothing is written. Each page is applied **when it arrives,
before it is forwarded**, so the record never depends on how the listing
ends.

Whenever `apply` creates or replaces a record (rows 1–3, 5–7, 20, 21
and 23), it returns the new generation to the lease, so the same
lineage's next page finds its own generation. Leases are exclusive per
key, so nothing else can change a record's generation while a lease is
held. Every row therefore sees the lease's generation equal to the
record's, and row 27 is unreachable. "Page seen" means this lease has
already applied a page. After a fresh
lineage's first page, the record is that lineage's own `Open` record.
The delimiter changes no row except row 16. It only changes what an
entry is. `f′` is the last entry of the new page, and `f` is the
record's last entry before it.

| # | Lineage | Page seen | Record state | Event | New state | Reason in `CoverageReport` |
| --- | --- | --- | --- | --- | --- | --- |
| 1 | Fresh | no | Absent | `Page(More(t))` | `Open(Token(t))` | `Recorded` |
| 2 | Fresh | no | Absent | `Page(Done)` | `Exhausted` | `Recorded` |
| 3 | Fresh | no | Absent | `Page(Stuck)` | `Stopped` | `Recorded` |
| 4 | Fresh | no | Absent | `Failed` | Absent | `NoPage` |
| 5 | Fresh | no | Stopped | `Page(More(t))` | `Open(Token(t))`: the record is replaced, with a new generation | `Recorded` |
| 6 | Fresh | no | Stopped | `Page(Done)` | `Exhausted`, replaced | `Recorded` |
| 7 | Fresh | no | Stopped | `Page(Stuck)` | `Stopped`, replaced | `Recorded` |
| 8 | Fresh | no | Stopped | `Failed` | unchanged | `NoPage` |
| 9 | Fresh or Resumed | yes | `Open` (its own) | `Page(More(t))` | `Open(Token(t))`, extended | `Recorded` |
| 10 | Fresh or Resumed | yes | `Open` | `Page(Done)` | `Exhausted` | `Recorded` |
| 11 | Fresh or Resumed | yes | `Open` | `Page(Stuck)` | `Stopped` | `Recorded` |
| 12 | Fresh or Resumed | yes | `Open` | `Failed` | unchanged (keeps the last page's position) | `Recorded` |
| 12a | Fresh or Resumed | yes | `Stopped` (by this lineage, after row 11 or 15) | any | impossible by type: `apply` consumes the lease on `Page(Stuck)` and returns none, so the lineage has no lease to apply with. (`Pages` also sends no request after `Stuck`, and its `Stuck` error maps to no event.) | unchanged (stays `Recorded`) |
| 13 | Resumed (any `via`) | no | `Open` | `Page(More(t))` | `Open(Token(t))`, extended | `Recorded` |
| 14 | Resumed (any `via`) | no | `Open` | `Page(Done)` | `Exhausted` | `Recorded` |
| 15 | Resumed (any `via`) | no | `Open` | `Page(Stuck)` | `Stopped` | `Recorded` |
| 16 | Resumed via `Token` | no | `Open(Token(t))` | `Failed` | recursive: `Open(StartAfter)`; delimited: `Stopped` | `NoPage` |
| 17 | Resumed via `StartAfter` | no | `Open(StartAfter)` | `Failed` | unchanged | `NoPage` |
| 18 | Single | — | Absent | `Page(Done)` | `Exhausted` | `Recorded` |
| 19 | Single | — | Absent | `Page(More(_))` or `Page(Stuck)` | `Stopped` (no position kept) | `Recorded` |
| 20 | Single | — | Stopped | `Page(Done)` | `Exhausted`, replaced | `Recorded` |
| 21 | Single | — | Stopped | `Page(More(_))` or `Page(Stuck)`, with `f′ > f` | `Stopped`, replaced | `Recorded` |
| 22 | Single | — | Stopped | `Page(More(_))` or `Page(Stuck)`, with `f′ ≤ f` | unchanged | `NotNewer` |
| 23 | Single | — | `Open` | `Page(Done)` | `Exhausted`, replaced | `Recorded` |
| 24 | Single | — | `Open` | `Page(More(_))` or `Page(Stuck)` | unchanged | `NotNewer` |
| 25 | Single | — | any | `Failed` | unchanged | `NoPage` |
| 26 | any | any | any | a page that fails the order check | the record is removed (Absent), and the `Cache` switches to pass-through for the rest of the process. A listing forwards the page, then an order-violation error, then ends. A single page is not returned: its method returns the order-violation error instead. | `OrderViolation` |
| 27 | any | any | generation differs from the lease's | any | unreachable (see above). A `debug_assert` in `apply` refuses the event. | `StaleLease` |
| 28 | no lease (another query holds the key's lease; the question is served as a Miss, even one that would have Resumed) | — | — | — | unchanged | `LeaseHeld` |
| 29 | pass-through cache (directory bucket, or after row 26), including a lease taken before the switch | — | — | any, heads included | unchanged; nothing is written | `DirectoryBucket` or `OrderViolation`; an entry whose lease predates the switch keeps the reason it had |
| 30 | head (no lease) | — | any head record | found or not found | kept if its `listed_at` is later than this one's, otherwise replaced | `Recorded` |
| 31 | head (no lease) | — | any | `Failed` | unchanged | `NoPage` |

Combinations that cannot be constructed have no row: a Fresh lease on
Open or Exhausted, a Resumed lease on anything but Open, a Single lease
on Exhausted (`plan` always answers it), and `StartAfter` on a delimited
key. A cap or a cancel is a drop, which applies nothing. The reason for
a query that dropped before its first page is `NoPage`.

Decisions behind particular rows:

- **Rows 5–7 replace a Stopped record when the new listing delivers its
  first page**, not when it starts. Until then the old record still
  answers what it can.
- **Row 16 drops the token.** A token that fails on its first use is most
  likely expired: S3's tokens are opaque, and a reloaded record may hold
  an old one. A recursive record then resumes with `StartAfter = f`,
  which never expires and also survives a restart. A delimited record
  re-lists from the start, because AWS doesn't document how `StartAfter`
  combines with a delimiter. A later failure (row 12) keeps the newer position.
- **Row 17 keeps `StartAfter`.** A recursive record whose `StartAfter`
  resume keeps failing retries each time it is asked. That is acceptable:
  `StartAfter` cannot go stale, so a repeated failure is S3 failing, and
  each attempt forwards the error to the query that asked.
- **Single pages (rows 18–25) keep no position and only ever upgrade a
  record.** A non-truncated page proves the whole request, so it
  replaces Stopped or Open with Exhausted. A truncated one replaces a
  Stopped record only if it reaches further. That is how
  `expand_recursive_frontier`'s `probe_prefix(P, 1000)` caches a prefix
  that `check_prefixes` already left as a one-key Stopped record.
- **Head records take no lease.** A head is one key's current state, so
  the newest wins. A head's `listed_at` is the time its request was sent,
  and row 30 keeps whichever record has the later one (it replaces the
  stored head unless that one `is_after` the new one), so a slow
  response to an older request cannot overwrite a newer answer.
- **Row 26 on a single page returns the error, not the page.** A
  single-page method returns one result, so it cannot forward the page
  and then the error as a listing does. Returning the page and noting
  the violation only in the `CoverageReport` would be silent. What the
  query sees depends on the caller. `check_prefixes` and `get_exact`
  report the error, so the query ends `Failed`. A `probe_prefix` during
  `**` expansion swallows it: expansion sets the prefix aside and lists
  it whole later, which reports nothing. That later listing runs through
  the cache that has just switched to pass-through, so it lists straight
  from S3 and the results stay correct. The query can end `Completed`;
  the probe's entry, with reason `OrderViolation`, is the trace.
- **Pass-through is one-way.** After row 26, everything is pass-through,
  including listings already holding a lease on another key: their later
  pages take row 29 and record nothing. The cache's mode is a state with
  no transition back to caching.
- **Row 28 turns a Resume into a Miss.** Without the lease a Resume could
  not record what it lists, so it would replay the record and then list
  live without writing. Listing from the beginning instead keeps the
  modes apart: a Resume always holds its lease.
- **A capped page is recorded whole.** `scan_prefixes` truncates its
  result to `max_prefixes`, but the page it received proves every entry
  on it.

Every request the engine makes is in this table. `S3Engine::scan_prefixes`
and `get_all_children` make listings (rows 1–17). `probe_prefix`,
`check_prefixes` and `get_exact`'s directory check make single pages
(rows 18–25). `get_exact`'s key check is a HeadObject (rows 30–31).

### What a hit replays

`ListingRecord::answer(question)` is the **one decider for derived
answers**. It returns the entries S3 would list for the question, or
`None`. `None` is always safe: the cache then calls S3.

**Page boundaries.**

- A replay of a record with exactly the question's key, whose pages were
  all fetched at full size, uses the **page ends it stored**. That is
  what S3 actually returned.
- Every other replay is cut into pages of `page_size()` entries, counting
  common prefixes and objects together the way S3's `max-keys` does.

So the promise is this. Against the fake, every replay equals a direct
listing page for page. Against real S3, the entries are always S3's
entries, and exact-key replays keep S3's boundaries. Derived replays
assume full pages; S3 may return shorter ones. Only the page-counting
heuristics in `scan_prefixes` can see that difference, never the
results.

Each cell, for a question about prefix `P` (or key `K`). For `FirstPage`,
`n` is `min(max_keys, page_size())`, because S3 caps `max_keys` the
same way.

| Question | Recursive record of `A` (`A` is a prefix of `P`) | Delimited record of `(Q, d)` (`Q` is a prefix of `P`) |
| --- | --- | --- |
| `Listing { P, none }` | If it covers the run of `P`: the keys that start with `P`. Otherwise `None`. | `None`. A level never proves what is under its common prefixes. |
| `Listing { P, d′ }` | If it covers the run of `P`: the keys that start with `P`, grouped at the first `d′` after `P` into direct objects and common prefixes. That is **exactly one level**: each common prefix is `P` plus the remainder up to and including its first `d′`, emitted once. Otherwise `None`. | If `d′ = d`, `P = Q + s` with no `d` in `s`, and the record covers the run of `P`: its entries that start with `P`. When `P = Q` this is the whole record, which requires Exhausted (`plan` resumes an Open record of this key). If `d′ ≠ d`, or `s` contains `d`: `None`. |
| `FirstPage { P, n }` | Let *run* be the known keys that start with `P`. If it covers the run of `P`: the first `n`, truncated iff *run* has more than `n`. If not, but *run* has more than `n`: the first `n`, truncated. If `A = P`, the record is Open or Stopped, and *run* has exactly `n`: those `n`, truncated (S3 said there is more). Otherwise `None`. | `None` |
| `AnyKeyUnder { P }` | `true` if a known key starts with `P`. `false` if it covers the run of `P` and none does. Otherwise `None`. | With `P = Q + s`. If `s` has no `d`: `true` if a known entry starts with `P`, `false` if it covers the run of `P` and none does. If `s = x + d + rest`, let `C = Q + x + d`: `true` if `rest` is empty and `C` is a known common prefix; `false` if it covers the run of `C` and `C` is absent; otherwise `None`. |
| `Head { K }` | `NotFound` if it knows `K` and `K` is not a known key. Otherwise `None`. | With `K = Q + s`. If `s` has no `d`: `NotFound` if it knows `K` and `K` is not a known direct object. If `s = x + d + rest`: `NotFound` if it covers the run of `C = Q + x + d` and `C` is absent. Otherwise `None`. |

Head records answer only `Head` of their own key, with `Found` or
`NotFound`.

**Why a narrower delimited listing can be answered from a level.** Take a
delimited record of `(Q, d)` and a question `Listing { P = Q + s, d }`
where `s` contains no `d`. Every key `K` under `P` is `Q + s + r`. Since
`s` has no `d`, the first `d` after `Q` in `K` is the first `d` after
`P`, and it lies in `r`. So:

- `K` is a direct object of `Q`'s level exactly when it is a direct object
  of `P`'s level;
- otherwise its common prefix is the same string in both:
  `Q + s + r[..=d] = P + r[..=d]`.

Conversely, an entry of `Q`'s level that starts with `P` is either a key
under `P`, or a common prefix `C = Q + x + d` with `s` a prefix of `x`
(`s` has no `d`), so every key under `C` is under `P`. So `P`'s level is
exactly the entries of `Q`'s level that start with `P`, and they are
contiguous. Covering the run of `P` makes the answer complete.

Worked cases, for a record of `("data/", "/")`:

- `P = "data/a"`: the entries starting with `data/a`, such as the object
  `data/a`, the object `data/a.txt`, and the common prefixes `data/a/` and
  `data/ab/`. That is what S3 lists for prefix `data/a` with delimiter
  `/`. This is how a query for `data/a*` after `data/*` becomes a hit.
- `P = "data/a/"`: `s = "a/"` contains `/`, so `None`. The level knows only
  that `data/a/` exists, not what is in it, so `data/*` followed by
  `data/a/*` lists `data/a/`.
- `P = "data/a//b"`: `s` contains `/`, so `None`.

**A listing never answers `Found`.** HeadObject returns different
metadata from ListObjectsV2: `S3Object::from_head_object` has no
checksum algorithms or restore status. So a `Found` built from a listing
would differ from what S3 returns for the HeadObject. Absence carries no
metadata, so a listing can answer `NotFound`.

Grouping and page cutting are private to the cache module. The fake
keyspace has its own, written separately, so the oracles never compare
the cache against a copy of itself.

### Freshness and storage

Every page keeps the time it was listed, a `ListedAt` from the cache's
injected `Clock` (wall time, so it means something after a restart),
read just before the request is sent. **An answer reports the
oldest `listed_at` of the pages it reads**: the pages whose proven
intervals (see *Listing records*) meet the run or key it asks about.
An answer is only given once the record lists as far as that run or
key, and the intervals tile the record up to its last entry, so some
page always meets; there is no fallback to other pages. A
page's `listed_at` is the time its request was sent, the same rule as for
heads. That time is never later than the moment S3 produced the page, so a
reported age is never too young. A Resume reads every stored
page it replays and every live page after them. Pages within one record
can therefore have different times, and an answer that spans them
reports the oldest.

A query's `CoverageReport` (`crates/s3glob-core/src/session.rs`) holds one
entry per question its source served, in the order of the `plan` calls that
made them. The session makes an empty report for each query and hands it to
`SessionCache::source`. Each `CachedSource` appends one entry for every
question it serves:

- the question;
- the mode: Hit, Resume or Miss;
- a `Recording` reason, a closed enum: `Recorded`, `NoPage`, `NotNewer`,
  `OrderViolation`, `StaleLease` (unreachable, see row 27), `LeaseHeld`,
  `DirectoryBucket`, `NotApplicable` for a Hit, or `NotCached`;
- `listed_at`: the oldest `listed_at` of the pages or head the answer
  read, or none when it read nothing (a request that failed before its
  first page, or a listing dropped before it).

An entry is appended when its question is planned, so a dropped listing
still leaves one. Its starting reason comes from the plan:

| Plan | Starting reason |
| --- | --- |
| Hit | `NotApplicable`, and it stays so |
| Resume, or a Miss holding a lease (a caching `Cache`) | `NoPage` |
| Miss without a lease, because another query holds it | `LeaseHeld` |
| Miss in a `Cache` in pass-through mode | `DirectoryBucket` or `OrderViolation` |
| `Head` (never leased), in a caching `Cache` | `NoPage`. A head whose answer arrives after the cache switched to pass-through takes the switch's reason (`DirectoryBucket` or `OrderViolation`); its `listed_at` is recorded as usual. |

After that, **only `apply` changes the reason**: the entry takes the
reason of the last applied row that sets one (rows 12a and 29 leave
it). **`listed_at` is updated on every
page or head the source receives, applied or not**, so a lease-held Miss
and a pass-through cache still report the age of what they served. A
Hit's `listed_at` is that of the pages its answer reads; a Resume's is
seeded with the oldest of the pages it replays, then lowered by any live
page that is older (none is, in practice).

`PassThrough<S>`, the session cache that stores nothing, appends an
entry with mode Miss and reason `NotCached` for every question.
`NotCached` is that type's alone: the entry with it is built by a
constructor private to `PassThrough`, so no `Cache` can produce it. A
`Cache` in pass-through mode says why it is (`DirectoryBucket` or
`OrderViolation`).

The report's `oldest_listed_at` is the oldest `listed_at` over all its
entries. The session reports it and the full report when the query
ends. Matches streamed during the query carry no time: one match
can depend on several listings.

`Cache::regions()` returns a `RegionView` for each record: its key, its
state kind (open, stopped, or exhausted), `f`, and the oldest and newest
page times. A `RegionView` carries **no continuation token**, so no token
reaches daemon output. `RegionView` and the per-query
`CoverageReport` are what history annotations (task 007) can read. The
cache exposes them and makes no claim about what they mean between
queries.

Records are plain data: strings, `S3Object`s, times and token strings,
with no handles. Each `Cache` is keyed by its bucket identity, so a later
on-disk store can key on it. A reloaded token that no longer works falls
into row 16.

What the cache does with old data (re-list, warn, refuse) is the refresh
policy (task 015). In this design an Exhausted record is served for the
life of the process.

### Errors and cancellation

**A run** is one matcher run and, for `dl`, the downloads of what it
found. Each run has a root `CancellationToken`, which is required, not
an `Option`: a plain `ls` run has one too, fired only if its reader goes
away. The matcher
(discovery and listing) runs on `root.child_token()`, the listing token;
the downloads hold the root. Firing the root also cancels the listing
token; firing the listing token leaves the root and the downloads
running. Every task the matcher, the engine and the download pipeline
start goes through one spawn helper that ties the task to its token:
once the token has fired, the task's future is never polled again, so it
is dropped at its next `.await` and makes no request after the cancel.
The helper also counts the task in its run's task tracker
(*Session and supersession § Draining a stopped query*), and it is the
one place that sees a task panic: it catches the unwind and records on
the run what the task lost (*A panicked task*, below).
A task's call that can block goes to tokio's blocking pool through the
same module's `run_blocking`, or `clean_up_blocking` for a destructor
(*Downloads § No filesystem call runs on an async worker*). Such work that goes on
until it is told to stop is a `StoppableWork`, whose end can be waited for.
Clippy `disallowed-methods` rejects `tokio::spawn` everywhere else, and
with it every other way to start a task or a thread (`spawn_blocking`,
`spawn_local`, `JoinSet::spawn`, `Handle::spawn`, `std::thread::spawn`,
and the `tokio-util` spawn paths listed in *Draining a stopped query*);
scoped threads (`std::thread::scope`) are not banned. Everything outside `RunControl`
sees a run's tokens as `RunToken`, which can be watched (`is_cancelled`,
`cancelled`) and spawned on but has no way to fire.

**One owner for keep-going, fail-fast and cancel: the run's
`RunControl`.** The caller (`main`, or the `Session` for a query) builds
one `RunControl` per run from the `ErrorPolicy`; `RunControl::new` makes
the run's root token itself, so no caller holds a token it could fire.
The caller passes the `RunControl` to the run: `get_objects` takes the run's
`MatchSender`, which holds the `RunControl`, never a policy.
`RunControl::new` is the only function that accepts an `ErrorPolicy`,
and `RunControl` never hands the policy out. Nothing else fires a run's
tokens: a failure is reported with `RunControl::report(FailureKind)`,
and an outside cancel calls `RunControl::cancel()`. The outside cancels
are session supersession, an explicit cancel, and the reader going away
(closed stdout: `ls | head`). For `ls` the reader going away is noticed
twice: `main` cancels when `ls`'s streaming write finds the pipe closed
(sorted output is written after listing has already finished), and
`MatchSender` cancels when a send finds the match stream's receiver
dropped. `dl` never cancels on a closed stdout: the downloaded files are
its output, so downloads go on and only the printing stops.

Its vocabulary is closed enums:

- `FailureKind { Listing, Download }`. Discovery and listing failures
  are `Listing`.
- `ReportOutcome { Continue, Stopped, AlreadyStopped }`, the answer to
  `report`. `Stopped` means this report fired a token.
- `StopCause { None, FailFast(FailureKind), NoAnswer, Cancelled }`, why the run
  stopped. `NoAnswer` is `RunControl::no_answer()`, for a failure
  that ends the run under either policy (*How long a request may take*), and
  the end of a run that gave up a stage of its listing and went on. The
  first stop wins and is never overwritten.
- `Lost`, what a panicked task took with it (*A panicked task*). A
  panic is not a `FailureKind` and records no `StopCause`: it stops
  nothing.
- `RunEnd`, what the run's readers get from `RunControl::end()`: the
  `StopCause` and the `Vec<Lost>`. Its fields are private, and its one
  accessor, `RunEnd::into_parts(self) -> (StopCause, Vec<Lost>)`, hands
  out both together. `RunControl` has no `stop_cause()`: `end()` is the
  only way to read either value, so by type a reader that words the
  cause also receives every loss.
- The stop state: `Running`, `ListingStopped` (the listing token has
  fired), `AllStopped` (the root has fired), `Ended` (a cancel found the
  run sealed and its task tracker empty: every task is gone, so there is
  nothing to stop). Only a sealed run reaches `Ended`. The session
  seals every query at its start, and the CLI seals once `main` has
  made its last spawn (*Sealing*), so session queries, `ls` and `dl`
  can all reach it.

The policy is fixed for the run, so `ListingStopped` is reached only
under `FailFast`. Every transition happens under one lock, so concurrent
reports and a concurrent cancel are ordered.

| State | Event | Policy | Token fired | Next state | Outcome | `StopCause` after |
| --- | --- | --- | --- | --- | --- | --- |
| `Running` | `report(Listing)` | `KeepGoing` | none | `Running` | `Continue` | `None` |
| `Running` | `report(Download)` | `KeepGoing` | none | `Running` | `Continue` | `None` |
| `Running` | `report(Listing)` | `FailFast` | listing | `ListingStopped` | `Stopped` | `FailFast(Listing)` |
| `Running` | `report(Download)` | `FailFast` | root | `AllStopped` | `Stopped` | `FailFast(Download)` |
| `Running` | `cancel()`, unsealed or a task live | either | root | `AllStopped` | (none) | `Cancelled` |
| `Running` | `cancel()`, sealed and no task live | either | none | `Ended` | (none) | unchanged (`None`) |
| `Running` | `panicked(lost)` | either | none | `Running` | (none); `lost` is recorded | unchanged (`None`) |
| `Running` | `no_answer()` | either | root | `AllStopped` | `Stopped` | `NoAnswer` |
| `ListingStopped` | `no_answer()` | `FailFast` | root | `AllStopped` | `Stopped` | unchanged (`FailFast(Listing)`) |
| `ListingStopped` | `report(Listing)` | `FailFast` | none | `ListingStopped` | `AlreadyStopped` | unchanged (`FailFast(Listing)`) |
| `ListingStopped` | `report(Download)` | `FailFast` | root | `AllStopped` | `Stopped` | unchanged (`FailFast(Listing)`) |
| `ListingStopped` | `cancel()`, unsealed or a task live | `FailFast` | root | `AllStopped` | (none) | unchanged (`FailFast(Listing)`) |
| `ListingStopped` | `cancel()`, sealed and no task live | `FailFast` | none | `Ended` | (none) | unchanged (`FailFast(Listing)`) |
| `ListingStopped` | `panicked(lost)` | `FailFast` | none | `ListingStopped` | (none); `lost` is recorded | unchanged (`FailFast(Listing)`) |
| `ListingStopped` | any | `KeepGoing` | none (unreachable: `KeepGoing` never leaves `Running` except by `cancel()`; `transition` returns `already(ListingStopped)`, and a `panicked` there still records its loss) | `ListingStopped` | `AlreadyStopped` for a report, (none) for a cancel or a panic | unchanged |
| `AllStopped` | `report(_)`, `no_answer()` | either | none | `AllStopped` | `AlreadyStopped` | unchanged |
| `AllStopped` | `cancel()` | either | none | `AllStopped` | (none) | unchanged |
| `AllStopped` | `panicked(lost)` | either | none | `AllStopped` | (none); `lost` is recorded (a task whose poll began before the cancel) | unchanged |
| `Ended` | `report(_)`, `no_answer()` | either | none. No task is live to report, so this is a report from outside the run's tasks that reads a failure late: a TUI download's last file fails, `x` finds every task finished, and the driver then drains the failure (*TUI § A download's lifecycle*). `dl` never cancels, so its loop can't get here | `Ended` | `AlreadyStopped` | unchanged |
| `Ended` | `cancel()` | either | none | `Ended` | (none) | unchanged |
| `Ended` | `panicked(lost)` | either | none (unreachable: a panic is recorded by a live tracked task, and `Ended` has none) | `Ended` | (none); `lost` is still recorded: `transition` returns `already(Ended)` with the record set, as every `panicked` cell does | unchanged |

`Ended` is final for a sealed run, so a cancel there always finds it
over; `transition` still decides (`Ended`, cancel, live) as unchanged,
and `unreachable_cells_change_nothing` drives that cell through
`transition` directly, since no run can be live in `Ended`.

**Sealing.** `RunControl::seal()` closes the run's task tracker. It
says that every task outside a tracked task has been spawned: from then
on, new tasks come only from live tracked tasks. **A caller that still
spawns on the run from outside a task must not seal yet**: between its
spawns the tracker can be empty while the run is not over. "Sealed and
no task live" is the tracker being closed and empty, read under
`RunControl`'s lock. It is final: no tracked task is left to spawn
another, and nothing untracked spawns after the seal. A cancel that
finds a task still live wins over a run that was about to end.
`drained()` resolves once the run is sealed and its tracker empty; on
an unsealed run it never resolves.

Who seals, and when:

- **The session** seals under its lock right after spawning the
  query's root task. The root task is the only place the session's run
  calls into the matcher, so every report and every spawn of a sealed
  query comes from a tracked task.
- **`ls`** seals right after `get_objects` returns. The CLI's root is
  `main` itself, which nothing tracks: it awaits `get_objects`
  directly, discovery's and the listing's fan-outs are spawned one
  after the other from it, and `send_discovery_error` reports from it.
  Between those fan-outs the tracker can be empty while `main` will
  spawn more, so the seal waits until `get_objects` has returned, which
  is `main`'s last spawn outside a task.
- **`dl`** seals in `download::begin`, which starts the download pools
  and is `main`'s last spawn. In default mode that is right after
  `get_objects` returns, while the listing's tasks are still sending. In
  shortest-path mode it is once listing ends, and until then the run is
  unsealed.
- **A TUI download** is a run of its own with no listing, sealed in the
  same `download::begin` (*TUI § Downloading*).

The CLI seals so that it can await `drained()` before it reads the
run's losses (*A panicked task*). What sealing changes for it: a cancel
that finds the sealed run with no task live records `Ended` and fires
nothing, where it used to fire the root. That is harmless for both
commands. With no task live there is nothing for a token to stop. `ls`
cancels only when its reader goes away, and the `StopCause` that then
stays `None` instead of becoming `Cancelled` is worded the same:
`Failures::finish` treats `None` and `Cancelled` alike (neither is
`FailFast`), and the reader-gone arm decides the result. `dl` never
cancels. A future ctrl-c handler that cancels a sealed CLI run with no
task live has nothing to stop either; before the seal, every cancel is
a real cancel, as it has always been.

So each token is fired at most once and **at most one report answers
`Stopped` per token**: the listing token only from `Running`, the root
only from `Running` or `ListingStopped`. A `ListingStopped` run still
stops its downloads at the first failed download, as `dl --fail-fast`
does. A fail-fast report that lands after a cancel answers
`AlreadyStopped` and records nothing, so the CLI mentions `--fail-fast`
only when fail-fast really stopped the run.

A failure that says there was no answer isn't reported: `MatchSender` drops it, since the
request's task has named it on its stage, and only sees to it that the run's end says so.
`Tally::record` calls `no_answer()` and counts no failed file. The run's end says it once for all.

Three places report:

- The matcher's producers (discovery, fan-out, engine tasks) send
  through the run's `MatchSender`, which reports each error as
  `Listing`. It forwards the error when the outcome is `Continue` or
  `Stopped` and drops it on `AlreadyStopped`, so the error that stopped
  the run is the last one forwarded. **`MatchSender` drops every item
  once `RunControl` says the run's listing has stopped** (state not
  `Running`): one check, whatever stopped it. A cancelled query
  therefore ends `Cancelled` with no matches after the cancel.
- `dl`'s download notification loop reports each failed download as
  `Download` when it reads the failure, and stops reading on `Stopped`
  or `AlreadyStopped`. The loop runs after listing has ended, as it does
  today, so **a download failure never stops listing early**. A listing
  stop fires only the listing token: the matches already found still
  download, and the run waits for them. The report itself is
  `download::Tally::record`.
- A TUI download reports through the same `Tally::record`, on its own
  run, when the driver drains its notifications.

Discovery sends each error through `MatchSender` when it happens, and
stops because its token fired, not because it checked the policy.
**Discovery flushes before an error**: before it sends an error, it
sends the matches it is holding, and the end-of-discovery send covers
only the matches found after that. So under `FailFast` the matches found
before the first error still reach the consumer.

The matcher has no fail-fast flag, and `Failures` in `src/main.rs` takes
no policy: `Failures::record` prints and counts an error and returns
`()`, and `Failures::finish` takes the run's `RunEnd`: it words ",
stopped early because of --fail-fast" only when the `StopCause` is
`FailFast(_)`, and names every `Lost`.
Consumers (`main`'s receive loops, the `Session`) read until the stream
ends and report what they got. For `ls` and `dl` under `--fail-fast`,
nothing after the first error is shown, matches found before it are
(and `dl` downloads them), and `dl` stops at the first failed download.

**A panicked task.** A task that panics loses what it was doing: the
matcher's tasks are detached, so before this rule the stream simply
ended without that prefix's matches and the run looked complete. The
rule: **the spawn helper catches the panic and records on the run what
the task lost; the run then fails, and names it, whatever else stopped
it; nothing else about the run changes.**

- **The helper catches the unwind inside the tracked future.**
  `spawn_until_cancelled(token, lost, fut)` polls `fut` through a small
  wrapper in `crates/s3glob-core/src/spawn.rs` that holds it as
  `Option<Pin<Box<F>>>` and runs each poll under `std::panic::catch_unwind`.
  On a caught panic, in that same poll, the wrapper:
  1. calls `RunToken::record_panic(lost)`;
  2. `take()`s the future and drops it under a second `catch_unwind`
     (a destructor's panic is discarded: the loss is already recorded);
  3. returns ready, and the task ends as a cancelled one does: its
     handle yields `None`.

  A taken future cannot be polled again, so a second poll after a panic
  is impossible by construction. The wrapper's own `Drop`, which runs
  on the cancel path, takes and drops the future under `catch_unwind`
  the same way.

  **The order of a panic, as it is:**
  1. The unwind drops the async block's live state: its captured
     upvars and every local held across an `.await`, so its
     `MatchSender` (or `dl`'s notifier) and its leases. This happens
     before the first `catch_unwind` returns, so before the record.
  2. The wrapper records the loss.
  3. The wrapper drops what is left of the future under its second
     `catch_unwind`.
  4. The task's `TrackedFuture` is dropped, which releases its slot in
     the run's tracker.

  So the record comes before the task leaves the tracker, and **not**
  before its senders drop: a reader that waits only for its stream to
  end can see the end before the record. Every reader therefore waits
  for `drained()` (*Readers see every loss*). The payload is never
  recorded: it can hold user data.
- **What can still reach tokio, or abort.** A panic outside the
  wrapper's guards: in the cancel-select, in `TaskTracker`'s tracked
  future, or in the wrapper's own code (`record_panic` takes a
  `parking_lot` lock and pushes onto a `Vec`). Each would be a defect
  in the helper itself, not in a task. tokio contains it, the task
  leaves the tracker, and no loss is recorded: the session's query
  would end without naming it, and the CLI's panic hook (below) still
  exits 1. A destructor that panics during step 1's unwind is a double
  panic, and the process aborts before any catch returns: nothing is
  recorded and nothing is worded.
- **Blocking work is caught where it runs.** `run_blocking(token, lost,
  work)` runs `work` on a pool thread under the same `catch_unwind`, and
  on a panic calls `record_panic(lost)` there, before the work leaves the
  tracker. A cancel may have dropped the task that waits for it, so the
  task can't be the one to record it. A task that still waits then
  unwinds with the private marker `LossRecorded`, for which its wrapper
  records nothing more.
- **Not the `JoinError`.** The matcher detaches its tasks and nobody
  awaits their handles; reading a `JoinError` would take a watcher per
  task (a second spawn, itself tracked) or a caller awaiting every
  handle. And it arrives too late: by then the task has left the
  tracker, so a reader could see `drained()` resolve, and a cancel could
  record `Ended`, before the loss is recorded. `AssertUnwindSafe` changes nothing either: tokio
  already catches a task's panic and the run's other tasks go on; what
  the rule adds is the record.
- **It reaches `RunControl` through the token.** A `RunToken` holds a
  `Weak` link to its run's shared state (built with `Arc::new_cyclic`,
  because that state holds both of the run's `RunToken`s, so a strong
  link would be a cycle). `record_panic` upgrades it and applies
  `panicked(lost)` under `RunControl`'s lock through `transition`, as a
  report or a cancel is. A failed upgrade means no `RunControl` is left
  to read the loss, so there is nothing to record it for. Like
  `RunToken::track`, `record_panic` is disallowed outside the helper.
- **Every spawn site names what its task would lose**, as a required
  parameter of closed type:

  | `Lost` | The task | Worded as |
  | --- | --- | --- |
  | `Subtree(uri)` | a discovery scan, an existence check, or a listing fan-out task: everything under one prefix | "everything under `uri`" |
  | `Candidate(uri)` | `get_exact`'s check of one candidate as a key and as a directory | "`uri` as a key or a directory" |
  | `Download(uri)` | one object's download | "the download of `uri`" |
  | `PendingDownloads` | `dl`'s dispatcher: every download not yet started | "every download not yet started" |
  | `Query` | a session query's root task: everything it had not yet spawned | "the rest of the query" |

  The site builds the `uri` from its source's identity, as its error
  contexts already do; `fan_out_per_prefix` takes a per-prefix label
  from its caller. That is one string per spawned task, beside the
  request the task makes. The wording is `Lost`'s one `Display`, an
  exhaustive `match`, used by both surfaces. Rejected: **a label carried
  on the token.** A run's token is shared by all its tasks and handed
  from task to task, so a site that forgot to relabel would inherit its
  parent's label and name the wrong subtree, silently; a required
  parameter makes every site, including the next one written, name its
  own or fail to compile. A tracing span was rejected too: it is not
  data, so it can be neither worded nor asserted.
- **It stops nothing.** `panicked` fires no token, leaves the stop state
  as it is, records no `StopCause`, and is not a failed request
  (`Failures`' count does not move). Under `FailFast` the run goes on:
  the policy is about request failures, and a panic's damage is its own
  subtree, so stopping would lose every other prefix's matches as well.
- **A recorded loss fails the run, cancel included.**
  `session::terminal_status` returns `Incomplete` when `lost` is not
  empty before it looks at the `StopCause`, and `Failures::finish`
  names each loss and bails even when the reader has gone away. A panic
  is a defect, not an outcome the caller chose: `Cancelled` tells a
  client that it stopped the query itself, which would hide the defect.
  The CLI's panic hook (below) exits 1 on every panic anyway, so the
  rule matches the process's exit.
- **Readers see every loss, by waiting for `drained()`.** The record is
  made inside the tracked poll, so the tracker empties after it: a
  reader that has awaited `drained()` reads a complete `lost`, and a
  cancel that finds the run over (`Ended`) comes after the record. The
  end of a match or notification stream is not this signal: the unwind
  drops a task's sender before the record (step 1 above).
  - **The session**: `finish` awaits `drained()` before it reads
    `end()`.
  - **The CLI** seals (*Sealing*: `ls` once `get_objects` returns, `dl`
    in `download::begin`). It reads its stream to the end: the
    match stream for `ls`, the download notifications for `dl`. After an
    early break (`ls` cancels and breaks when its reader goes away; `dl`
    breaks out of its notification loop on a download stop), `main`
    keeps calling `recv` and discarding until the stream ends. Then
    `main` awaits `run.drained()`, and only then calls `end()`.
  - **How long `drained()` takes.** Without a cancel, the tracker
    empties when the last task finishes, which is about when its stream
    ends. After a cancel, every task is woken by its token and dropped
    at its next poll, normally within one scheduler pass, and a download's
    filesystem call that has begun is waited for. The wait is
    unbounded, as `finish`'s is: a task that never reaches its next
    poll is already blocking a runtime worker, and a bound would let
    the run report itself complete while a task could still record a
    loss.
- **Only the helper observes a task's end.** Clippy `disallowed-methods`
  lists:
  - `std::panic::catch_unwind`. The wrapper's calls carry an `#[expect]`.
  - `futures::FutureExt::catch_unwind`, marked `allow-invalid`.
    `futures` is only a dev-dependency, and clippy silently ignores a
    path into a crate the build doesn't have, so the entry takes effect
    only in test builds or if `futures` ever becomes a dependency.
  - `tokio::task::JoinError::{is_panic, is_cancelled, into_panic,
    try_into_panic}`.
  - `s3glob::run_control::RunToken::record_panic`, beside `track`.

  A site that caught a panic itself would swallow it before the helper
  saw it, and a `JoinError` of a helper task carries a panic only for
  the helper's own defects (above). With the spawn lint, every task's
  panic passes the helper's catch. CI's clippy steps
  (`.github/workflows/rust.yml`, on `ubuntu-latest` and on
  `windows-latest`) run `cargo clippy --all-targets -- -D warnings`, so
  these entries and the spawn lint cover test code too, and Windows-only
  build breaks show.

**The panic hook stays, as the backstop.** `main` installs a global
hook that sets `PANICKED` on every panic, caught ones included: the hook
runs before the unwind. `main` prints a run's error first and exits 1,
so its generic "an internal task panicked, results are incomplete" line
appears only when a task's panic was contained by tokio without a named
loss: the helper's own defects (*What can still reach tokio*, above). A
panic in `main`'s own code is not a task's: it unwinds out of
`block_on`, and the process exits 101 with the default hook's message
and without the generic line.

**The cache layer has no error policy, does not retry, and forwards
every item it receives**: every page and every error from the inner
source, in order. It applies each page first. It adds exactly one item
of its own: when a listing's page fails the order check (row 26), it
forwards that page, then an order-violation error, and then ends the
stream. A single page that fails the check is replaced by the error,
because its method returns one result. Retries happen below the
seam, in the `Retrier`. A Hit makes no request, so it cannot fail.

**The cache sees a cancel only as a drop.** The listing's stream or the
in-flight future is dropped, so nothing is applied. The cache layer
spawns no tasks and does no prefetching, so nothing of its own keeps
listing after a cancel.

### Discovery limits

Discovery (`S3GlobMatcher::find_prefixes`) builds a frontier of
prefixes one pattern part at a time. A pattern that expands too far,
such as `*/x/*` over a bucket with millions of top-level directories,
makes a frontier too big to scan or check. **Discovery stops at the
limit and reports that the listing may be incomplete.** It never falls back
to listing everything under the frontier: on a large bucket that turns
a fast query into a slow, unbounded one without asking.

**The limit applies only to a frontier that a later step will spend
requests on.** The limit exists to bound requests. A frontier whose only
remaining consumers are local costs nothing to finish, so it is not
checked, and it is held as a plain set. Local consumers are regex
filters, and `get_exact` emitting delimiter-ending candidates without a
request. So `ls --max-prefixes=2 'prefix/*'` lists every match under
`prefix/` and exits 0, however many directories it finds.

What consuming a frontier costs, by part kind. One function classifies
the parts: `step_cost(prev, part, delimiter, cross_delim) -> StepCost { Scans,
ChecksOwn, Local }`. A `Choice` after part 0 is `ChecksOwn` exactly
when the `Choice` step builds candidates (`ChoiceStep::continuations`):
the step reads `step_cost` to decide whether to, so the class and the
step can't disagree:

| Consumer | Cost per prefix of the set it consumes |
| --- | --- |
| A scanning `Any` (one whose previous part is not an `Any`, or any `Any` with `cross_delim` on) | one delimited listing per viable prefix: requests |
| An `Any` right after an `Any`, `cross_delim` off | none: it doesn't scan; a negated class is a regex filter |
| A simple append (`Choice` at part 0) | none for the set it extends. It builds candidates locally, then spends one existence check per candidate, so the candidates are checked (below). |
| Appends (`Choice` after part 0 that builds candidates; see *What a `Choice` makes of a prefix*) | the same as a simple append: local construction, one check per candidate |
| A filter-only `Choice` (one that builds none) | none: a regex filter |
| `**` | requests: each prefix is probed or scanned while expanding, and each resulting root is listed in full |
| `get_exact` at the end (complete patterns) | none for a candidate ending in the delimiter, which it sends as a directory; one existence check for the empty candidate; a head and an existence check for any other candidate |

**When a set is checked.** A set must be a checked `Frontier` before a
request-spending consumer takes it. Three kinds of set exist:

- **Candidates built by a simple append or appends** are checked when
  they are built, before any check request. Every check that finds one
  of them comes from that checked set. Candidates are the only sets that
  can hold prefixes not ending in the delimiter, apart from the root
  `""` of an empty pattern, for which `get_exact` makes one existence
  check. So `get_exact` heads only prefixes that came through a checked
  set.
- **The common prefixes an `Any` scan finds** all end in the delimiter,
  and filters keep the strings as they are. `get_exact` spends nothing
  on them. The `Any` checks them as they arrive (its unread scans are
  aborted at the limit) exactly when `S3GlobMatcher::any_output_is_spent`
  says so. That function reads only the parsed pattern: it walks the
  parts after the `Any` by `step_cost`, skipping `Local` parts.
  - It returns true at the first `Scans` part (a scanning `Any` or a
    `**`).
  - It returns false at the first `ChecksOwn` part (appends, which check
    their own candidates), and at the end of the pattern.

  When it returns false, the scan's result is held unchecked.
- **The `**` roots** are not a frontier: nothing later extends them (see
  below).

**A request-spending consumer can only take a checked frontier.** The
scanning `Any` (through `scan_roots(&Frontier, ..)`), the existence
checks of a simple append or appends (`check_prefixes(.., &Frontier,
..)`, the candidates) and the `**` expansion
(`expand_recursive_frontier(.., Frontier, ..)`) take a `Frontier` in
their signatures. `get_exact` takes the plain set discovery ends with,
so for it the guarantee rests on the argument above: the only prefixes
it heads are candidates, which came through a checked set. Discovery holds the current set as a
`Stage`: `Checked(Frontier)` or `Unchecked(BTreeSet<String>)`. The only
way from a `Stage` to a `Frontier` is `Stage::into_frontier(limit,
glob)`, which passes a `Checked` frontier through and puts an
`Unchecked` set through `Frontier::checked`. So even a set the decider
held unchecked is checked before any request is spent on it.

That happens in one case. An appends step finds none of its candidates
while matches are already held, so it keeps the previous set, which may
be unchecked, and a scanning `Any` or a `**` comes later.

**A scanning `Any` lists beneath only the prefixes it is viable at.**
A prefix `p` is *viable* for the pattern through the `Any` when some
string that starts with `p`, `p` included, matches that regex in full,
built with the same `cross_delim` encoding as the rest of discovery.
The `Any` lists beneath a viable prefix. Otherwise every match of the
`Any` ends strictly inside `p`, so `p` is carried through unscanned as
part of the step's output. That happens when an earlier scan returned a
whole level, delimiter included, and a filter since then matched only
its start. In `*d*/a/c` the first `*` returns `xdy/`, the `d` keeps it,
and the second `*` matches within `xdy`. Listing beneath `xdy/` would
look one level too deep, and `xdy/a/c` would never be checked.
`split_reached` splits the frontier, and `AnyViability::any_must_list`
is the one decider. It runs an anchored lazy DFA for the pattern
through the `Any` (`regex_automata::hybrid`, `MatchKind::All`) over `p`,
built once per scanning step. `p` is viable when the end-of-input
transition matches or some next byte leads to a live state. The DFA is
lazy, with a bounded cache that is never cleared mid-walk, because a full DFA for
a run of `?` grows exponentially. When it can't be built or its cache is
full, the prefix is listed, as it was before carrying existed: that is
never wrong, only one level deeper than needed. A carried prefix joins the step's
output like any scan result, checked against the limit when the output
is spent, before the step spends any request. Viability is closed under
prefixes: a prefix of a viable string is viable. So no listed prefix
extends a carried one, and no key or common prefix is reached twice.
A common prefix the step's scans return that the step also listed
beneath is covered by that listing (*A listing covers its level*,
below) and leaves the output.
Checked by `an_any_after_a_filter_stays_within_the_scanned_level` in both
`cross_delim` modes (the bug, alternatives that extend a prefix, and
repeats), by `a_run_of_question_marks_is_decided_quickly`, by the
`viability_*` unit tests (the fallback), by `full_pipeline_equals_oracle`, by the session oracle's
`delimited_listing_returns_one_level_of_common_prefixes`, and end to end
by `test_any_after_filter_finds_deep_literal`.

**A listing covers its level, for every later step.** A delimited listing of
`L` returns every key in `L`'s level: each key `L` + `x` where `x` holds no
delimiter. A string `c` is *covered* by `L` when `c` is `L` + `x` and `x`
holds no delimiter (`x` may be empty). `level_covers(levels, c, delimiter,
proper)` (`crates/s3glob-core/src/glob_matcher/listed.rs`) is the one
predicate: some `L` in `levels` covers `c` (with `proper`, by a non-empty
`x`). It decides for prefixes and for keys alike. The rule is the same with
`cross_delim` on. A scan is a delimited listing in both modes, so it reaches
exactly `L`'s level. Text past a delimiter after `L` is a deeper level,
which the listing reached only through a common prefix, so it is not covered
(see the proof).

Two sets cover:

- **This step's roots.** These are the prefixes `scan_roots` returns,
  so an `Any` step knows them before it sends any request. Within the
  step they cover the step's common prefixes and its carried prefixes,
  whatever order the scans arrive in. A common prefix equal to a root
  is dropped even when that root's scan failed. That failure is
  already reported as a listing error naming the lost subtree
  (`ListingFailed` in a session), so
  nothing is lost silently. `scan_roots` applies the same predicate to
  its own input: a viable `p` + `x` is not scanned when `p` is.
- **`ListedLevels`.** This holds the roots of every earlier `Any` step.
  A step records its roots when it ends, and only the roots whose scan
  returned `Ok`; a root whose scan failed covers nothing for later
  steps. A carried prefix was not listed, so it never joins.

`ListedLevels` (`record`, `drop_covered`, `covers_key`) decides every
consumer, so each one goes through the same predicate:

- **Prefixes a step outputs.** These are a scan's common prefixes, a
  carried prefix, a kept prefix and a continued candidate. The `Any`
  step drops covered prefixes as each scan arrives, before
  `checked_extend`. A `Choice` step after part 0 drops them from its
  kept and continued set before `Frontier::checked`.
- **Keys a later scan returns.** This is the `match_obj` filter where an
  `Any` step extends `objects`. A key covered by a listed level is
  dropped there too.
- **Keys the `**` path lists.** This covers the probes and scans of
  `expand_recursive_frontier`, which take `&ListedLevels`. It also
  covers the engine's full listing of the roots in `get_all_children`.
  That listing runs after discovery, so `find_prefixes` returns its
  `ListedLevels` in `PrefixSearchResult::listed`, and
  `get_all_children` drops a covered key next to its regex filter.
  `get_exact` needs no filter. It heads only candidates, none of them
  covered, so the key it finds, the candidate itself, is not covered
  either.

Examples:

- In `{c,cc/c}*/[c]` over [cc/c/] the `*` lists beneath `c` and `cc/c`.
  Then `[c]` keeps `cc/c/` and continues `cc/` into `cc/c`. `cc/c` is
  listed, so it is dropped. Kept, `get_exact` would report `cc/c/` a
  second time.
- In `{c,cc/c}*/[c]z` the continued `cc/cz` is `cc/c` + `z`, a key the
  listing of `cc/c` already returned.
- In `{b/,}*{a,c/d}` the root's scan returns `b/`, which the `*` also
  listed. Kept, the `Choice` would continue it into `b/a`, a key the
  listing of `b/` already found.
- In the other direction, a later listing of a shorter prefix in the
  same level sends that level's keys again. In `{c,cc/c}*/**` over
  [cc/cz, cc/c/a], `**` lists `cc/` in full and meets `cc/cz`, which is
  covered by the listed `cc/c`. In `{c,cc/c}*[!x]*` with `cross_delim`
  on, the `[!x]` lists `cc/` and meets `cc/cz` the same way.

Why dropping loses nothing.

**Keys.** A covered key `L` + `x` is in `L`'s level, so `L`'s listing
returned it. That listing filtered it with the matcher
(`match_obj`, the `EntityMatcher`). The later path filters with the same
one: `match_obj` on a scan and on the `**` expansion, and the
`get_all_children` matcher, which is that `EntityMatcher`. So the later path
would send the key exactly when the listing already did. `L` is in
`ListedLevels` only if its scan returned `Ok`, so its objects are in
`objects`, sent at the end or by `stop_discovery`.

**Prefixes.** Say a match `m` (a key, or a directory a complete pattern
reports) lies under a covered prefix `c` = `L` + `x` in the frontier
after part `j`, and `L` was listed by the `Any` at part `k < j`.

- A prefix *witnesses* `m` after part `i` when it is a prefix of `m`,
  and parts `0..i` match a prefix `u_i` of `m` that ends inside it or
  at its end.
- Discovery's other rules keep a witness: a step takes a witness to a
  witness, or sends `m`.
- `c` witnesses `m` after `j`, so `u_j` is a prefix of `c`. Then
  `u_{k+1}`, a prefix of `u_j`, is a prefix of `L` + `x`.

There are two cases:

- If `m` is a key in `L`'s level, the argument for keys applies. A
  directory match ends in the delimiter, so it falls under the next
  case, with `P` = `m`.
- Otherwise `m` starts with a common prefix `P` = `L` + `y` + delimiter
  of that listing. `x` is a prefix of `y`, because `x` holds no
  delimiter. So `u_{k+1}` is a prefix of `P`, and `P` witnesses `m`
  after part `k + 1`. `P` joined the `Any`'s output, and its
  negated-class filter keeps it, since `u_{k+1}` matches. If `P` was
  itself covered, it was listed at part `k` or earlier, and the same
  argument moves to `P`'s listing, which reaches a strictly longer
  prefix of `m`. From `P`, the later steps reach `m` without `c`.

A prefix covered within its own step by a root whose scan failed is the
one exception, and that failure is reported (above).

If `x` held a delimiter, `u_j` could end past `P`, and `P` would not
witness `m`. That is why `*{a,a/b}*` still lists `xa/b` beside `xa`.

What dropping does to the rest of discovery:

- **The limit.** A covered prefix is dropped before `checked_extend` or
  `Frontier::checked`, against a set fixed before the step's first
  request. It is never checked or counted against `max_prefixes`, and
  spends no request. So the count does not depend on arrival order.
- **The keep-previous branch.** An appends step that finds none of its
  checked candidates, while matches are already held, keeps the
  previous set. That branch is unchanged when no candidate was covered.
  When any candidate was covered, the step ends with exactly the
  candidates it found. If none, the frontier is empty, and the step
  doesn't keep the previous set. A covered candidate's matches were
  already reached, and the uncovered ones were checked and hold no key.
  Bringing back the previous set would only reach those matches again.
  Only a continued candidate can be covered: a kept prefix is the
  previous step's output, already dropped against every level listed so
  far. So a filter-only `Choice` drops nothing, and never reaches "Could
  not continue search" through coverage; a `debug_assert` in the step
  checks that under the property tests.
- **`stop_discovery`.** A dropped prefix is in no frontier and no
  `stopped_scan_prefixes`. Its keys are in `objects`, held or flushed.
  A directory match it could stand for equals a root `L` (a covered
  prefix that ends in the delimiter has an empty `x`), and
  `scanned_dir_matches` already holds `L`. A stopped run still gives a
  repeat-free sub-multiset of the oracle.
- **Viability (`split_reached`).** It decides only whether a prefix is a
  root. A carried prefix that a root covers (`p` + `x` carried beside a
  listed `p`) is dropped by the same proof. No root extends a carried
  prefix, as before.

Checked by:

- `a_listing_covers_its_level_for_later_steps`, in both `cross_delim`
  modes:
  - the seed `{c,cc/c}*/[c]` over [cc/c/];
  - `{c,cc/c}*/[c]*`, `{c,cc/c}*/[c]**`, `{c,cc/c}*/[c]{/x,}` and
    `{c,cc/c}*/[c]z`;
  - the other direction: `{c,cc/c}*/**`, `{c,cc/c}*[!x]**` and
    `{c,cc/c}*?**` over [cc/cz, cc/c/a], and `{c,cc/c}*[!x]*` over
    [cc/c/, cc/cz, cc/c/q].
- `a_choice_continues_where_the_pattern_before_it_ends`, for
  `{b/,}*{a,c/d}`.
- `test_a_failed_scan_covers_nothing_later` (a root whose scan failed
  isn't recorded), `test_a_covered_step_keeps_no_previous_prefixes` (the
  keep-previous branch) and `test_the_recursive_expansion_drops_covered_keys`
  (the `**` expansion's probe).
- `level_covers` unit cases: an empty `x`, an `x` with a delimiter, a
  multi-byte delimiter, `proper`.
- `full_pipeline_equals_oracle`, and `full_pipeline_equals_oracle_on_overlaps`
  over `overlap_case_strategy`.

A population guard, `coverage_drop_populations`, keeps the drops from
measuring an empty set. `ListedLevels` counts what it drops, by
consumer: prefixes, keys on a scan, and keys on the `**` path
(`CoverCounts`, shared by every clone). The `**` count adds the
`**` expansion's drops and the engine's `get_all_children` drops
together, so the guard cannot show that the engine's own drops happen;
the oracle tests and `a_listing_covers_its_level_for_later_steps` are
what fail when that drop is removed. The run hands the counts out in `Totals::covered`. The guard runs
`overlap_case_strategy` deterministically and asserts that every
consumer's count is above zero. The keys on a scan and on `**` are the
other direction: a later `Any` or `**` whose input holds a shorter
prefix in the same level as a listed one. `case_strategy` never
produced the other direction in 20000 cases, so `overlap_case_strategy`
builds it: two alternatives where one extends the other past a
delimiter, a `*`, then `/`, `?` or `[!x]`, then `*` or `**`, over a
bucket with keys in the longer alternative's level. It is a separate
strategy, not a branch of `case_strategy`, because the regression seeds
replay `case_strategy` and would stop reproducing their cases if its
shape changed.

**What a `Choice` makes of a prefix.** After a listing, a prefix `p`
may hold the end of the pattern so far anywhere inside it, or exactly at
its end; listing beneath a viable prefix moves the frontier a level down
without moving where the pattern can end. So a `Choice` after part 0
never assumes the pattern before it ends at `p`'s end. `ChoiceStep` is
the one decider, from the regex before the part (`R`) and its
alternatives:

- **Kept:** `p` stays as it is when `R` followed by some alternative
  matches a prefix of `p`. Later parts match the rest of `p`.
- **Continued:** for each alternative split into a head and a non-empty
  tail, where `p` ends with the head and `R` matches the rest of `p` in
  full, the candidate `p` + tail is built and checked. That is `R`
  ending exactly at `p`'s end, partway into the alternative, at whatever
  depth an earlier scan left `p`.
- Otherwise `p` is dropped: no key under it can match.

A kept or continued prefix that a listing covers is then dropped too
(*A listing covers its level*, above).

In `*{d,d/e}*/q/r` the second `*` lists beneath `xd/` (an extension
through `d/e` is viable) and returns `xd/q/`; `/q/r` continues it with
head `/q/` into `xd/q/r`. Appending the text after the alternative's
first delimiter at `p`'s end would build `xd/q/q/r`, which can't exist.

The prefixes a `Choice` after part 0 consumes end in the delimiter, as
every scan's common prefixes do, and the part before it is an `Any`. So
a head that ends exactly at `p`'s end ends in the delimiter, unless the
`Any` before the `Choice` matched that delimiter itself, which only `?`
and a negated class can, with `cross_delim` on. The step builds
candidates when an alternative holds a delimiter with text after it
(`continues_past_a_delimiter`), or when the part before it can match the
delimiter (`can_match_the_delimiter`); `step_cost` classifies it
`ChecksOwn` then, and `Local` otherwise. A `Local` step builds none, and
a `debug_assert` in the step checks that under the property tests.
Checked by
`a_choice_continues_where_the_pattern_before_it_ends` in both
`cross_delim` modes (the bug, and the repeat), by
`full_pipeline_equals_oracle`, and end to end by
`test_choice_anchored_where_pattern_before_ends`.

**With `cross_delim` on, every `Any` lists beneath its viable
prefixes.** A `?` or a negated class can match the delimiter that ends a
level a scan returned, so the pattern can end exactly at that level's
end, or go on beneath it. In `*?*` over `a/a/`, the `?` can match the
`/` of `a/`, so `a/` is viable at the `?`, which lists beneath it and
returns `a/a/`; the second `*` carries `a/a/`, which isn't viable for
`^[^/]*.[^/]*`. So an `Any` right after an `Any` scans like any other
(`step_cost` says `Scans`), through the same viability split. `*?b` over
`a/b/` is covered the same way: the `?` lists beneath `a/`, and the `b`
keeps `a/b/`. A `Choice` right after a `?` or negated class continues
prefixes (above): in `a[!x]b*` over `a/bc`, the `[!x]` lists beneath `a`
and returns `a/`, and the `b` continues `a/` into `a/b`, where the next
`*` lists. With `cross_delim` off no `Any` can match a
level's closing delimiter, so no prefix is viable at an `Any` right after
an `Any`, and that step stays `Local`. The cost is real: with
`cross_delim` on, `logs/*?.gz` spends a request per directory under
`logs/`, because `logs/x/.gz` matches. Checked by
`a_part_that_consumes_the_delimiter_goes_on_beneath_the_level` in both
modes, by `full_pipeline_equals_oracle` and
`find_prefixes_returns_every_oracle_match`, which generate both modes,
and end to end by `test_cross_delim_part_goes_on_beneath_the_level`.

**The limit is "more than N prefixes".** `S3GlobMatcher::max_prefixes`
is a `NonZeroUsize` N. A frontier of N prefixes is allowed; one of N + 1
is not. The starting frontier `{""}` holds one prefix, so it never
exceeds a limit of 1 or more.

**One limit, one knob.** `max_prefixes` is the only discovery limit, and
on the CLI `--max-prefixes` sets it for `ls` and `dl` alike. Every check
compares against it, so the knob that raises a limit is always the same
one. There is no separate limit for checking constructed prefixes. One
constructed prefix costs one LIST to check, and one scanned prefix costs
one LIST to scan at the next part. The appends site already checked up
to `max_prefixes` constructed prefixes, so a separate, lower limit for
the simple-append site had no cost reason and would need a second knob.

**The frontier is a type, `Frontier`.** It lives in its own module,
`crates/s3glob-core/src/glob_matcher/frontier.rs`, and wraps the prefix set
in a private field. It has no `DerefMut`, `Extend`, `FromIterator` or
`From<BTreeSet<_>>`, so code outside the module can't grow it except through
two operations, and both apply the limit:

- `Frontier::checked(set, limit, glob_so_far) -> Result<Frontier, PrefixLimit>`
- `Frontier::checked_extend(&mut self, prefixes, limit, glob_so_far) -> Result<(), PrefixLimit>`

It has two infallible constructors:

- `root()`: `{""}`. It can't fail, because a limit is at least 1.
- `empty()`: the empty frontier that an `Any` step's scans extend.

Shrinking is free, through `retain`, `clear`, and `retain_found`, which
keeps the prefixes a `check_prefixes` call found. A site that builds a
fresh set, such as the filter-only path of a `Choice`, has to go
through `checked` or express itself as a shrink (`retain`). A growing
step that skips the limit check doesn't compile. So there is no
backstop check at the top of the loop, because nothing could reach it.

The stop sites:

| Site | When it checks | Glob named in the error |
| --- | --- | --- |
| An `Any` scan whose output is spent (`any_output_is_spent`) | `checked_extend` with each finished scan's common prefixes, starting from an empty `Frontier`. On `Err`, its unread scans are aborted. | the pattern through this `Any` |
| A simple append (a `Choice` at part 0) | `checked` on the constructed prefixes before any is checked, then `retain_found` | the pattern through this `Choice` |
| Appends (a `Choice` after part 0) | `checked` on the constructed prefixes before any is checked, then `retain_found` | the pattern through this `Choice` |
| A scanning `Any` or a `**` handed an unchecked set | `Stage::into_frontier`, before its first request | the pattern through this part |

**`stop_discovery`** is called with the `PrefixLimit` from any check
that returns `Err`. In order, it:

1. Sends the `HeldOutput` from `held_output` (below) through
   `MatchSender`, with the common prefixes of the stopped step's
   finished scans passed in. Its objects go out as objects and its
   directories as prefixes.
2. Sends the limit error through `MatchSender::send_error`. Matches go
   first, as before every discovery error, so under `--fail-fast` the
   matches found before the stop are still delivered.
3. Ends discovery with an empty frontier, and nothing held.

Because the frontier is empty, `get_exact` heads no stale prefix and
`get_all_children` lists nothing. So no match is sent twice, and
nothing more is requested after the stop. The Any's old
keep-the-previous-prefixes guard is deleted.

**`held_output` decides what held state becomes output.** It returns
a value and sends nothing:

```text
held_output(objects, flushed, dir_matches, stopped_scan_prefixes) -> HeldOutput { objects, directories }
```

- `objects` holds only the held objects not yet sent, `objects[flushed..]`.
  `send_discovery_error` has already sent the earlier ones. Each one
  already passed `EntityMatcher::is_match`.
- `directories` is a set. When the pattern is complete (`is_complete`,
  no `**`), it holds the `dir_matches`, plus each of
  `stopped_scan_prefixes` that passes `EntityMatcher::is_match`. That check is a
  local regex match, with no request. When the pattern is recursive, the
  set is empty: a recursive pattern never outputs a directory, at a stop
  or at the end, just as a full run doesn't.

There are two ways out, and each match leaves by exactly one:

- **The normal end** passes no `stopped_scan_prefixes`, because the last
  step's common prefixes are the frontier.
  - `HeldOutput.objects` becomes `PrefixSearchResult::objects`.
  - `HeldOutput.directories` is set-unioned into the final candidate set.
  - The engine sends both as it does today: the objects from
    `presult.objects` in `get_exact` and `get_all_children`, and each
    candidate once.
  - A prefix that is both a directory match and a frontier member (a
    child of a covering root) is one element of the union, so it goes
    out once.
- **A stop:** `stop_discovery` sends the `HeldOutput` itself, as above,
  and leaves the engine nothing.

At the normal end, `stopped_scan_prefixes` is empty: the last step's
common prefixes are the frontier, which `get_exact` resolves.

**The `**` expansion cap is not a stop site.** `expand_recursive_frontier`
stops expanding once settled plus frontier exceeds `max_prefixes`, and
it loses nothing:

- It returns every settled prefix and the whole new frontier.
- Every prefix it drops was resolved first. A probe that wasn't
  truncated, or a leaf scan, forwarded its matching keys. A branch scan
  that wasn't truncated replaced its parent with the parent's complete
  set of sub-prefixes, and carried the parent's direct keys forward.
- A truncated or failed probe or scan settles its prefix, and
  `get_all_children` lists it in full.

The cap is only a fan-out target, so it sends no error, and the roots it
returns may exceed the limit by one round. `full_pipeline_equals_oracle`
(below) shows the cap is lossless, with a population guard and a
mutation proof.

**The error is not a failed request.** The match stream carries
`MatchBatch = Result<Vec<PrefixResult>, ListingError>`. `ListingError`
is a closed enum: `Request(anyhow::Error)`, which is every error today,
and `PrefixLimit(PrefixLimit)`. `PrefixLimit` holds the limit, the
glob so far and how many prefixes the refused set would have held
(`found`, *TUI § The limit control*).

- Its `Display` names no CLI flag: `discovery stopped: "logs/*" expanded
  to more than 100000 prefixes to search; the listing may be missing
  matches`. It says only what is true at every stop site. A stop is not
  always a loss: `{c,d}*` over keys `a` and `b` stops at a limit of 1
  having built two candidates, yet the full run lists nothing. A stopped
  run can't vouch for completeness, so it still exits 1.
  Each surface says how to raise the limit in its own words. The CLI
  names `--max-prefixes`, the daemon names its own parameter, and the TUI
  offers a control that raises it.
- `RunControl` sees both variants as `FailureKind::Listing`, because
  `MatchSender::send_error` reports every error that way. So the
  `RunControl` table, keep-going and `--fail-fast` don't change.
- A session's `TerminalStatus::Failed` carries the limit as data,
  `limit: Option<PrefixLimit>`, beside its messages.

**The CLI's wording map.** `Failures` (in `src/main.rs`) counts failed
requests (listing and download alike, as today) and records the limit
separately. A run has at most one limit error, because discovery stops
at the first.

- `Failures::record` prints each error from one exhaustive `match` over
  `ListingError`. A `Request` prints as today. A `PrefixLimit` prints
  its `Display` and then `. Raise --max-prefixes or narrow the pattern.`
- `Failures::finish` words the summary from one exhaustive `match` over
  (requests failed, limit hit, fail-fast stop, reader gone, losses). It
  never says "request failed" for a limit.

Here `X` is `listing` for `ls` and `download` for `dl`. A failed
request lost what it was listing or downloading, so a row with one says
`is incomplete`. The limit alone says `may be incomplete`. `N requests`
is worded `1 request` when N is 1, as `finish` does today.

A loss (*Errors and cancellation § A panicked task*) is worded as the
clause `P panicked, losing L`. `P` is `a task` for one loss and `K
tasks` for K. `L` lists each `Lost` through its `Display`, in the order
recorded, joined with `, ` and with ` and ` before the last. A loss
always lost something, so every row with one says `is incomplete`,
never `may be`. A loss is named even when the reader has gone away, and
every row with one exits 1:

| Requests failed | Limit hit | Stop cause | Reader gone | Lost | Result |
| --- | --- | --- | --- | --- | --- |
| any | any | any | yes | none | `Ok`, exit 0. The reader chose to stop, as today. This includes a limit hit. |
| 0 | no | any | no | none | `Ok`, exit 0 |
| N | no | not `FailFast` | no | none | `N requests failed: X is incomplete` (unchanged) |
| N | no | `FailFast` | no | none | `N requests failed, stopped early because of --fail-fast: X is incomplete` (unchanged) |
| 0 | yes | any | no | none | `discovery stopped at the --max-prefixes limit (100000): X may be incomplete` |
| N | yes | not `FailFast` | no | none | `N requests failed and discovery stopped at the --max-prefixes limit (100000): X is incomplete` |
| N | yes | `FailFast` | no | none | `N requests failed and discovery stopped at the --max-prefixes limit (100000), stopped early because of --fail-fast: X is incomplete` |
| 0 | no | any | any | some | `P panicked, losing L: X is incomplete` |
| N | no | not `FailFast` | any | some | `N requests failed; P panicked, losing L: X is incomplete` |
| N | no | `FailFast` | any | some | `N requests failed, stopped early because of --fail-fast; P panicked, losing L: X is incomplete` |
| 0 | yes | any | any | some | `discovery stopped at the --max-prefixes limit (100000); P panicked, losing L: X is incomplete` |
| N | yes | not `FailFast` | any | some | `N requests failed and discovery stopped at the --max-prefixes limit (100000); P panicked, losing L: X is incomplete` |
| N | yes | `FailFast` | any | some | `N requests failed and discovery stopped at the --max-prefixes limit (100000), stopped early because of --fail-fast; P panicked, losing L: X is incomplete` |

For example, one loss alone: `a task panicked, losing everything under
s3://b/logs/x/: listing is incomplete`.

With the stop cause `NoAnswer` each result begins with `no answer for 3.5 min`,
for `dl` with `, and M of the N files found are missing`, then `; ` and the rest, and says
`is incomplete`. It is no counted request. The lines before it name what is missing.
A name in these lines and in the `ERROR:` ones has its control characters marked, line breaks
too (`stderr_capture::one_line`): a key may hold one, and would else write a line of its own.

The last row can't happen for `ls`. Under fail-fast the first listing
error fires the listing token, and `MatchSender` forwards nothing after
it, so a limit and a failed listing request never both arrive. It can
happen for `dl`. The limit fires only the listing token, so the
downloads go on, and a download that then fails is counted. `finish`
has an arm for it either way.

Output when `ls s3://b/logs/*/*` hits the limit, with exit code 1. The
directories the stopped scan found (`logs/x/`) match `logs/*/*`
themselves, so `held_output` sends them; no object directly under
`logs/` matches:

```text
PRE logs/0000/
PRE logs/0001/
...
ERROR: discovery stopped: "logs/*" expanded to more than 100000 prefixes to search; the listing may be missing matches. Raise --max-prefixes or narrow the pattern.
Matched 0 objects and 100437 prefixes in 3.2s
Error: discovery stopped at the --max-prefixes limit (100000): listing may be incomplete
```

`dl` prints the same `ERROR:` line, downloads the matches sent before
it, and ends:

```text
Error: discovery stopped at the --max-prefixes limit (100000): download may be incomplete
```

or, with failed requests as well:

```text
Error: 2 requests failed and discovery stopped at the --max-prefixes limit (100000): download is incomplete
```

When the stop left nothing to download, `dl` reports the limit error,
not "No objects found matching the pattern.", because `finish` runs
first.

**The flag.** `--max-prefixes <N>` is global (`ls` and `dl`), with a
default of `100000`, and parses as `NonZeroUsize`. `0` is rejected,
because the starting frontier `{""}` already holds more than 0 prefixes,
so every run would stop before its first request. The type carries
through to `S3GlobMatcher::set_max_prefixes`. Help text:

```text
--max-prefixes <N>
    Most prefixes one step of pattern discovery may expand to [default: 100000]

    A pattern like `*/x/*` makes s3glob list every prefix that `*`
    matches. If one step of the pattern expands to more than N
    prefixes, s3glob stops, prints the matches it has found, and exits
    non-zero because the listing may be incomplete. Raise this to let it
    go further, at the cost of one or more requests for each prefix it
    goes on to search.
```

A session takes the limit per query: it rides on the `S3GlobMatcher`
that `Session::query_glob` builds from the query's `GlobOptions`. The
cache never sees it, so a cache filled under one limit serves queries
under any other.

**What changes for the CLI.**

- A pattern whose last request-spending step is an `Any`, such as
  `prefix/*` or `*.txt`, never hits the limit. Past 100 000 directories
  it used to lose them, with exit 0; it now lists every match.
- A complete pattern (no `**`) that hits a limit used to exit 0 with
  matches lost or repeated. It now exits 1, with no repeats.
- A complete pattern whose part-0 alternation reached the old 10 000
  simple-append limit used to emit nothing, with exit 0. It now checks
  up to `--max-prefixes` constructed prefixes, and stops with the error
  past that.
- A `**` pattern that hit the appends limit or the `Any` stop used to
  list the previous frontier in full. That gave complete output,
  sometimes with repeats, and exit 0, unless the next part filtered that
  frontier out, which lost everything. **It now exits 1 with partial
  output.**
- A part-0 alternation that constructs between 10 000 and 100 000
  prefixes now costs up to 100 000 checks. With `**` it used to cost one
  listing of the whole bucket.
- The `Any` stop used to log a hidden `debug!` line, and the top-of-loop
  stop a `warn!`. Both are now the shown `ERROR:` line.

**Oracle rules.**

- **`full_pipeline_equals_oracle`** runs through `S3Engine` over
  `FakeKeyspace`.
  - About half its cases inject a small limit with `set_max_prefixes`.
    Half of those small-limit cases are cap cases: limit 1 or 2,
    `min_prefixes` above it and one-key probes, so that recursive cases
    reach the `**` cap often enough for the third population guard's
    tenth to hold by construction. The rest take a limit from 1 to 8.
  - A run that reports `PrefixLimit` must report no other error. Its
    output must be a repeat-free sub-multiset of the oracle.
  - A run that doesn't report it must equal the oracle exactly.
- **`prefix_limit_populations`** guards those rules against an empty
  population. It runs the same strategy for a fixed seed and a fixed
  number of cases, and asserts three things:
  - At least a quarter of the small-limit cases complete with no error.
    Mutation: make `Frontier::checked` and `checked_extend` always
    return `Err`; this assertion fails.
  - At least a tenth of them report the limit. Mutation: make both
    always `Ok`; this assertion fails.
  - At least a tenth of the recursive small-limit cases end with no
    error and reached the `**` cap (`max_candidate_prefixes` above the
    limit, which only the cap can reach without an error). Mutation:
    replace the cap's `frontier = new_frontier` with `frontier.clear()`.
    `full_pipeline_equals_oracle` then fails on lost keys, while this
    population stays non-empty.
- **`prop_session_matches_uncached`**: the case carries an optional
  small limit, and the oracle's `matcher` builder sets it on every
  matcher it makes, both the session's and the uncached run's. A query
  whose uncached, unfaulted run reports `PrefixLimit` must meet three
  conditions:
  - It ends `Failed`.
  - Its `limit` is a `PrefixLimit` naming the same glob and limit. Its
    `found` is not compared: at an `Any` with several roots it depends on
    the order the scans arrive in.
  - Its results are a repeat-free sub-multiset of the unlimited oracle.

  They are not required to equal that run's results: the objects held at
  an `Any` stop depend on the order its scans finish. `Uncached` records
  the reported limit apart from `failed`, so a limit-reporting run is not
  "the uncached run failed with no fault injected".

  These limit checks apply only when the query's report is fresh (its
  oldest `listed_at` is after the last change to the keys). The same holds
  for the converse check, that a query stops at a limit only where the
  uncached run does. A stale answer replays an older keyspace, and how
  many prefixes discovery finds depends on the keyspace. So a stale query
  may complete where the fresh run stops at the limit, or stop where it
  completes. Like every stale query, it must still emit each entry at
  most once. This extends the oracle's staleness exemption to the limit
  arms; it is not a cache behaviour.
- The stage-1 characterization test
  `discovery_stopped_at_max_prefixes_loses_and_repeats_matches_today`
  becomes `discovery_stopped_at_max_prefixes_reports_the_limit`.
  - For each fixture, the run reports exactly one error, a `PrefixLimit`
    naming the expected glob and limit. Its output is repeat-free, a
    sub-multiset of the default-limit run, and equal to pinned matches.
  - It has fixtures for the `Any` site (an `Any` followed by a scanning
    `Any`, by a filter and then a scanning `Any`, and by `**`), the
    simple-append site, and the appends site (after an `Any` whose
    output is held unchecked, so the error names the appends' glob).
  - `a_kept_unchecked_set_is_checked_before_it_is_scanned` pins the
    `into_frontier` backstop with `*{q,b/x}*`: the appends build two
    candidates and find none, the five kept directories exceed a limit of
    2, and the next `Any` reports the stop.
  - Its no-error fixtures run under a small limit and must equal the
    default-limit run with no error. They cover an `Any` at the end of
    the pattern, and an `Any` followed only by filter-only parts
    (`*.txt`).
  - Each `Any` fixture has one scan root, so what is held at the stop
    doesn't depend on scan order.

### Concurrency

The runtime is multi-threaded (`Runtime::new()` in `main`).

- `Cache` keeps its records behind one `parking_lot::Mutex`. A lock is
  never held across an `.await`. A stream fetches the next inner page
  with the lock released, then locks to apply it.
- One writer per record key, through the `Lease`. This is how two
  concurrent queries over the same prefix both get correct results while
  the record has one lineage.
- An answer is computed and its replay snapshot taken under the lock.
  Within a lineage the known range only grows. When `apply` creates or
  replaces a record it gives the record a new generation and hands that
  generation back to the lease, so the lineage keeps writing. A new
  lineage swaps in a whole record, so no snapshot mixes two lineages.
  Because leases are exclusive, a generation mismatch cannot happen. A
  `debug_assert` in `apply` would catch one.

### Session and supersession

`Session::new` takes an `Arc<C>` of a `SessionCache` and `SessionOptions`.
A `SessionCache` makes one `ListingSource` per query, which records in
that query's `CoverageReport` what it served. `Cache<S>` is one, its
per-query source being a `CachedSource`; `PassThrough<S>` is another,
which stores nothing and sends every question to `S`, reading its
`Clock` just before each request. The session oracle also runs against
deliberately broken `SessionCache`s.

- `supersession: Supersession`. It is required and has no default, so
  every surface chooses:
  - `CancelPrevious`: a new query cancels every query of the session
    that is still running, through each one's `RunControl::cancel()`,
    and they end `Cancelled`. A query that has already ended keeps its
    outcome (*The query's lifecycle*). The TUI and each daemon
    connection use this.
  - `RunConcurrently`: a new query leaves the others running. Only
    tests use it, to run queries that don't cancel each other.
- `error_policy: ErrorPolicy`, used to build each query's `RunControl`.

The session has no coverage logic. It never inspects records. Whether a
query was served from cache is in its `CoverageReport`, which the cache
wrote.

The session also keeps a history of the globs it has run, each with its
latest run's state, match count and listing age, read through
`Session::history()`. Its rules, and the one decider for whether a run
is incomplete, are under *TUI § History*, the surface it was designed
for.

#### Starting a query

There are two entry points, and both go through one private start:

- `Session::query_glob(glob, &GlobOptions)` is the surfaces' entry
  point. `GlobOptions` holds what the CLI's flags set on a matcher
  (delimiter, `cross_delim`, `max_prefixes`, `min_prefixes`,
  `max_parallelism`), built
  by the surface per query, so the discovery limit rides on the query.
  It parses the glob; a glob that fails to parse still makes a query,
  one that is rejected at the start: it runs no task and its `finish`
  returns `Failed(InvalidGlob)` with the parser's message.
- `Session::query(matcher)` takes a parsed `S3GlobMatcher`, because the
  session oracle tunes it (`set_min_prefixes`).

The start, under the session's lock:

1. Builds the query's `RunControl` from the `ErrorPolicy`.
2. Applies the supersession policy (`Session::supersede`): under
   `CancelPrevious` it calls `RunControl::cancel()` on every registered
   query; under `RunConcurrently` it calls nothing. Whether that cancel
   fires anything is `RunControl`'s decision: a sealed query with no
   live task has ended, and its cancel records `Ended` and fires nothing (the
   `RunControl` table in *Errors and cancellation*). **An invalid glob
   supersedes like any other query**: the person's intent has moved on,
   so the old listing would spend requests on an abandoned pattern, and
   the pages it saw stay cached either way.
3. Takes the **drain set** (`Session::drain_set`): every registered
   query whose listing token has fired, by cancel or by a fail-fast
   stop, and which still has a live task. Queries with no live task are
   dropped from the registry here.
4. For a parsed glob, spawns the query's root task on its listing token
   and registers the query. The root task first waits for the drain
   set, bounded by `DRAIN_BOUND` (below), and only then runs the
   matcher, so no question of the new query is planned before the wait
   ends. A rejected glob is not registered: it has no run to cancel or
   wait for.

`query` and `query_glob` are synchronous and never wait: the TUI's
keystroke handler returns at once, and the wait happens inside the new
query's task, on its own token, so a further supersession drops a query
that is still waiting.

The root task runs `get_objects` with a clone of the run's
`MatchSender` kept back. **When `get_objects` returns `Err`, the root
task sends it through `MatchSender::send_error`**, as every other
producer does: `RunControl` hears it as a `Listing` failure and applies
the policy, and the handle sees it as a `ListingFailed` event. The root
task's output therefore carries no error, and `finish` never reads its
handle: a panic in the root task is recorded on the run as `Lost::Query`
by the spawn helper, like any task's (*Errors and cancellation § A
panicked task*).

#### Draining a stopped query

A cancelled query's tasks are dropped at their next poll, which the
token's wake schedules. Until then they hold their `Lease`s. A query
that plans in that window finds `LeaseHeld` (row 28): it lists from the
beginning and records nothing, and a Resume degrades to a Miss. That is
correct, but under `CancelPrevious` it is the TUI's main path: each
refining keystroke would re-list what the previous keystroke's query was
in the middle of listing, and record none of it.

**Each run counts its live tasks.** A run has one `tokio_util`
`TaskTracker`, shared by its listing and root `RunToken`s, so the
matcher's tasks and `dl`'s downloads count in the same run. The spawn
helper (`spawn_until_cancelled`) wraps the whole cancel-select future
in `TaskTracker::track_future` before spawning it, so a task leaves the
count only after its inner future, and with it every `Lease` that
future held, has been dropped. The helper never closes the tracker:
closing is the caller's explicit act, `RunControl::seal()`. For a
query, the start makes it under the session's lock right after it
spawns the root task, so every task is tracked before the close (the
CLI's seals are in *Errors and cancellation § Sealing*).
`RunControl::drained()` resolves once the run is sealed and the tracker
empty. A task's blocking work is counted too, by a tracker token of its
own, since dropping the task doesn't stop it (*Downloads § No filesystem
call runs on an async worker*).

The match stream's end is not this signal: a task drops its
`MatchSender` and its leases in one drop, and the receiver can see the
channel close on another thread before the lease's drop has run.

Membership is enforced by the spawn lint: the only way to start a task
is the helper, which tracks it. Enabling `tokio-util`'s `rt` feature
adds spawn paths, so clippy's `disallowed-methods` also lists
`tokio_util::task::TaskTracker::{spawn, spawn_on, spawn_local,
spawn_local_on, spawn_blocking, spawn_blocking_on}`,
`tokio_util::task::JoinQueue::{spawn, spawn_on, spawn_local,
spawn_blocking, spawn_blocking_on}`,
`tokio_util::task::LocalPoolHandle::{spawn_pinned, spawn_pinned_by_idx}`,
and `tokio_util::task::JoinMap`'s `spawn*` methods (marked
`allow-invalid`: `JoinMap` exists only with tokio-util's `join-map`
feature, which is off), along with tokio's `JoinSet::{spawn_on,
spawn_local, spawn_local_on, spawn_blocking_on}`, `LocalSet::spawn_local`
and `Runtime::{spawn, spawn_blocking}`, which the list lacked.
`RunToken::track` and `RunToken::count_blocking` are disallowed too, so
only the spawn helper counts a task, around its whole cancel-select, or
blocking work. The lint was shown failing against
a `JoinQueue::spawn` call.

**A new task of a session's run is spawned only by a live task of that
run, or by the start before it seals the run.** So a sealed run whose
tracker is empty will never spawn again: it has ended, and pruning it
from the registry loses nothing. This is held by convention today
(the start is the only spawn site outside a task); a typed spawn handle
that only a running task of the run can hold is the mechanism that
would make it a compile error.

**A new query waits for the drain set, bounded by `DRAIN_BOUND`
(100 ms).** The wait normally ends within one scheduler pass, because
every task of a stopped run is already woken by its token (not
measured; the bound is what makes this safe if it is wrong). The bound
matters only when a task doesn't yield or the runtime is saturated; when
it expires, the query plans anyway and may meet `LeaseHeld`, which costs
a re-listing but never a wrong answer. The value would not change at
half or double: it is the order of a typing debounce, short enough that
an expiry is a hiccup, long enough never to expire in normal running.

**`QueryHandle::finish` waits for the query's own drain, unbounded.**
A terminal status therefore means the query has no task left: it holds
no lease and makes no further request. A task of a stopped run that
never reaches its next poll would already be blocking a runtime worker;
bounding this wait would hide that bug and make the terminal status
lie. This is what makes AC 4's test deterministic: cancel, `finish`,
re-issue, and the re-issued query Resumes. "No page requested twice"
means no page the cancelled query *received*: a page whose request was
in flight at the cancel was never applied, so the resume asks for it
again. The test cancels between pages to make that case not arise, and
asserts on the pages that were delivered.

**The drain test has to force the race.** On a current-thread runtime
(paused clock or not), the cancel wakes the old query's tasks before
the new root task is spawned, and FIFO scheduling drops them first, so
a test there passes with the wait removed. The test runs on a
multi-thread runtime over a fake whose page poll for the old query
blocks its thread on a latch. The latch opens when a test hook shows
the new root task inside its drain wait, or when the new query finishes,
whichever comes first; so with the wait removed the hook never fires,
the new query plans, finishes, and opens the latch, and the red
arm fails instead of hanging the runtime's shutdown. With the wait, the new
query plans after the old lease is dropped and Resumes. The test raises
the drain bound to 10 s for itself (real time can't be paused on a
multi-thread runtime), so a scheduler stall can't expire it; with the wait
removed, it plans while the lease is still held, its report shows
`LeaseHeld`, and the test fails.

Rejected alternatives:

- **The cache hands a cancelled query's lease to the next query.** The
  cache would have to know which leases belong to a stopped run, but
  tokens never cross `ListingSource`, and planning is synchronous under
  the records lock, so waiting there would mean a second async path into
  `Cache::plan`. Waiting on a lease held by a *running* query instead
  would serialize concurrent queries over one prefix behind a whole
  listing.
- **`Session::query` itself awaits the drain.** It would make `query`
  async and put the wait on the TUI's input path; a query superseded
  while waiting could not be dropped by its token.
- **No wait.** Correct, but the TUI loses its cache hits on refinement,
  the main reason the session exists.

Under `RunConcurrently` a running query is never waited for, so
`LeaseHeld` still happens when two live queries list one prefix; the
second records nothing, which is correct.

#### The query's lifecycle

The states below are not stored by the session: each is read off the
query's `RunControl` stop state and its task tracker. `RunControl`'s
own states (`Running`, `ListingStopped`, `AllStopped`, `Ended`) are in
*Errors and cancellation*.

| State | `RunControl` state, tracker | Meaning |
| --- | --- | --- |
| `Planned` | `Running`, root task live and in its drain wait | Nothing is planned yet, no event has been sent. |
| `Streaming` | `Running`, a task live | The matcher runs; `next()` yields events. |
| `Stopping` | `ListingStopped` or `AllStopped`, a task live | The listing token has fired (cancel or fail-fast). Tasks are being dropped; no event is sent after the stopping error. |
| `Ended` | `Ended` or any other, run sealed and tracker empty; `finish` not called | Every task is gone and the stream has closed, but the client has not called `finish`. The outcome is fixed: a later cancel records `Ended` in `RunControl` and changes nothing. |
| `Completed`, `Cancelled`, `Failed` | — | Terminal: `finish` has returned and the handle is consumed. |

A query rejected at the start (an invalid glob) has none of these
states: its handle holds the rejection, and `finish` returns it.

| From | Event | Guard | To | Terminal status when it ends |
| --- | --- | --- | --- | --- |
| (start) | `query_glob`, glob fails to parse | — | rejected at the start, no task | `Failed(InvalidGlob)` |
| (start) | `query` / `query_glob` | parsed | `Planned` | — |
| `Planned` | drain set drained, or `DRAIN_BOUND` elapsed | — | `Streaming` | — |
| `Planned` | cancel (supersession, `QueryCanceller`, handle dropped) | — | `Stopping` | `Cancelled` |
| `Streaming` | matches found | — | `Streaming` | — |
| `Streaming` | request error, or `get_objects` returns `Err` | `KeepGoing` | `Streaming` | `Failed(Incomplete)` |
| `Streaming` | request error, or `get_objects` returns `Err` | `FailFast` | `Stopping` | `Failed(Incomplete)` |
| `Streaming` | discovery limit | `KeepGoing` | `Streaming` (discovery stops, so nothing more is listed) | `Failed(Incomplete)` with `limit` |
| `Streaming` | discovery limit | `FailFast` | `Stopping` | `Failed(Incomplete)` with `limit` |
| `Streaming` | cancel | — | `Stopping` | `Cancelled` |
| `Planned`, `Streaming`, `Stopping` | a task panics (the root or a child) | — | unchanged: no token fires, so the tasks it already spawned go on; the helper records its `Lost` on the run | `Failed(Incomplete)` with that `Lost`, even if the query is also cancelled |
| `Streaming` | every task gone | — | `Ended` | — |
| `Stopping` | cancel after a fail-fast stop | — | `Stopping` | unchanged: `Failed(Incomplete)` |
| `Stopping` | fail-fast report after a cancel | — | `Stopping` | unchanged: `Cancelled` |
| `Stopping` | every task gone | — | `Ended` | — |
| `Ended` | supersession | — | `Ended` (`RunControl` records `Ended`, fires nothing; the query is pruned) | unchanged |
| `Ended` | `QueryCanceller::cancel` | — | `Ended` | unchanged |
| `Ended` | handle dropped | — | no terminal status; nothing to cancel | none |
| `Ended` | `finish` | — | terminal | `terminal_status` |
| `Planned`, `Streaming`, `Stopping` | `finish` | — | waits for `Ended`, then terminal | `terminal_status` |
| terminal | anything | — | refused: `finish` consumed the handle | — |

A cancel that reaches `RunControl` while a task is still live wins,
even if that task was about to end: the first stop wins, and the run
had not ended yet. A `QueryCanceller` outlives its handle; a cancel
after `finish` finds no live task and records `Ended`.

**The terminal status.** A query's handle holds either a run or a
rejection (`Ran` or `RejectedAtStart`, private to the session). For a
run, `session::terminal_status` is the one decider, from the query's
`RunEnd` (its `StopCause` and what panicked tasks lost) and the errors
forwarded (each `ListingFailed` and `LimitReached` the handle passed
on):

- `Incomplete` if any task's loss was recorded, whatever the
  `StopCause`;
- otherwise `Cancelled` if the `StopCause` is `Cancelled`;
- otherwise `Incomplete` if any error was forwarded, which includes
  every `FailFast(_)` stop;
- otherwise `Completed`.

`terminal_status` returns a `RunOutcome` with exactly those three
variants: `Completed`, `Cancelled`, and `Incomplete { messages, lost }`.
Losses are their own field and are never also worded into `messages`. A
loss with no other failure gives `Incomplete { messages: [], lost }`,
which `finish` maps to `Failed(Incomplete)` with no messages, that
`lost`, and `limit: None`. `RunOutcome` has no other variant, so it
cannot produce `InvalidGlob`: that comes only from
`RejectedAtStart`, by type. `finish` maps the two into
`TerminalStatus`. The first stop wins in `RunControl`, so a cancel that
lands after a fail-fast stop leaves the query `Failed`, and a fail-fast
report after a cancel leaves it `Cancelled`. A panic is not a stop, so
its order against a cancel changes nothing: the query is `Failed`.

```text
TerminalStatus = Completed { report }
               | Cancelled { report }
               | Failed(Failure)
Failure        = InvalidGlob { message }
               | Incomplete  { messages, lost: Vec<Lost>, limit: Option<PrefixLimit>, report }
```

Every status of a query that ran carries its `CoverageReport`,
`Cancelled` included, so a surface that shows a cancelled query's
partial matches can show their age.
`InvalidGlob` read nothing and has no report. The three top-level
statuses are the requirement's completed, cancelled and error; the error
kinds are a closed enum, so the TUI renders a parse error and a listing
failure in its status line without matching on message text.

**At most one terminal status per query**, by type: `finish(self)`
consumes the handle, so no query gets two. A handle dropped without
`finish` gets none. `QueryHandle` is `#[must_use]`. **Dropping an
unfinished handle cancels its query**: its `Drop` calls
`RunControl::cancel()`, so a client that goes away stops its listing at
once rather than at the query's next send. `finish` disarms that cancel
only after `drained()` has returned, so a `finish` future dropped while
it waits still cancels the query.

#### Error policy

The session reads no policy. It builds each query's `RunControl` from
`SessionOptions::error_policy`, and `RunControl::report` decides, as for
the CLI (*Errors and cancellation*). How each failure maps:

| Failure | How it reaches the session | `KeepGoing` | `FailFast` |
| --- | --- | --- | --- |
| `ListingError::Request` | `MatchSender::send_error`, reported as `Listing` | forwarded as a `ListingFailed` event; sibling prefixes go on listing and their matches follow; ends `Failed(Incomplete)` | the listing token fires; the matches found before it were sent first; nothing after it; ends `Failed(Incomplete)` |
| `ListingError::PrefixLimit` | `stop_discovery` sends the held matches, then `send_limit`, reported as `Listing` | forwarded as `LimitReached`; discovery has stopped, so no more prefixes are listed; ends `Failed(Incomplete)` with `limit` | as keep-going, and the listing token fires; ends `Failed(Incomplete)` with `limit` |
| The matcher's own `Err` (from `get_objects`) | the root task sends it through `MatchSender::send_error`, reported as `Listing` | forwarded as `ListingFailed`; ends `Failed(Incomplete)` | the listing token fires; it is the last event; ends `Failed(Incomplete)` |
| A panic in any task, the root included | the spawn helper catches it and records the task's `Lost` on the run; `finish` reads it from `RunEnd` | ends `Failed(Incomplete)` with that `Lost`; the other prefixes go on listing and their matches follow | the same: a panic is not a `FailureKind` and fires no token |
| The glob doesn't parse | `query_glob`, before any run | `Failed(InvalidGlob)` with the parser's message | the same |

#### Events

`QueryHandle::next()` yields `QueryEvent`, a session-owned type built
from the run's `MatchBatch`es, so no matcher type crosses to the
surfaces, and `None` once the query sends nothing more. Then `finish`
gives the terminal status.

- `Matches(Vec<PrefixResult>)`: objects and, for a pattern that ends in
  a delimiter, common prefixes that match; never empty (the handle skips
  the empty batches the matcher sends: one for each listed page with no
  match, and one at the end of its fan-out, which can come after a
  limit). Each one is sent once. None
  is sent after the stopping error of a fail-fast stop, or after a
  cancel.
- `ListingFailed { message }`: part of the keyspace could not be listed,
  so the results will be incomplete. Under `KeepGoing` more `Matches`
  may follow; under `FailFast` it is the last event.
- `LimitReached(PrefixLimit)`: discovery stopped at `max_prefixes`; the
  matches it held were sent just before. Nothing more is discovered, so
  **a query sends at most one `LimitReached`, and it is the last
  event**. The handle's `limit` field would silently keep the second of
  two, so the session oracle checks this on every query.

**Freshness is reported per query, not per match.** The terminal
status's `CoverageReport::oldest_listed_at()` is a bound that holds for
every match the query sent: no match is older than that time. Its
entries give the age and serve mode of each question. A per-match time
would need `Page` to carry its `listed_at` through the engine, a change
to the seam for a figure no surface has asked for; the TUI (task 012)
shows the query's age. This is how AC 5's "each
result" is read.

#### Decisions

Decided by the supervisor for the maintainer during task 006's design
review:

1. **The drain wait**: a new query waits for every stopped query's tasks
   to drop, bounded at 100 ms, inside its own task; `finish` waits for
   the query's own drain without a bound.
2. **An invalid glob supersedes** the running query under
   `CancelPrevious`.
3. **`Cancelled` carries the `CoverageReport`.**
4. **Freshness is per query**, as above.
5. **Dropping an unfinished handle cancels its query.**
6. **A query that has ended keeps its outcome when superseded**:
   `RunControl` records `Ended` and fires nothing.
7. **A panicked task fails its query and names what it lost**, through
   the spawn helper, for the root task and child tasks alike (*Errors
   and cancellation § A panicked task*).

### Invariants

| Invariant | Enforced by |
| --- | --- |
| Only `apply` writes records | Rust visibility: the record logic is the `cache::record` submodule, whose only mutating `pub(super)` function is `apply`. The fields and constructors of `ListingRecord` and `RecordState` are private to it. |
| A fresh lineage never starts over an Open or Exhausted record, a resume only starts over Open, and only the current generation writes | `Lease::fresh`, `Lease::resumed` and `Lease::single` check the state they are built from, inside `plan`'s single lock acquisition. `apply` hands the new generation back to the lease on every create or replace. A stale generation is unreachable, and a `debug_assert` in `apply` refuses it (row 27). |
| Every row of the event table does what it says, and `Exhausted` is never left | a table-driven test, `record_event_table`, with one case per row, plus an exhaustive `match` in `apply` (no `_` arm) |
| A record's entries strictly increase in byte order and lie in its request's run. A delimited record's entries are one level. A resumed page's entries are all after `f`. | checked by `apply` **in release builds**. A violation takes row 26: the record is removed, the cache switches to pass-through for the rest of the process, and a listing forwards the page, then an error, then ends; a single page returns the error instead of the page. |
| A cancel never takes a `Failed` row | `PageError` has no cancelled variant, and task 004 cancels by dropping the future |
| `answer` answers only when the record determines S3's entries | `prop_cached_source_matches_direct` |
| A delimited record answers one level only, and only for prefixes that add no delimiter | the regression case `data_star_then_data_a_star_returns_the_data_a_keys` beside `prop_session_matches_uncached` (a miss that lists `data/a/`), and the per-cell hit tests (`data/*` then `data/a*` is a hit) |
| A replay never repeats or nests common prefixes | page equality in `prop_cached_source_matches_direct`, and the regression case `delimited_listing_returns_one_level_of_common_prefixes` |
| No entry is emitted twice | the multiset comparison in `prop_session_matches_uncached`, and the after-`f` check in `apply` |
| A resume loses nothing from the page that was cut short | `prop_cached_source_matches_direct` with drops after every page count |
| Pages delivered before a cancel stay cached | task 006's test that a query cancelled between pages, finished, and re-issued Resumes and requests none of the delivered pages again |
| Every non-`None` cell of the answer table produces Hits | one named test per cell, each asserting a Hit with zero inner calls, plus an exhaustiveness guard over (question kind × record key kind) that fails until a new combination is classified. A cache whose `answer` always returns `None` fails these. |
| A Hit makes no call to the inner source | the per-cell tests above, and the inner-call count in `prop_cached_source_matches_direct` (task 005) |
| Every item from the inner source is forwarded, in order | `prop_cached_source_matches_direct` with faults injected |
| An answer never reports data as newer than it is | the freshness step in `prop_session_matches_uncached` |
| Listing ages are reduced only through `ListedAt`'s named functions (`oldest`, `newest`, `freshest`, `is_after`), each pinned by its own unit test | type: every `listed_at` the cache, its records, `CoverageReport`, `RegionView` and the oracles hold is a `ListedAt`, which has no `Ord` or `PartialOrd`, so a `.min()`, `.max()`, `<` or `>` over listing times does not compile. `a_resume_reports_the_oldest_page_it_replays` and `oldest_listed_at_is_the_oldest_across_entries` pin the Resume and report call sites. The session oracle still exempts queries the cache reports as stale from result equality; task 019's snapshot check replaces that exemption. |
| The fake lists the way AWS S3 documents | task 002's known-answer cases, run against the fake and, in the integration suite, against versitygw as an S3-compatible reference. Cases where versitygw differs from AWS are sanctioned exceptions, with their reasons, and for each one the fake's own unit tests pin AWS's documented behaviour. |
| No lock is held across an `.await` | clippy `await_holding_lock = "deny"`. `Cargo.toml` has no `[lints]` table today, and task 005 adds it. |
| The cache layer spawns nothing | task 004's spawn lint, with no exception for `cache` |
| Tokens never cross `ListingSource` or `RegionView` | types: `Page`, `FirstPage`, `RegionView` and the trait's methods have no token |
| Only `RunControl` reads the error policy and fires a run's tokens, for the matcher run and the downloads alike | `ErrorPolicy` is accepted only by `RunControl::new`, and `RunControl` has no accessor for it. Type: `RunControl::new` makes the root token, and the token accessors (`listing_token`, `root_token`, `MatchSender::token`) return `RunToken`, whose `CancellationToken` field is private to `run_control` and which has no `cancel`. Outside cancels go through `RunControl::cancel()`. The matcher has no fail-fast flag, and `Failures` takes no policy: `Failures::record` returns `()`, and `Failures::finish` reads `RunControl`'s `RunEnd`. |
| Every cell of `RunControl`'s transition table does what it says | `run_control::tests::table_cell`, one case per cell, each asserting which token was cancelled (listing, root, or none), the next state, the outcome and the stop cause, plus `keep_going_reports_never_leave_running` and `unreachable_cells_change_nothing` for the unreachable cells and an exhaustive `match` in `transition` over (state, event, policy) with no `_` arm. `Transition` carries whether the event records a loss, so the record is the table's decision, set in every `panicked` cell and in no other |
| At most one report answers `Stopped` per token | `concurrent_reports_stop_each_token_once`: many concurrent reports of both kinds under `FailFast` give exactly one `Stopped` per token fired |
| A run has one `StopCause`, and the first stop wins | only transitions out of `Running` carry a cause. `fail_fast_then_cancel_keeps_fail_fast` and `cancel_then_fail_fast_keeps_cancelled` drive both orders deterministically, and `cancel_racing_fail_fast_records_one_cause` races them, checking that exactly one `StopCause` is recorded and that it agrees with the report's outcome |
| A listing stop never drops an already-found download | the cell (`Running`, `report(Listing)`, `FailFast`) fires only the listing token, checked by its `RunControl` unit test asserting the root is not cancelled. The CLI characterization test `test_dl_listing_failure_exits_nonzero::fail_fast` also covers it, but can't reliably catch firing the root, because downloads usually finish first under `--max-parallelism=1`. |
| `MatchSender` forwards nothing after its run's listing stops | one check: `RunControl` says the state is not `Running` (a run that got no answer still forwards what it had found, and no error), made under `RunControl`'s lock together with the send, so no match slips in after the stopping error. An error is forwarded only on `Continue` or `Stopped`. Checked by `match_sender_forwards_nothing_after_the_stopping_error` and `match_sender_keeps_going_until_cancelled`. `match_sender_no_match_after_the_stopping_error_under_contention` races sender threads against the stopping error; a race can't be forced, so it catches a send made after the lock is released only most of the time, and the guarantee is the send under the lock. |
| A cancel stops a run without requesting more pages | `cancel_mid_listing_requests_no_further_page`: over `FakeKeyspace`, a listing parked on a page is cancelled and then released, and the fake records no page requested afterwards. `dropping_the_receiver_stops_the_listing`: dropping the match stream's receiver cancels the run, and the page in flight is the last one requested |
| A request-spending step only consumes a checked frontier of at most `max_prefixes` prefixes, and discovery that would exceed it reports the limit and sends no match twice | type: the scanning `Any` (`scan_roots`), `check_prefixes` and the `**` expansion take a `Frontier` (`get_exact` heads only candidates, which `check_prefixes` found in a `Frontier`), a private field in its own module `crates/s3glob-core/src/glob_matcher/frontier.rs`. Its only growing operations are `Frontier::checked` and `checked_extend`, each returning `Err(PrefixLimit)` past the limit, which goes to `stop_discovery`. An unchecked set reaches them only through `Stage::into_frontier`, which checks it. Checked by `discovery_stopped_at_max_prefixes_reports_the_limit` (one fixture per stop site), and by `full_pipeline_equals_oracle` under an injected small limit: a run with the error gives a repeat-free sub-multiset of the oracle, a run without it equals the oracle. `prefix_limit_populations` guards both populations |
| The `**` expansion cap loses nothing | `full_pipeline_equals_oracle` with `min_prefixes` above an injected limit: the cap sends no error, so the output must equal the oracle. `prefix_limit_populations` guards that cases reach the cap, and replacing the cap's frontier retention with `frontier.clear()` turns the oracle red |
| A limit error is never worded as a failed request | type: `ListingError` is a closed enum, and `Failures::finish` words the summary from one exhaustive `match` |
| A stopped run reports no missing prefixes | `missing_prefixes_message_only_while_running`: a cancelled check finds nothing, which says nothing about the bucket |
| Pattern text and the delimiter reach a regex only escaped, so any delimiter works, except that `**` and a crossing `?` don't match a newline (*Glob semantics*; task 045) | `literal_regex` and `not_in_regex` are the only functions that render them; `prop_renaming_the_delimiter_changes_nothing`, `prop_a_negated_class_matches_what_it_does_not_hold` |
| The pipeline reports what `EntityMatcher` accepts, with no excused case | `full_pipeline_equals_oracle`, `full_pipeline_equals_oracle_on_overlaps` and `find_prefixes_returns_every_oracle_match`; the rule itself is pinned by `a_match_may_be_a_folder_once` and `an_empty_alternative_matches_the_folder_with_an_empty_name` |
| `from-first-glob` strips only text every match starts with, and never reads the pattern's text (*Downloads*) | type: `prefix_to_strip` takes a `LiteralLead`, made only from the parser's parts or as the text two leads share; the oracle properties check that every reported entry starts with it |
| No key is written outside the destination directory (*Downloads*) | `download::local_path` decides from the path's components, before the request and before any directory is created; checked by `local_path_stays_inside_the_destination` over the path forms, path modes and `--flatten`, and by `test_dl_refuses_keys_outside_the_destination` through the CLI |
| Once the root has fired, the download pools refuse work instead of panicking | `DownloadQueue::push` returns `Queued::RunStopped`; checked by `stopped_pools_refuse_work` |
| A download that ends early, by an error, a panic or a stop, leaves no temporary file, and no two downloads share one (*Downloads*) | type: `temporary_file` is the one place a download creates a file, and returns it in a guard that removes it on drop, on the blocking pool. `fail_fast_leaves_no_temporary_file`, `a_panicked_download_leaves_no_temporary_file` and `two_runs_into_one_directory_use_their_own_temporary_files`, each with a body held after its first chunk; `a_cancel_while_the_temporary_file_is_created_leaves_none` |
| No filesystem call of a download runs on an async worker (*Downloads*) | convention: the downloader's calls go through `Downloader::on_disk`, its writes through `tokio::fs::File`, and the removal through `clean_up_blocking`. `a_disk_that_hangs_blocks_neither_the_timers_nor_the_stop` holds a call of each kind but the writes on a runtime with one worker |
| A run counts the work given to `spawn::run_blocking` until its output has been handed over or dropped, and such work not started at a cancel never runs | by lint only `crate::spawn` uses the blocking pool directly: `run_blocking`, and `clean_up_blocking`, whose work is counted but runs after a cancel too. `tokio::fs::File`'s writes reach the pool inside tokio, uncounted. `an_unread_output_is_dropped_before_the_run_drains`, `work_not_started_at_the_cancel_never_runs` |
| A panic in blocking work is recorded once, whether or not a cancel has dropped the task that waits for it | `run_blocking` records it on the pool thread. `a_panic_in_blocking_work_is_recorded_once`, `a_panic_in_a_filesystem_call_is_the_downloads_loss` |
| `CommonDir` is the longest string ending in `/` that every key added starts with | `prop_the_common_directory_matches_a_from_scratch_one`, after every `add`, over keys that include non-ASCII ones, prefixes of each other and keys with no `/` |
| Every task in a run is tied to its token (the listing token for the matcher, the root for downloads), and counted in its run's task tracker | one spawn helper, and clippy `disallowed-methods` on `tokio::spawn` and every other task or thread spawn everywhere else |
| The CLI's error behaviour is unchanged: keep-going delivers every sibling, `--fail-fast` shows the matches found before the first error, `dl` downloads the matches found before a listing error, and `dl --fail-fast` stops at the first failed download, also after a listing stop | characterization integration tests of the CLI, each with default and `--fail-fast` cases: `test_ls_discovery_fail_fast_keeps_earlier_matches`, `test_dl_listing_failure_exits_nonzero`, `test_dl_download_failure` (including `fail_fast_after_listing_fault`). The table cells are checked by the unit tests above. |
| A session reaches S3 only through its `SessionCache` | `Session<C>` holds an `Arc<C>` and no `S`, and the cache owns its source |
| Each query gets at most one terminal status | type: `QueryHandle::finish(self) -> TerminalStatus` consumes the handle; `QueryHandle` is `#[must_use]` |
| `terminal_status` cannot produce `InvalidGlob` | type: it returns `RunOutcome`, which has no such variant; `InvalidGlob` comes only from the handle's `RejectedAtStart` |
| A glob that fails to parse ends `Failed(InvalidGlob)`, never a panic, and supersedes like any query | `query_glob`'s parse result goes through the same start as a parsed matcher; a test per supersession policy with an invalid glob |
| When `finish` returns, no task of the query remains, so it holds no lease and makes no request | `finish` awaits `RunControl::drained()`, and disarms the handle's drop-cancel only after it returns; every task of a run is tracked by the spawn helper, the only spawn site by lint |
| A query plans nothing until the stopped queries before it have drained, or `DRAIN_BOUND` has elapsed | the root task awaits the drain set before `get_objects`; a multi-thread-runtime test whose fake blocks the old query's page poll on a latch until a hook shows the new root task in its drain wait or the new query finishes, whichever is first, asserting the refinement Resumes (not `LeaseHeld`); shown red with the wait removed |
| A panic in any task spawned through the helper fails its run and names what it lost, and loses no other prefix's matches | the helper catches the unwind and calls `RunToken::record_panic` inside the tracked poll. `a_panicked_listing_task_fails_the_query_and_names_its_subtree`, over a source whose listing of one prefix panics, under both policies: the query ends `Failed(Incomplete)` with that `Lost::Subtree`, and every other prefix's matches arrive (red before the fix: `Completed` with the prefix missing). `a_root_task_panic_fails_the_query` asserts `Lost::Query`. `a_loss_is_worded_and_fails_even_with_the_reader_gone` pins the CLI's wording of each loss row |
| A loss is recorded before its task leaves the tracker, so once `drained()` resolves `lost` is complete (its senders may drop earlier, during the unwind, so a stream's end does not mean this) | the record is made in the catching poll, inside `track_future`; the tracker slot is released only when the `TrackedFuture` is dropped. `a_panicked_tasks_loss_is_recorded_before_the_run_drains`: a sealed run whose only task panics; once `drained()` resolves, `end().into_parts()` holds that task's label. Shown red by a mutation that drops the `TrackedFuture` before recording (`let r = tracked.await; tokio::task::yield_now().await;` then record): `tracked.await` consumes it, so it is dropped and its slot released before the yield. On a current-thread runtime the release wakes the test first, and the `yield_now` puts the record behind it, so the test reads an empty `lost` every time |
| A panic fires no token, records no `StopCause` and is not a failed request | `transition`'s `panicked` cells, each a `table_cell` case asserting no token fired and the state and cause unchanged; `Failures::record` is never called for a loss |
| A recorded loss fails the run whatever stopped it | `terminal_status` checks `lost` before the `StopCause`, and `a_loss_beats_a_cancel` (`Cancelled` plus a loss); `Failures::finish` words a loss before its reader-gone arm, pinned by a unit case per loss row of the wording map |
| A reader of a run's stop cause also receives its losses | type: `RunControl` has no `stop_cause()`; `end()` returns `RunEnd`, whose fields are private and whose one accessor, `into_parts`, returns the `StopCause` and the `Vec<Lost>` together |
| The CLI reads a run's losses only after the run has drained, early breaks included | `ls` seals once `get_objects` returns and `dl` in `download::begin`; `main` reads its stream to the end (after an early break, by draining the receiver), then awaits `run.drained()`, then calls `end()`. `main`'s `run_end_after` is the one place it reads them. `the_cli_reads_a_loss_recorded_after_its_stream_ended`: a task's unwind closes its stream and then blocks until the reader has seen the end, and the reader still gets the loss; shown red with the `drained()` wait removed. No integration test drives a panic through the binary: nothing reaches a task's code from outside without a test-only hook |
| Only the spawn helper observes a task's end | clippy `disallowed-methods` on `std::panic::catch_unwind`, `futures::FutureExt::catch_unwind` (`allow-invalid`: dev-dependency only), `JoinError::{is_panic, is_cancelled, into_panic, try_into_panic}` and `s3glob::run_control::RunToken::record_panic`, shown failing against a `catch_unwind` call; CI's clippy runs with `--all-targets` so test code is linted too |
| A panicked future is never polled again, and a panic in its final drop is contained | the wrapper holds `Option<Pin<Box<F>>>` and `take()`s it on a caught panic, dropping what is left under a second `catch_unwind` after the record; its `Drop` does the same on the cancel path. (The state the unwind itself drops is dropped before the first catch returns; a panic there is a double panic and aborts.) |
| A query that has ended keeps its outcome when superseded or cancelled | `RunControl`'s (`Running`, `cancel()`, sealed and no task live) and (`ListingStopped`, `cancel()`, sealed and no task live) cells, each with a `table_cell` case; a session test that lets a keep-going query with a failed prefix end, supersedes it under `CancelPrevious`, then finishes it and gets `Failed(Incomplete)` with its message |
| Every task of a run is counted in its tracker until its future, and its leases, are dropped | the spawn helper wraps the whole cancel-select in `track_future`; clippy `disallowed-methods` on every other spawn path (the full list is in § Draining a stopped query), shown failing once against `JoinQueue::spawn`; `RunToken::track` is itself disallowed outside the helper |
| A new task of a sealed run is spawned only by a live task of that run, or before the seal by the caller that seals | convention: the session's start is its only spawn site outside a task, and it calls `RunControl::seal()` right after spawning the root task; `ls` seals once `get_objects` returns, and `dl` in `download::begin`, each `main`'s last spawn outside a task. An unsealed run never reaches `Ended`. A `table_cell` case pins that a cancel on an unsealed run with an empty tracker still fires the root. A typed spawn handle that only a live task of the run can hold is the mechanism that would enforce it. |
| The matcher's own `Err` reaches `RunControl` and the event stream | the root task sends it through `MatchSender::send_error`; a test under `FailFast` that it is the last event and fires the listing token |
| A query sends at most one `LimitReached`, as its last event | a check in the session oracle on every query, shown red by sending the limit twice |
| Dropping an unfinished `QueryHandle` cancels its query | its `Drop`; a test that drops a handle parked mid-listing and sees no further page requested |
| A session's results equal an uncached run's | `prop_session_matches_uncached` |
| The session oracle's faulted rerun injects the same fault the session met | the fake's fault address is (prefix, delimiter, `max_keys`, lineage, page), pinned by the fake's unit tests (distinct `max_keys`, lineages kept apart); a `CachedSource` Miss sends `Direct`'s request; the oracle requires the rerun to fire the fault |
| A Resume always holds its record's lease | type: `Plan::Resume(Lease, Replay)` |
| Pass-through is one-way | the cache's mode is a state with no transition back to caching; after the switch every apply takes row 29 |
| Only `PassThrough` reports `NotCached` | the entry constructor for it is private to `PassThrough` |

### Deciders

| Rule | Decider | Consumers |
| --- | --- | --- |
| Whether a listing continues (`More`, `Done`, or `Stuck`) | `Pages` (its cursor rule) | `Direct`, `CachedSource`, and `apply` (which reads `PageEnd`) |
| Which mode serves a request, and who may write | `Cache::plan`, with the `Lease` constructors | every `CachedSource` method |
| What an event does to a record | `cache::record::apply` | every live listing and single page in `CachedSource` |
| What a record proves about a question | `ListingRecord::answer` | `Cache::plan` only |
| Whether a record knows a key | `ListingRecord::knows` | `ListingRecord::answer` only |
| Whether a record covers a run | `ListingRecord::covers_run` | `ListingRecord::answer` only |
| How old an answer is: the oldest `listed_at` of the pages or head it read | `ListedAt::oldest`, and nothing else: over the pages whose intervals meet the run or key (`ListingRecord::oldest_where`), over a Resume's replayed pages, over what one entry observed (`CoverageReport::observe`), and over a report's entries (`CoverageReport::oldest_listed_at`). `RegionView`'s newest page is `ListedAt::newest`. | `CoverageReport`, `Cache::regions`, the oracles |
| Which record answers when several can | `Cache::best_answer`, through `ListedAt::freshest` (newest oldest-`listed_at`; the incumbent wins a tie, so the first met wins walking the subject's prefixes shortest first, recursive record then delimited records at each, head record last, which therefore wins only if strictly newer) | `Cache::plan` |
| Whether the bucket is cached at all | `Cache::new` (directory buckets pass through), and row 26 of `apply` (pass-through after an order violation, one-way) | `Cache::plan`, and `apply` (row 29) |
| What a page that fails the order check becomes (forwarded then an error, or replaced by the error) | `apply`, through its `#[must_use]` `Applied` | the listing and single-page paths of `CachedSource` |
| How many entries a page holds | `PageSource::page_size`, forwarded by `ListingSource::page_size` | replay cutting, `FirstPage` clamping, `scan_prefixes`'s flat-dense cutoff |
| Keep going or stop after a failure, and which token a stop fires (listing or root) | `RunControl::report`, the only reader of the `ErrorPolicy`, from the failure's kind and the stop state | `MatchSender` (every producer in a matcher run) and `download::Tally::record`, for `dl`'s download notification loop |
| What a discovery step spends requests on (`Scans`, `ChecksOwn`, `Local`) | `step_cost` | `any_output_is_spent`; `find_prefixes` (whether an `Any` scans, and whether a `Choice` step builds candidates) |
| What a `Choice` after part 0 makes of a prefix: kept, continued into candidates, or dropped | `ChoiceStep` (`keeps`, `continuations`) | the `Choice` step in `find_prefixes` |
| Whether a listing already reached a prefix or a key: a listed `L` covers `L` + `x`, `x` holding no delimiter | `level_covers`, through `ListedLevels` (`record`, `drop_covered`, `covers_key`) and a step's own roots | `find_prefixes`: every `Any` step (its common prefixes, carried prefixes and the keys its scans return) and every `Choice` step after part 0 (kept and continued prefixes); `scan_roots`; `expand_recursive_frontier` (the keys its probes and scans return); the engine's `get_all_children` (keys of the full listing, through `PrefixSearchResult::listed`) |
| Whether an `Any`'s output will have requests spent on it, so it is checked as it arrives | `S3GlobMatcher::any_output_is_spent`, from the parsed pattern by `step_cost` | the `Any` step in `find_prefixes`, which builds a `Frontier` or an unchecked set from it |
| Whether a frontier may grow (more than `max_prefixes` prefixes is a stop) | `Frontier::checked` and `Frontier::checked_extend`, the only growing operations (module privacy in `crates/s3glob-core/src/glob_matcher/frontier.rs`) | every growing step in `find_prefixes`, which passes an `Err` to `stop_discovery` |
| What held state becomes output (unsent objects, directory matches, a stopped step's matching common prefixes, no directories for a recursive pattern) | `held_output`, which returns `HeldOutput` and sends nothing | two ways out: the normal end of `find_prefixes` (objects into `PrefixSearchResult::objects`, directories unioned into the candidate set, both sent by the engine) and `stop_discovery` (sent through `MatchSender`) |
| How an incomplete run is worded (failed requests, limit hit, fail-fast, reader gone, losses), and how a limit error is printed | `Failures::finish` and `Failures::record`, each one exhaustive `match`; `PrefixLimit`'s `Display` names no flag | `ls` and `dl` in `main` |
| Where a key is downloaded to, or why it is refused | `download::local_path`; wording is `KeyRefusal`'s `Display` | `Downloader::try_download_object`; the download sheet's preview |
| Whether a key or a common prefix matches the pattern, its optional trailing delimiter included | `EntityMatcher::is_match` | `find_prefixes`, `held_output`, `scanned_dir_matches`, `match_obj`; the engine's `get_exact` and `get_all_children`; the tests' oracle through `matches_key` |
| Where the literal lead of a pattern ends | `LiteralLead::of`, over the parts `S3GlobMatcher::parse` read, exposed as `S3GlobMatcher::literal_lead` and `QueryHandle::literal_lead` | `download::prefix_to_strip`, for `dl` and the download sheet |
| What a path mode strips from the keys | `download::prefix_to_strip`, from the pattern's literal lead and the `CommonDir` of the keys | `dl` in `main`; `sheet::plan` |
| Which pool downloads an object | `DownloadQueue::push`, from the object's size | `dl` in `main` |
| Why a run stopped (`StopCause`) | `RunControl` (first stop wins), through `report` and `cancel` | `session::terminal_status` and `Failures::finish`, through `RunControl::end()` |
| What a run lost to panics (`Lost`) | the spawn helper, the only catch, through `RunToken::record_panic` into `RunControl`'s `panicked` cells; wording is `Lost`'s `Display` | `session::terminal_status` and `Failures::finish`, through `RunControl::end()` |
| A query's terminal status | `session::terminal_status` returns the `RunOutcome`, from `RunControl`'s `RunEnd` and the forwarded errors; a rejected glob's `InvalidGlob` comes from the handle's `RejectedAtStart` | `QueryHandle::finish` |
| Whether a cancel stops a run or finds it ended | `RunControl::cancel`, reading whether the run is sealed and its task tracker empty, under its lock | `Session::supersede`, `QueryCanceller`, the handle's drop |
| When a run's set of untracked spawns is complete | `RunControl::seal()`, called by the session's start right after it spawns the root task, by `ls` once `get_objects` returns, and by `download::begin` for `dl` and for a TUI download | `RunControl::cancel`, `RunControl::drained()` |
| Which registered queries a new query cancels | `Session::supersede`, from the `Supersession` chosen at construction (whether that cancel stops anything is `RunControl::cancel`'s) | `query` and `query_glob`, through the one start; the daemon and TUI surfaces choose the policy |
| Which earlier queries a new query waits for before it plans | `Session::drain_set`: listing token fired and a task still live | the new query's root task, bounded by `DRAIN_BOUND` |
| Whether a run's tasks are all gone | `RunControl::drained()`, over the run's task tracker, which only the spawn helper adds to | `QueryHandle::finish`, the drain wait, registry pruning, and `main` before it reads a run's losses |

### Derived state and oracles

The records and every answer derived from them are derived state. The
source of truth is the bucket, which in tests is the fake. The fake
follows AWS's documented ListObjectsV2 behaviour, and is compared with an
S3-compatible reference. The two oracle proptests use a fresh random
seed on each run, replay a failing seed from the package's
`proptest-regressions/`, and run a bounded number of cases in the normal
suite, with a deeper run on demand through a mise task.

- **`prop_session_matches_uncached`** (task 003) is the end-to-end
  oracle.
  - It generates a keyspace with shared prefixes, folder markers (`a/`),
    doubled delimiters (`a//b`) and keys equal to prefixes, and a
    sequence of steps: a query, an injected page fault, a cancel partway
    through, or a mutation of the fake at clock time `T`.
  - After **every step**, one long-lived session's results are compared
    with `S3GlobMatcher::get_objects` over `Direct<FakeKeyspace>`, **as a
    multiset** of (kind, key): object or common prefix, and its name.
    Sizes, times and the rest of an `S3Object` are not compared here;
    the page equality of `prop_cached_source_matches_direct` guards
    them.
  - The clock is a counter the test advances once per step, so a case
    replays exactly.
  - A fault is injected on one of the requests the uncached run of the
    same query made; a cancel fires at the query's `n`th request. A query
    whose fault or cancel took effect must end `Failed` or `Cancelled`,
    and its results must be a sub-multiset of the oracle's: nothing
    invented, nothing duplicated. The one exception is a fault the
    matcher recovers from with nothing lost (a failed `**` expansion
    falls back to listing the prefix whole, and reports nothing). To
    tell, the oracle runs the uncached matcher again with the same fault
    (the same fault address, below, or the same key's head). The rerun
    must fire it too, or the oracle fails. A fault fires only on a
    request with its address, so the session and the rerun met the same
    fault exactly when the address names one request kind. The fake's
    unit tests enforce that (below), and a `CachedSource` Miss sends
    exactly the request `Direct` sends for the same question, the same
    `max_keys` included, so an address aimed at one of `Direct`'s
    requests means the same request in the session. The
    session may end `Completed` only if that faulted uncached run also
    completes, and then, if its report is fresh, with exactly that run's
    results; if its report is stale, the stale rules below apply.
  - Any other query must end `Completed` with a `listed_at` no later than
    now.
  - After a mutation, a query whose oldest `listed_at` is later than `T`
    must equal the uncached run exactly. This catches an under-reported
    age. A query with older data may differ, and reports its age, but
    emits each entry at most once, as the uncached run must too. A
    cancelled query's results are partial, so after a mutation it is
    checked only for that.
  - **The history** (*TUI § History*). The step loop starts every query
    with `query_glob`, from a `GlobOptions` built from the case (its limit
    included). The uncached side builds its matcher through the same
    `GlobOptions::matcher`, so both parse the glob the same way. Steps
    draw their glob from the case's small pool, so globs recur and H2
    is exercised. An `Overlap { older, newer }` step with `older ==
    newer` starts run A of a glob, starts run B of the same glob (the session is `RunConcurrently`, so
    A keeps running), cancels A, finishes B, and only then finishes A.
    B is checked as a query step and A as a cancelled one, and A's late
    end is the write the `RunId` check must drop. After every step the
    oracle compares `Session::history()` with a model it keeps from
    scratch. Per glob the model holds the sequence number of the latest
    run it started, that run's state, its match count and its
    `listed_at`. The state is `Listing` until the run is finished, and
    then is mapped from the `TerminalStatus` that `finish` returned, before
    any `SessionBreak` substitution: `Completed` → `Complete`, `Cancelled`
    → `Incomplete(Cancelled)`, `Failed(Incomplete)` → `Incomplete(Failed)`.
    The model writes this mapping itself rather than calling
    `RunState::of`, because a model that calls the decider cannot catch a
    wrong decider. The match count is the sum of the `Matches` batches the
    oracle read; `listed_at` is the terminal report's `oldest_listed_at`.
    The model then folds (*TUI § History*, *Folding empty entries*)
    from its own sequence numbers and states, at each run's end in end
    order, never at check time: it drops each glob that is empty by the
    model's own predicates (with its own `ever_matched`) and has a
    settled glob with a later sequence number. A dropped glob issued
    again starts afresh in the model. `Overlap { older, newer }` takes
    two independent glob indexes, so an older run can end after a newer
    one settled. The pool includes globs that match nothing in
    the keyspace, so empty `Complete` runs occur as well as cancelled
    ones.
    It compares the entries in newest-first order and every field, ids
    excepted, which are checked only to be distinct, and stable for a
    glob while it stays listed; a glob dropped and issued again must get
    an id never seen before, so the check keeps a set of every id seen,
    not only a map from glob to id. This comparison runs after the step's existing checks, so a
    case that breaks an earlier rule still fails with that rule's message.
  - The regression cases named in *Invariants* sit beside it, and
    `oracle_catches_*` cases run it against a broken `SessionCache` for
    each deliberate break below, so each break stays shown red.
    `oracle_catches_a_stale_run_overwriting_the_newer_one` runs a case
    with one `Overlap` step under a `SessionBreak::StaleRunWrites`. That
    break turns off the recorder's `RunId` check through a `#[cfg(test)]`
    switch on `History`, and the test asserts the error names the history
    step.
    `oracle_catches_a_fold_that_never_runs` runs a case that types
    through non-matches under a `SessionBreak::NoFold`, which turns off
    `History::fold` through a second `#[cfg(test)]` switch, and asserts
    the error names the history step. The single-query regression helper beside the property keeps
    `Session::query(matcher)`: it reads no history.
- **`prop_cached_source_matches_direct`** (task 005) is the seam oracle.
  - It runs random sequences of `ListingSource` calls against a
    `CachedSource` and a `Direct` over the same fake: listings dropped
    after a random number of pages, first pages, existence checks, heads,
    and interleaved concurrent listings.
  - After each call it checks that the pages match **page for page**
    (entries, boundaries, `has_more`). Under an injected fault, the
    cached side yields a prefix of the direct side's pages and then the
    error.
  - It also counts inner calls: a Hit makes none, and a Resume's first
    inner call carries the recorded position.
- **The per-cell hit tests and the exhaustiveness guard** (task 005)
  prove that hits happen. Neither proptest fails on a cache that never
  hits.
- **The fake's known-answer cases** (task 002) also run in the
  integration suite against versitygw, with a small `max_keys`. versitygw
  is an S3-compatible reference, not ground truth. The cases cover how
  common prefixes count toward `max_keys`, folder-marker roll-up, and no
  common prefix repeated across pages.
  - The cases live in `tests/common/listing_cases.rs`, which both the
    fake's unit tests and the integration suite compile, so both run the
    same table.
  - Any case where versitygw differs from AWS is a sanctioned exception,
    listed with its reason in `VERSITYGW_EXCEPTIONS` beside the
    integration test. For each one, the fake's own unit tests pin AWS's
    documented behaviour. A listed case must still differ, so the list
    only shrinks. Each entry names a case and why versitygw's answer
    differs.
  - AWS doesn't document how `StartAfter` combines with a delimiter, so
    the fake refuses that request rather than guess. The cache never sends
    it (`Resume::StartAfter` is recursive only).
  - The fake addresses a fault by (prefix, delimiter, `max_keys`,
    lineage, page). The lineage is `Token` or `StartAfter`. In the
    `Token` lineage the request with no position is page 0, and each
    token carries the number of the page it fetches, so a fault hits the
    same page however a token lineage was resumed. A `StartAfter`
    request is page 0 of the `StartAfter` lineage, and its tokens carry
    that lineage, so the pages after it are numbered within it. So a
    fault aimed at one of `Direct`'s requests, which never use
    `StartAfter`, never fires inside a `StartAfter` lineage. `max_keys`
    is part of the address, so a `list_first_page` probe, an existence
    check and a full listing's first page are three addresses.
  - `fail_page(prefix, delimiter, max_keys, page)` fails a page of the
    `Token` lineage, and `fail_start_after(prefix, delimiter, max_keys,
    page)` a page of the `StartAfter` lineage (page 0 is the `StartAfter`
    request itself; this is how a test reaches row 17). `fail_request`
    maps a request to its own address, a `StartAfter` request to the
    `StartAfter` lineage. A fault fails one request.
  - The fake's unit tests pin the address: `max_keys` of 1, of `n`, and
    unset are three addresses; a fault on page `N` of the `Token` lineage
    never fires inside a `StartAfter` lineage; and a `StartAfter` fault
    fires only in its own lineage.

Grouping and page cutting are private to the cache module, and the fake
shares no code with them.

All of these must be shown red. Task 003 lists the deliberate breaks:
mark a delimited listing as covering its subtree, replay nested
prefixes, emit a cached object twice, and drop the rest of a page on
resume. The session oracle also has its own: report replayed data as
listed now, end a failed listing quietly on a page with no matching
entries, and a session that reports a cancelled query as completed.
Task 005 applies each one to the real `CachedSource`. It adds
`Break::NeverAnswer` (no record ever answers), the hit tests' negative
control, and `Break::DropSecondLivePage` (a recursive listing's second
live page forwarded empty), the control for a fault the matcher
recovers from (AC 15).

### Boundaries

This design crosses no authorization boundary. The seam and session
outputs (`Page`, `FirstPage`, `CoverageReport`, `RegionView`) are still
dedicated types built field by field, so no SDK field and no
continuation token reaches the engine, the session, or daemon output by
accident.

### Diagrams

![Session cache: components, record lifecycle, and a resumed listing](docs/diagrams/session-cache.svg)

Source: [`docs/diagrams/session-cache.d2`](docs/diagrams/session-cache.d2).
Render it with `d2 docs/diagrams/session-cache.d2 docs/diagrams/session-cache.svg`.

![Session: the query lifecycle, a refinement that waits for the superseded query to drain, and a panicked task recorded on its run](docs/diagrams/session-lifecycle.svg)

Source: [`docs/diagrams/session-lifecycle.d2`](docs/diagrams/session-lifecycle.d2).
Render it with `d2 docs/diagrams/session-lifecycle.d2 docs/diagrams/session-lifecycle.svg`.

## Downloads

`main` chooses the objects and the settings, and `download`
(`crates/s3glob-core/src/download.rs`) maps keys to paths, fetches, writes
and counts:

| Function | Does |
| --- | --- |
| `CommonDir::add(&mut self, key)` | keeps the longest common directory of the keys added so far, at one comparison a key |
| `prefix_to_strip(&LiteralLead, PathMode, &CommonDir) -> String` | what the path mode strips from each key |
| `begin(Bucket, &RunControl, Settings) -> (DownloadQueue, Downloads)` | starts the pools on the run's root token and seals the run |
| `DownloadQueue::push(object) -> Queued` | queues one object on the pool its size selects |
| `Downloads::recv() -> Option<Notification>` | the next file finished, chunk written or failure |
| `Downloads::drain(&mut self, &mut Tally, &RunControl) -> Option<RunEnd>` | for the TUI: records what has arrived without waiting, and gives the run's end once it is over (*TUI § One downloader*) |
| `Tally::record(&mut self, &Notification, &RunControl) -> ReportOutcome` | counts it, and reports a failure to the run |

- `Settings` is `{ strip, flatten, base, max_parallelism }`.
- The pools' tasks are the caller's last spawn outside a task, so `begin`
  seals the run (*Errors and cancellation § Sealing*). `dl` calls it once:
  right after `get_objects` returns, or after the listing ends for
  `--path-mode shortest`, which must see every key first.
- Dropping the queue says there are no more objects. While it is held the
  pools' tasks wait on it, so the run is not over.
- The queue holds bare objects. The bucket, `strip`, `base` and `flatten`
  are held once per run and shared by its tasks, so a large set costs one
  queued copy of its objects and nothing else that grows with it.
- `CommonDir` compares bytes and cuts after the last shared `/`, which is
  never inside a character.
- `Tally` is `{ files, bytes, received, failed, first_error }`. `bytes` is
  the listed size of the completed files. `received` also counts the bytes
  of files in flight and of files that then failed. `dl` prints failures
  as they come and reads only `files` and `received`.

**`from-first-glob` strips the directories of the pattern's literal lead.**
The lead is the text before the first part that could match more than one
text. `S3GlobMatcher::parse` decides it once, from the parsed parts before
it merges them, and `S3GlobMatcher::literal_lead` returns it. It is a
`LiteralLead`, a newtype with a private field in a leaf module of its own
(`crates/s3glob-core/src/glob_matcher/lead.rs`). `LiteralLead::of` makes one
from the parsed parts, and `LiteralLead::shared_with` from two others (*TUI
§ Marking files § Downloading marked files*), so none is made from text.
`prefix_to_strip` takes a `&LiteralLead`, so passing it a raw pattern
doesn't compile. A part belongs to the lead when it can only be one text:
plain text, or a class or brace whose alternatives are all the same (`[*]`,
`[a]`, `{a}`). `[a]` is a way to write `a`, as `[*]` is for `*`. The parts
are read before the merge because `x/{a/b,a/c}` merges into two texts that
share `x/a/`, while the first glob is the brace.

`prefix_to_strip` cuts the lead after its last `/`, whatever the
delimiter, since a key's `/` is what makes directories of it. A lead with
no `/` strips nothing: the mode keeps the path from the first part that
holds a glob, and that part is then the first one. So `foo*` saves `foobar`
under its full name.

| Pattern | Key | Strips | Saved as |
| --- | --- | --- | --- |
| `logs/weird/*` | `logs/weird/x` | `logs/weird/` | `x` |
| `logs/we[*]rd/*` | `logs/we*rd/x` | `logs/we*rd/` | `x` |
| `logs/[2]024/*` | `logs/2024/x` | `logs/2024/` | `x` |
| `logs/{a}/x*` | `logs/a/xy` | `logs/a/` | `xy` |
| `logs/{a,b}/x*` | `logs/a/xy` | `logs/` | `a/xy` |
| `foo*` | `foobar` | nothing | `foobar` |
| `a.txt` | `a.txt` | nothing | `a.txt` |
| `a[*]b.txt` | `a*b.txt` | nothing | `a*b.txt` |

`dl` asks its matcher. The sheet has no matcher, so the `QueryHandle` of a
query that parsed carries the lead, and the driver keeps it with the
query's pattern and gives it to its `Rows` (*TUI § Phases*). Nothing
outside the parser looks for a glob character in a pattern.

Tests: `test_prefix_to_strip` is the table, through
`GlobOptions::matcher`; `test_download_prefix_from_first_glob` runs
`logs/we[*]rd/*` and others through the CLI, and asserts the exact set of
files under the destination, by their stripped paths;
`what_starts_is_what_the_sheet_showed` has a picked pattern holding a
`[*]`. The oracle properties check that every reported entry starts with
the literal lead, so the lead is never longer than what the matcher
accepts.

**A partial file never has the final name, and is removed.** Each object
is written to a temporary file in its final directory, made with
`tempfile::Builder` (prefix `.s3glob-tmp-`; mode `0o666` less the umask
on Unix, as `File::create` gives), and moved to its name with
`TempPath::persist` once the body is complete. The name is random, so
two downloads into one directory can't share a temporary file.
`TempPath` removes the file when it is dropped, so every way a
download's future can end cleans up: an error, a panic, and the drop
that a cancel or `--fail-fast` makes. The process ending before the
future is dropped (a kill, a crash, `dl` interrupted with Ctrl-C, `dl`
exiting because it can't write its output, or a TUI quit that timed out)
leaves `.s3glob-tmp-*` files behind; nothing scans for them later.

**No filesystem call runs on an async worker.** A disk that stops
answering holds the thread that calls it, and up to 500 small files are
written at once. If they held every worker of the runtime, no timer would
fire: the TUI could neither search nor keep the bound on its stop. So
making the directory, creating the temporary file, closing and renaming
it, and removing it when it is dropped each run on tokio's blocking pool.
The first three go through `crate::spawn::run_blocking`, and the removal
through `clean_up_blocking`. The body's writes are
`tokio::fs::File`'s, which makes them on the same pool.

- **The run counts such a call until its output has been handed over or
  dropped**, so `RunControl::drained()` still means that no temporary file
  of the run is left or can appear. The call holds a token of the run's
  tracker and sends its output through a oneshot. When a cancel has
  dropped the task that waited, the send fails, and the output, with the
  file it owns, is dropped before the token. A `JoinHandle` would drop it
  after. The writes are not counted: one still in flight can't create or
  name a file.
- **A call that has not begun when the run is cancelled does nothing.**
  One that has begun is finished, and what it made is removed, except for
  a directory.
- **A cancel during the rename leaves the complete file under its final
  name, or nothing.** The complete file is then not in the count of saved
  files, since the task that would have reported it is gone.
- **A panic in a call is that download's loss**, as anywhere in its task
  (*Errors and cancellation § A panicked task*).
- **The pool is shared, and a hung disk can still fill it.** It has 512
  threads, and tokio looks up host names on it. One run can hold
  more downloads than that, so with enough of them stuck, listings and
  requests that need a new connection wait for the disk too. Timers, keys and the bound on
  the TUI's stop don't depend on the pool.

Only the request is retried: a failure while the body streams fails that
file. An existing file of the same name is replaced, whole, when its
download completes.

**What runs at once fits the open files.** Each request holds a connection until its body is
read, and a download's a temporary file too, while a system can allow a process as few as 256
of both together (macOS, `ulimit -n`). `open_files` (`crates/s3glob-core/src/open_files.rs`)
has the rule:

- **Both programs raise their soft limit first** (`raise_limit`), to 32,768 or to the hard
  limit if that is less. macOS can refuse that though its hard limit says "unlimited", and
  is then asked for the 10,240 that it always allows. Windows has no such limit. A program
  that s3glob starts, as a `credential_process`, inherits the raised limit. That matters only
  to one that itself opens more than 1,024 files and waits for them by `select`. The number
  is no higher because some programs close every number up to their limit as they start.
- **`requests_at_once` is the one decider of the rest**: the limit less 64 for all else, by
  two for each request, if that is less than `--max-parallelism`. That is 96 for a limit of
  256 and 480 for 1,024. It is the ceiling of the `Retrier`, whose slots every listing and
  download shares, so a pool may start more downloads than that, and they wait for a slot
  with nothing open.
- **Our client has no more connections to a server than there can be requests**
  (`platform_tls::AtMost`), idle ones included. hyper by itself opens one for each request
  that finds none idle, and keeps it when a returned one serves the request first. The count
  is for each server, or the bucket's idle connections could keep out a request for
  credentials.
- **The SDK's client can't be bounded so**, with `S3GLOB_PLATFORM_TLS=0`. Four connections are
  counted for each of its requests. Over TLS it can open more, and the next rule saves the
  files then.
- **A download waits for room** when its temporary file can't be opened for want of it, by
  this process's limit or the system's: up to 30 s (`WAIT_FOR_ROOM`), with its connection
  open. A connection that can't be opened is a transient error, which `Retrier` retries.

Tests: `tests/open_files.rs` runs the program with a limit of 128, with and without a higher
hard limit.

**A key never chooses a path outside the destination.** Keys are untrusted:
whoever can write to the bucket names them. `download::local_path` is the
only function that turns a key into a local path. It strips the path mode's
prefix, flattens if asked (every character that the platform splits a path
at becomes a `-`: `/`, and on Windows `\` too), and then reads the result's
`std::path::Component`s. The check comes last because stripping can expose
a leading `/`: `a//etc/x` without `a/` is `/etc/x`, and joining an absolute
path replaces the destination. The path has the platform's separators, the
destination's own included, so it can be shown as it is: `C:\out\b\c`, and not
`C:\out\b/c`, in the sheet, in what `dl` prints and in an error.

| The path after stripping and flattening | Result |
| --- | --- |
| only ordinary names and `.`, at least one ordinary name (`b/c`, `b//c`, `b..c`, `...`) | the destination joined with it |
| has a `..` component, wherever it is | `KeyRefusal::ParentDir` |
| starts at the root | `KeyRefusal::Absolute` |
| starts with a Windows drive or UNC share | `KeyRefusal::DriveOrShare` |
| has no ordinary name (empty, `.`): it is the destination itself, whose temporary file would be beside it | `KeyRefusal::NoFileName` |
| the key does not start with the prefix to strip | `KeyRefusal::OutsidePrefix` |

A refused key is a failed download like any other: it is printed with the
key and the reason, counted, and stops the run only under `--fail-fast`. It
is refused before its request is sent and before any directory is created.

The check reads names only. A symlink already inside the destination is
followed.

## Daemon

`s3glob daemon` is a Unix-socket server
that speaks NDJSON. It is a test harness for the session, so its polish
is low, but its protocol is a boundary: session outputs cross it as the
wire types below, and session types are never serialized.

```text
s3glob daemon --socket <path> --bucket <name> [global flags]
```

The global flags (`--region`, `--delimiter`, `--max-parallelism`,
`--max-retries`, `--max-prefixes`, `--fail-fast`, ...) mean what they
mean for `ls`, and apply to every query of the daemon's life. The
subcommand exists only on Unix (`#[cfg(unix)]`): it needs Unix sockets.

### Scope

What this design adds:

- a **wire protocol**: closed request and reply types, each built field
  by field from a session or cache type, and the only types that reach
  the socket;
- a **connection lifecycle**, one state machine per connection, over one
  `Session` with `CancelPrevious`;
- **one cache shared by all connections**;
- **backpressure** between a query's events and a slow socket;
- a **clean shutdown** on a signal, with a bound;
- `Cache::stats()`, the one source of the cache's counts, for the
  daemon's `stats` op and the TUI's status line;
- `GlobalOpts::glob_options()` and `GlobOptions::matcher`: the one place flags
  become matcher settings, and the one place those settings reach a
  matcher, for the daemon and `ls`/`dl` alike;
- a **peer check** at accept: only the daemon's own user is served.

Out of scope: history. Task 007 owns what history annotations mean, and
it waits until the maintainer has tried the TUI, so the daemon has no
`history` op and no stub of one; a `history` request gets `unknown_op`
like any other unknown op. Also out of scope: authentication beyond the
peer's uid, and per-query options (every query uses the daemon's
flags).

### Processes, sessions and the cache

The daemon builds one `Bucket` and one `Cache<Bucket>` at start, keyed
by the bucket identity like any `Cache`, and holds it in an `Arc`. Each
accepted connection gets its own `Session::new(Arc::clone(&cache),
SessionOptions { supersession: CancelPrevious, error_policy })`, with
the error policy from `--fail-fast`.

**One cache for all connections, one session per connection.** The
cache is the reason the daemon exists; a cache per connection would
throw away everything a client listed when it reconnects, and two
clients of one daemon would list the same bucket twice. Sharing is
already safe: `Session<C>` holds an `Arc<C>`, and the cache is built for
concurrent queries (one lease per record key; a query that meets a held
lease lists without recording, row 28, which is correct). What a second
connection sees: every record any connection has written. The same glob
on a second connection is served from the first connection's records,
and its terminal status reports their `listed_at`. Supersession and the
drain wait stay per session, so one connection never cancels another's
query, and a connection's new query never waits for another
connection's stopped query (it may meet `LeaseHeld` and re-list, which
costs requests but is never wrong).

A client that wants queries in parallel opens more connections.
Rejected: `RunConcurrently` on one connection. It would let a client
start queries it never reads, and every client would need its own
cancel discipline; `CancelPrevious` matches how the TUI uses a session,
so the daemon exercises the session the way its main surface does.

**What a query is configured with.** The daemon turns its flags into a
`GlobOptions` once, through `GlobalOpts::glob_options()`, the one place flags
become matcher settings (including `--no-recursive-auto-parallel`
forcing `min_prefixes` to 0). `GlobOptions` lives in
`crate::glob_matcher`, and `GlobOptions::matcher(&self, glob)` is the
one place those settings reach a matcher: it parses the glob with the
options' delimiter and `cross_delim`, then sets parallelism and the
prefix limits. `Session::query_glob` and `ls`/`dl` in `main` both call
it, so the daemon and the CLI can't configure the same glob
differently. The matcher's setters (`set_max_parallelism`,
`set_max_prefixes`, `set_min_prefixes`) are
`pub(in crate::glob_matcher)`, so a caller outside the module that
configures a matcher by hand is a compile error. The session oracle,
which tunes `min_prefixes`, lives inside the module.

**No task is spawned outside the session.** The accept loop and every
connection run in the daemon's main task: the listener and a
`futures_util::stream::FuturesUnordered` of connection futures, polled
together. Each connection future runs its driver and its writer joined
in one future. Only the session's queries spawn, through the spawn
helper as always. This keeps the spawn lint without an exception.
Rejected: spawning a task per connection through `spawn_until_cancelled`
under a daemon-wide `RunControl`. That helper drops the future when its
token fires, which is the opposite of a graceful shutdown (the
connection must keep running to write its terminal status), and a
connection is not a run: it has no error policy, stop cause or `Lost`.
A panic in a connection future therefore panics the daemon's main task
and the process exits non-zero; a stale socket file is left behind, and
the next start removes it under the lock (below). A connection bug is
loud, never a silently dead connection.

Because every connection runs on that one task, anything that blocks
its thread delays them all. `Cache::stats()` takes the records lock
(a `parking_lot` mutex, never held across an `.await`), so while a
query's page is being applied a `stats` request blocks the main task's
thread for that long. Timers on that task, the slow-reader grace
included, then fire late, but they fire.

### The socket

Anyone who can connect can list the bucket with the daemon's
credentials, so the socket is a trust boundary. Two rules hold it: one
daemon per path, decided under a lock, and one user per daemon, decided
at accept.

- **The daemon holds `flock(<path>.lock)`, exclusive, for its whole
  life.** It opens or creates `<path>.lock` (mode `0600`) with
  `O_NOFOLLOW`, so a symlink planted at that path is refused rather than
  followed, and it refuses a lock file not owned by its effective uid
  (exit 1, naming the path). So another user who can write the
  directory can at most stop the daemon from starting, never take it
  over or make it lock a file of theirs. It takes the lock without
  waiting; if another process holds it, the daemon exits 1 naming the
  path. The OS drops the lock when the process dies, so a
  crash never leaves it held. The lock file is never removed: removing
  it would let a racing daemon lock a new inode at the same path. Every
  step that touches the socket path happens under the lock, so two
  daemons starting together can't both probe, bind and rename, and a
  stale socket is never removed while another daemon is binding:
  1. **Probe.** If the path exists, the daemon connects to it. A
     connection that succeeds means a daemon is listening that doesn't
     hold the lock (one started by an older build): it exits 1 naming
     the path. `ECONNREFUSED` on a socket file means a stale socket: it
     is removed. Anything else at the path (a regular file, a
     directory) is refused and left alone.
  2. **Bind.** It binds `<path>.<pid>.tmp` (removing a leftover of that
     name first), sets its mode to `0600`, and renames it onto `<path>`.
     The rename is atomic, so the final path never has a looser mode.
     Rejected: `umask` around `bind`; the umask is process-wide and the
     runtime's threads are already running.
  3. **Unlink at exit.** At shutdown, still under the lock, the path is
     removed only if it still names this daemon's socket (same device
     and inode as the one bound).
- **Only the daemon's own user is served.** At accept the daemon reads
  the peer's credentials (`UnixStream::peer_cred()`) and asks
  `daemon::peer_is_owner(peer_uid, daemon_euid)`, the one decider, with
  the daemon's effective uid read once at start. A mismatch, or
  credentials that can't be read, closes the connection with no reply
  and a warning in the log. This closes the window in which a client
  could connect through `<path>.<pid>.tmp` before its mode is set, and
  the boundary no longer depends on the mode of a directory the daemon
  doesn't own. The socket's `0600` mode stays as a second layer.
- `sun_path` is short (about 104–108 bytes); a longer path fails at bind
  with the OS error, which the daemon reports with the path.

### The protocol

#### Framing

One JSON object per line, UTF-8, ended by `\n`, in both directions. A
request line longer than `MAX_REQUEST_LINE` (64 KiB; a request is an op,
an id and a glob, so any legitimate one is far shorter) is discarded up
to its newline and answered with `request_too_long`; reading continues
with the next line. Bounding the line bounds what one connection's
reader can buffer.

Lines are cut by `daemon::LineFramer`, a `tokio_util::codec::Decoder`
whose item is `Frame::Line(bytes)` or `Frame::TooLong`. Past
`MAX_REQUEST_LINE` bytes without a newline it yields `TooLong` once and
skips to the next newline. It never fails on content: only an I/O error
or EOF ends the stream, and an unterminated line at EOF is dropped (the
client is gone). UTF-8 is checked by `wire::parse_request`, not the
framer. Rejected: `LinesCodec` with a maximum length. On an over-long
line or invalid UTF-8 it returns `Err`, and `FramedRead` then ends the
stream with `None`, which the driver would read as EOF and close the
connection.

#### Requests

`wire::Request` is a closed enum, internally tagged by `op`, with
`deny_unknown_fields` on every variant. Every request carries `id`: a
JSON string of 1 to 128 bytes, chosen by the client. Every reply that
answers a request echoes its `id`, and every event of a query carries
the query's `id`. That is the only correlation: the daemon does not
check that ids are unique (they are the client's), and the ordering
rules below keep a reused id readable.

| `op` | Fields | Does |
| --- | --- | --- |
| `query` | `id`, `glob` | Starts the glob (the key pattern, without bucket or `s3://`) as the connection's query, superseding the connection's previous query if it is still running. |
| `cancel` | `id`, `query` | Cancels the connection's current query if its id equals `query` and its terminal status has not been written. |
| `stats` | `id` | Answers with the shared cache's counts. |

`cancel` names its target so a late cancel can't hit the next query: a
client that sees `q1` end, sends `q2`, and then a cancel meant for `q1`
gets `not_running`, and `q2` runs on.

#### Replies

`wire::Reply` is the only type the writer accepts, so it is the only
thing that reaches the socket. Every line has `id` (a string, or `null`
where no id applies) and `kind`.

| `kind` | Answers | Fields |
| --- | --- | --- |
| `matches` | a query's `QueryEvent::Matches` | `matches`: array of `Match`, never empty |
| `listing_failed` | `QueryEvent::ListingFailed` | `message` |
| `limit_reached` | `QueryEvent::LimitReached` | `limit`: `Limit` |
| `status` | the query's `TerminalStatus`, at most one per query (*Invariants* says when it is written) | see below |
| `cancel` | a `cancel` request | `outcome`: `accepted` or `not_running` |
| `stats` | a `stats` request | `stats`: `Stats` (below) |
| `error` | a line that is not a valid request | `code`, `message` |
| `shutdown` | nothing: the daemon is shutting down; the last line before EOF | none (`id` is `null`) |

One `matches` line per `QueryEvent::Matches`, so a line carries at most
one page's matches and the writer's capacity counts session events.

`Match` is one of (the `type` tag first):

- `{"type": "object", "key", "size", "last_modified", "etag",
  "storage_class"}`: from `PrefixResult::Object`'s `S3Object`.
  `last_modified` is RFC 3339 in UTC; `etag` and `storage_class` are
  `null` when S3 sent none. `checksum_algorithms` and `restore_status`
  do not cross: nothing reads them yet, and a field is added to the
  wire on purpose, never by default.
- `{"type": "prefix", "prefix"}`: from `PrefixResult::Prefix`.

`Limit` is `{"max_prefixes", "glob", "message", "remedy"}`: the limit
and the glob so far from `PrefixLimit` (through accessors; its fields
are private), its `Display` as `message`, and `remedy`, the daemon's
own wording of how to raise it: `"restart the daemon with a higher
--max-prefixes"` (*Discovery limits*: each surface names its own
parameter).

`status` lines, one shape per `TerminalStatus` variant:

| Session status | Wire fields |
| --- | --- |
| `Completed { report }` | `"status": "completed"`, `served` |
| `Cancelled { report }` | `"status": "cancelled"`, `cause`, `served` |
| `Failed(InvalidGlob { message })` | `"status": "failed"`, `"failure": "invalid_glob"`, `message`; no `served`: it read nothing |
| `Failed(Incomplete { messages, lost, limit, report })` | `"status": "failed"`, `"failure": "incomplete"`, `messages`, `lost`: array of `Lost`, `limit`: `Limit` or `null`, `served` |

- `cause` says who cancelled: `client` (a `cancel` request),
  `superseded` (a newer `query` on the connection), `slow_reader`
  (*Backpressure*), or `shutdown`. `Connection::cancel_live` records the cause of
  the first cancel it makes on a query; later ones don't change it, as
  `RunControl` keeps the first stop. It is read only when the status is
  `Cancelled`: a cancel that found the query already ended changed
  nothing, so its cause is not reported. The session cancels a daemon
  query only through the connection's calls (its handle's drop cancel
  fires only once the client is gone and nothing is written), so a
  `Cancelled` status with no recorded cause is unreachable; it is
  written as `"cause": null` rather than a guessed cause.
- `Lost` is `{"lost": <kind>, "uri"?, "message"}` with kind `subtree`
  or `candidate` (with `uri`), `download` (with `uri`),
  `pending_downloads` or `query`, and `message` from `Lost`'s `Display`.
  The download kinds can't occur in a session; they are mapped because
  the map is an exhaustive `match`.
- `served` is the `CoverageReport`, and is how a client sees that a
  query was served from cache and how old it is:
  `{"oldest_listed_at": time or null, "questions": [...]}`, one element
  per `CoverageEntry`, in the report's order (the order questions were
  planned): `question` (`listing` with `prefix` and `delimiter` or
  `null`; `first_page` with `prefix` and `max_keys`; `any_key_under`
  with `prefix`; `head` with `key`), `mode` (`hit`, `resume`, `miss`),
  `recording` (`recorded`, `no_page`, `not_newer`, `order_violation`,
  `stale_lease`, `lease_held`, `directory_bucket`, `not_applicable`,
  `not_cached`) and `listed_at` (time or `null`). No continuation token
  or record generation crosses: neither is in a `CoverageEntry`.
- A time is RFC 3339 in UTC, sub-second digits when nonzero. A
  `ListedAt` is formatted by a named `ListedAt` method, so `ListedAt`
  still exposes nothing that can be compared.
- **Free-text fields cross unfiltered**: `listing_failed`'s `message`,
  `Lost`'s `message`, `invalid_glob`'s `message`, an incomplete status's
  `messages`, and `Limit`'s `message`. They can carry SDK error text,
  bucket paths and keys. That is acceptable because the peer is the
  daemon's own user (*The socket*). They are for people, not a contract:
  a client must not parse them, and the closed fields beside them carry
  every distinction a client acts on.

Each wire type is built by a `From` (or a function) that destructures
its source without `..` and matches without `_`, so a new field or
variant of a session or cache type is a compile error in the map until
someone decides whether it crosses.

#### Malformed requests

A line that is not a valid request gets one `error` reply, and the
connection stays open: the next line is read as usual. `code` is a
closed enum:

| `code` | When |
| --- | --- |
| `invalid_json` | the line is not UTF-8 or not JSON |
| `unknown_op` | a JSON object whose `op` is a string naming no request (`history` included) |
| `invalid_request` | anything else that is not a request: not an object, no `op` or a non-string `op`, a missing, extra or mistyped field, an `id` empty or over 128 bytes |
| `request_too_long` | the line exceeded `MAX_REQUEST_LINE` |

`id` echoes the line's `id` when the line is a JSON object whose `id` is
a valid id, otherwise `null`. `message` is the parser's description of
the client's own line; it names wire fields and ops, nothing internal.

`unknown_op` is its own code so a client can tell an older daemon from
its own mistake.

### The connection lifecycle

A connection is one driver loop. It owns the connection's `Session`, the
read half, and a `Connection`. `Connection` holds the writer channel's
sending side and the connection's live queries, oldest first: each
one's `QueryHandle`, its id, and its cause slot (the cause of the first
cancel the connection made on it). **`Connection::cancel_live(cause)`
is the only writer of a cause**: it cancels every live query and sets
the cause of each one whose slot is empty. The driver's paths (a
`cancel` request, supersession, the shutdown notice) and `send`'s rules
are all `Connection` methods that go through it, so "the first cause
wins" has one owner. For supersession the driver calls
`cancel_live(superseded)` just before `session.query_glob`; the
session's own `CancelPrevious` cancel then finds the query already
cancelled. The writer
owns the write half and the receiving side, writes each `Reply` it
receives as one line, and records the time it finished each line (its
last progress).

**Every send is `Connection::send(&mut self, reply) -> Sent |
WriterGone`.** `Connection` is the only holder of the channel's
`Sender`, so no other code can put a reply on the channel, and `send`
takes `&mut self`, so with one owner two sends can't overlap. While the
channel is full, `send` waits, selecting on three things, and applies
each one's rule itself:

- **capacity**: the reply is queued; `Sent`;
- **the no-progress grace** (*Backpressure*): the first expiry calls
  `cancel_live(slow_reader)`; a second expiry, a further
  `SLOW_READER_GRACE` with still no progress, gives up: `WriterGone`,
  and the connection goes to `Closing`;
- **the shutdown notice**: `cancel_live(shutdown)` (*Shutdown*), and
  keeps waiting. From then on this send runs no grace: the queries are
  already cancelled, and `SHUTDOWN_BOUND` governs.

`WriterGone` also comes back at once when the writer has ended because a
write failed.

States:

| State | Meaning |
| --- | --- |
| `Idle` | No query whose status is unwritten. Requests are read. |
| `Streaming(q)` | Query `q`'s status is unwritten. Requests and `q`'s events are read, whichever is ready first. |
| `Superseding(old, new)` | Transient, inside the handling of a `query` request: `new` has started (which cancelled `old`), and the driver forwards `old`'s remaining events and writes `old`'s status before it reads `new`'s first event. Requests are not read. |
| `ShuttingDown(qs)` | The daemon is shutting down. `qs` is the connection's live queries in order, oldest first (none, one, or the two of `Superseding`). Each is cancelled with cause `shutdown`; their remaining events and statuses are written in that order, then `shutdown`, then the write half closes. Requests are not read. |
| `Closing(qs)` | The client is gone. `qs` is ordered as for `ShuttingDown`. Each is cancelled and finished (waited for), and its events are discarded. Nothing is written. |
| `Closed` | Terminal. The connection future has returned: no query of this connection has a task left. |

Transitions. "Read" means the driver's read of the next request line;
"event" means `q.next()` yielding; "send" means `Connection::send`. A
row whose send returns `WriterGone` takes the "writer gone" row
instead.

| From | Input | Guard | Does | To |
| --- | --- | --- | --- | --- |
| (accept) | connection accepted | `peer_is_owner` true | builds the connection's `Session` | `Idle` |
| (accept) | connection accepted | `peer_is_owner` false, or credentials unreadable | closes the connection with no reply, logs a warning | `Closed` |
| `Idle` | `query` | — | `session.query_glob(glob, &glob_options)` | `Streaming(new)` |
| `Idle` | `cancel` | — | sends `cancel` `not_running` | `Idle` |
| `Idle` | `stats` | — | sends `stats` from `Cache::stats()` | `Idle` |
| `Idle`, `Streaming` | malformed line, or line too long | — | sends `error` with its code | unchanged |
| `Streaming(q)` | `query` | — | `cancel_live(superseded)`, then `session.query_glob` starts `new` (its `CancelPrevious` cancel finds `q` already cancelled). An invalid glob supersedes too (session decision 2). | `Superseding(q, new)` |
| `Superseding(old, new)` | `old.next()` yields | — | sends it | `Superseding` |
| `Superseding(old, new)` | `old.next()` is `None` | — | `old.finish()`, sends `old`'s `status` | `Streaming(new)` |
| `Streaming(q)` | `cancel` | `query` equals `q`'s id | `cancel_live(client)` (`q` is the only live query); sends `cancel` `accepted` (it precedes `q`'s status) | `Streaming(q)` |
| `Streaming(q)` | `cancel` | `query` differs | sends `cancel` `not_running` | `Streaming(q)` |
| `Streaming(q)` | `stats` | — | sends `stats` (it may fall between `q`'s events) | `Streaming(q)` |
| `Streaming(q)` | event | — | sends it | `Streaming(q)` |
| `Idle`, `Streaming(q)`, `Superseding(old, new)` | a send waits, and its deadline passes (*Backpressure*) | first expiry | `cancel_live(slow_reader)`: `q`, or both `old` and `new` (the same reader is behind both); keeps waiting on the same send. In `Idle` there is nothing to cancel. | unchanged |
| `Idle`, `Streaming(q)`, `Superseding(old, new)` | the same send still waits, and its second deadline passes | second expiry | `send` returns `WriterGone`; the queries are already cancelled | `Closing(qs)` |
| `Idle`, `Streaming(q)`, `Superseding(old, new)` | the shutdown notice while a send waits | — | `cancel_live(shutdown)`; keeps waiting on the same send with no grace | `ShuttingDown(qs)` once the send returns |
| `Streaming(q)` | `q.next()` is `None` | — | `q.finish()`, sends `q`'s `status` | `Idle` |
| `Idle` | read returns EOF or an error | — | — | `Closed` |
| `Streaming(q)` | read returns EOF or an error | — | cancels `q` | `Closing([q])` |
| `Idle`, `Streaming`, `Superseding`, `ShuttingDown` | writer gone (a write failed, or the second no-progress expiry) | — | cancels every live query of the connection | `Closing(qs)` |
| `Closing(qs)` | — | — | `finish()`es each query in order, discarding events and statuses | `Closed` |
| `Idle`, `Streaming(q)` | shutdown notice | — | `cancel_live(shutdown)` | `ShuttingDown([]` or `[q])` |
| `Superseding(old, new)` | shutdown notice | — | `cancel_live(shutdown)`: `new` gets cause `shutdown`; `old` keeps `superseded` | `ShuttingDown([old, new])` |
| `ShuttingDown(qs)` | the first query's events, then `None` | — | sends each, then its status; then the next query | `ShuttingDown` |
| `ShuttingDown(qs)` | a send waits | — | keeps waiting, with no grace: the queries are already cancelled, and `SHUTDOWN_BOUND` ends the wait (*Shutdown*) | `ShuttingDown` |
| `ShuttingDown([])` | no query left | — | sends `shutdown`, closes the write half once the writer has drained | `Closed` |
| `ShuttingDown`, `Closing` | a request line | — | not read | unchanged |
| `ShuttingDown`, `Closing` | shutdown notice | — | ignored: `ShuttingDown` has already acted on it, and `Closing` writes nothing | unchanged |

Decisions behind particular rows:

- **A superseded query's events are written, then its status, before
  the next query's first event.** Events of two queries never
  interleave on a connection, so a client can read the stream as a
  sequence of whole queries, and a superseded query still ends with its
  status (`cancelled`, cause `superseded`, unless it had already ended:
  then its own outcome). After the cancel, `MatchSender` forwards
  nothing more, so `old` has only what was already queued, and
  `finish` waits for its drain, which is one scheduler pass in normal
  running (*Draining a stopped query*). Requests wait meanwhile.
- **EOF on the read half means the client is gone.** A client keeps its
  write half open until it has read every status it wants. Rejected:
  treating a half-close as "no more requests, but keep writing". A
  stream socket can't tell a half-close from a client that has gone
  until a write fails, so a vanished client whose query matches nothing
  for a long listing would keep spending requests until the query
  ended. `nc -U` keeps stdin open in interactive use; a script pipes
  requests and keeps the pipe open until it has read the status.
- **Disconnecting cancels and drains.** The connection future returns
  only after `finish` has returned for every query of the connection,
  so when a connection is `Closed`, none of its queries has a task, a
  lease or a request in flight. Dropping the handle alone would cancel
  but not wait, and shutdown's bound counts connection futures.
- **A cancel or stats reply is written when it is processed**, in the
  order of the requests, so its place among a query's events is the
  order the driver saw them.

### Backpressure

The writer channel is a bounded `tokio::sync::mpsc` of `Reply`, with
capacity `WRITER_CAPACITY` = 64. A send that finds the channel full
waits (`Connection::send`, above).

**The slow-reader rule measures no progress while a send waits.**
Progress is the writer finishing a line. A send that finds the channel
full notes when it started waiting; its deadline is
`max(last_progress, wait_start) + SLOW_READER_GRACE`, with
`SLOW_READER_GRACE` = 10 s, recomputed each time the writer makes
progress. So only time spent waiting counts: a writer that sat idle
for a minute with nothing to write does not leave the next send's
deadline already past. When the deadline passes, `cancel_live(slow_reader)`
cancels the connection's live queries and the send goes on waiting.
Nothing is dropped: the client gets every event the queries sent before
the cancel took effect, then their statuses, `cancelled` with cause
`slow_reader`. The second deadline is
`max(last_progress, first_expiry) + SLOW_READER_GRACE` by the same
rule; when it passes, the connection is closed (`Closing`). A send that
has seen the shutdown notice runs neither deadline. A reader that is
slow but keeps reading is never cancelled: each line it takes is
progress, and moves the deadline. The rule catches a reader that has
stopped.

Why neither of the two obvious choices:

- **Blocking alone does not bound memory, and can't stall the listing.**
  `MatchSender` sends into an unbounded channel, synchronously, under
  `RunControl`'s lock (so no match slips past a stopping error;
  *Invariants*), so the matcher can't await a full channel. A driver
  blocked on the writer stops reading the handle, and the matcher's
  batches pile up in the unbounded channel instead. Making that channel
  bounded would mean an async send under a lock, or sends outside it
  and the race the lock closes; it would also stall tasks that hold
  leases, which the drain wait assumes drop quickly.
- **Dropping the connection on a full channel** would cut off the main
  path: a Hit replays stored pages from memory in a tight loop, faster
  than any socket drains, so a large cache hit fills 64 slots at once.
  A grace that only a reader that has stopped reading can exceed keeps
  hits intact.

**What it bounds, and what it doesn't.** Per connection, memory is at
most the writer's `WRITER_CAPACITY` replies (each at most one page of
matches) plus the current query's undelivered results, which sit in the
session's unbounded match channel. Nothing caps that second part below
the query's whole match set. A Hit puts its whole answer into that
channel at once, whatever the reader does, so for a cache hit it is the
same order of size as what the cache already holds for that answer; a
live listing adds to it as fast as S3 answers, until the query ends or
a stopped reader trips the grace. Rejected: a cap on that backlog. A Hit
enqueues everything at once, so a cap would cancel large cache hits for
readers that are keeping up. A real bound would need a paced replay
through a bounded session channel, out of scope for a harness.

The values would not change at half or double: 64 events is enough
slack for a hit to stream while the writer drains; 10 s is far beyond
any pause of a client that is reading, and short enough that a client
that stopped reading stops costing requests soon. Measured: nothing.
Both are constants beside the driver, and REQUIREMENTS.md's *Daemon
back-pressure* entry records them.

### Shutdown

**SIGINT or SIGTERM starts a clean shutdown.** There is no shutdown op:
any client could stop a daemon other clients use, and a harness test
can send a signal (`kill -TERM <pid>`).

1. The daemon stops accepting: it drops the listener and removes the
   socket path (if still its own, above), so no new client connects to
   a daemon that is going away.
2. It sends every connection the shutdown notice (one
   `tokio_util::sync::CancellationToken` that each driver selects on;
   it cancels no run, it is a notice). Each connection goes to
   `ShuttingDown`: its live query is cancelled with cause `shutdown`,
   its events and status are written, then `shutdown`, then EOF.
   A connection parked in `Connection::send` sees the notice too:
   `send` selects on it, cancels with cause `shutdown`, and keeps
   waiting.
3. The daemon waits for every connection future, bounded by
   `SHUTDOWN_BOUND` = 5 s. Clients that read finish in milliseconds; the
   bound exists for a client that has stopped reading, whose writer
   would otherwise block shutdown forever (its queries are already
   cancelled, so it costs no requests while it waits). `ShuttingDown`
   applies no slow-reader grace, and the grace (10 s) is longer than the
   bound anyway, so the bound is what ends a stuck connection here. When
   it expires the daemon drops the remaining connection futures; their
   queries were cancelled when the notice arrived.
4. If every connection closed, the daemon exits 0: **a clean exit**. If
   the bound expired, it says how many connections were still open and
   exits 1. A second SIGINT or SIGTERM during the wait ends it at once,
   exit 1.

On a clean exit every query was cancelled and `finish`ed by its
connection, so no task of any query is left; `main`'s runtime shutdown
has nothing to cut short. The socket path is unlinked under the lock
(*The socket*), and the lock is released when the process exits.

### Stats

`Cache::stats() -> CacheStats` is the one source of the cache's counts.
It is computed under the records lock by a `Records` method beside
`regions()`, so the counts are one consistent snapshot, and no consumer
re-derives them from `regions()`. The daemon's `stats` op and the TUI's
status line both call it. `CacheStats` is a dedicated type, mapped field by field to the wire:

| Wire field | Meaning |
| --- | --- |
| `mode` | `caching` or `pass_through` |
| `pass_through_reason` | `directory_bucket` or `order_violation` when `mode` is `pass_through`, else `null` |
| `listings` | `{"open", "stopped", "exhausted"}`: listing records by state |
| `heads` | head records |
| `pages` | stored pages, over all listing records |
| `objects`, `prefixes` | stored entries, over all listing records. An object in two records (a delimited and a recursive listing that share it) counts twice: this counts what is stored, not distinct keys. |
| `oldest_listed_at`, `newest_listed_at` | over every stored page and head; `null` when there are none |
| `bytes` | `stored_bytes`: over every stored entry of every page and head, the entry's inline size plus the bytes of the strings it owns. A lower bound on the heap the cache holds: allocator, `Arc` and map overhead are left out. |

The stats describe the shared cache, so every connection sees the same
counts.

### Invariants

| Invariant | Enforced by |
| --- | --- |
| Only `wire::Reply` reaches the socket, and no session, cache or SDK type is serialized | type: the writer's channel carries `Reply`, and the writer is the only code that writes to the socket. Serde derives in the daemon are on `wire` types only. Each map destructures its source without `..` and matches without `_`. Golden tests: one per `Reply` kind, per `TerminalStatus` and `Failure` variant, per `Lost` variant |
| A query's `status` is written at most once. It is written exactly once unless the connection reaches `Closing` first (client gone, write failed, or a stopped reader's second expiry) or `SHUTDOWN_BOUND` expires before it is sent | type: `QueryHandle::finish(self)`; the driver writes a status only from `finish`'s result, on every path but `Closing`. A test per lifecycle row that ends a query |
| Two queries' events never interleave on a connection, and a superseded query's status precedes the next query's first event | the driver holds one current query and finishes the superseded one before it reads the new one; the `Streaming` × `query` row's test, over a fake that parks the old query mid-listing |
| When a connection future returns, none of its queries has a task left | the driver `finish`es every query on every path to `Closed`; a test that drops the client mid-listing over a parked fake page and asserts the connection future returns, the fake records no further page, and a query from another session over the same prefix Resumes (the lease is free) rather than meeting `LeaseHeld` |
| A reader that stops reading stops costing requests, and then loses its connection; per connection, memory is at most `WRITER_CAPACITY` replies plus the current query's undelivered results (nothing caps the second) | `Connection::send`'s no-progress grace, with deadline `max(last_progress, wait_start) + SLOW_READER_GRACE`, so only time spent waiting counts. Paused-clock tests: a connection idle for 30 s that then gets a Hit of more than `WRITER_CAPACITY` pages, read by a client that keeps reading, ends `completed` (the false-expiry case); a reader that stops reading entirely gets its queries cancelled once `SLOW_READER_GRACE` passes with no line written, and, reading afterwards, gets every sent event once and the status `cancelled`, cause `slow_reader`; a reader that never resumes is closed after the second grace; a reader that takes a line every 9 s is never cancelled. In `Superseding`, both queries end `cancelled` with cause `slow_reader` (unless `old` already had `superseded`) |
| A cancel cause is reported only for a `Cancelled` status, and the first cancel's cause wins | `Connection::cancel_live` is the only writer of a cause and sets it only when none is set; the map reads it only in the `Cancelled` arm. Tests: supersede then client cancel reports `superseded`; a cancel of an ended query leaves its status unchanged |
| A malformed line is answered and never ends the connection | the request table test: one case per error code, each followed by a valid request on the same connection that is answered |
| Only the daemon's own user is served | `daemon::peer_is_owner(peer_uid, daemon_euid)` at accept; a mismatch or unreadable credentials close the connection with no reply. Unit test of the decider (equal uids, different uids), and a test over a real socket that a matching peer is served. The socket's `0600` mode (bind under a temporary name, `chmod`, rename) is a second layer, with a unit test that the bound path has mode `0600` |
| One daemon per socket path, and a live daemon's socket is never removed or replaced | `flock(<path>.lock)` held for the daemon's life, opened with `O_NOFOLLOW` and refused unless owned by the daemon's euid, taken without waiting; probe, stale removal, rename and the exit unlink all run under it. Unit tests: a second daemon on a locked path exits 1 and leaves the first's socket in place; a live socket without the lock is refused; a stale socket is replaced; a regular file is refused and left in place; the exit unlink leaves a path that no longer names its socket; a symlinked lock path and a lock file owned by another uid each make the daemon exit 1 naming the path |
| A malformed line never ends the connection | `LineFramer` yields `TooLong` rather than an error and never fails on content; `parse_request` checks UTF-8. Covered by the request table test above (over-long line, invalid UTF-8, each followed by an answered request) |
| A send never ignores the shutdown notice or the slow-reader grace | type: `Connection` is the only holder of the channel's `Sender`, and `send` selects on capacity, the grace and the notice. Paused-clock tests: a send parked on a full channel when the notice arrives cancels with cause `shutdown`; `SHUTDOWN_BOUND` then ends the daemon's wait |
| The cache's counts have one source | `Cache::stats()`; `CacheStats` is built only by `Records`. A unit test over a fake checks the counts after one listing of known shape |
| Every daemon query is configured exactly as `ls` would configure it | `GlobalOpts::glob_options()` and `GlobOptions::matcher`, each the one place; `main`'s `ls`/`dl` and `Session::query_glob` both call `matcher`. Visibility: the matcher's setters are `pub(in crate::glob_matcher)`, so configuring a matcher by hand outside the module doesn't compile |
| A clean exit means every connection closed and every query drained | the shutdown sequence; a unit test with a query parked mid-listing that triggers shutdown and reads `cancelled` (cause `shutdown`), `shutdown`, EOF, then sees the server future return; a paused-clock test whose client never reads sees the bound expire and the server report the open connection |
| No task is spawned by the daemon outside a session | the spawn lint, with no exception for the daemon |

### Deciders

| Rule | Decider | Consumers |
| --- | --- | --- |
| Where a request line ends, and whether it is too long (`request_too_long`) | `daemon::LineFramer` | the driver |
| What a line is (a request, or which other error, UTF-8 included) | `wire::parse_request` | the driver |
| What crosses the wire for each session and cache type | the `From` maps in `daemon::wire` | the driver |
| What the connection does with each input in each state | the driver loop, one `match` over (state, input) with no `_` arm | — |
| Which queries a new query cancels | `Session::supersede` under `CancelPrevious` (unchanged) | the driver, through `query_glob` |
| Why a daemon query was cancelled | `Connection::cancel_live(cause)`, the only writer of a cause; the first set wins | the driver's `cancel`, supersession and shutdown paths, `send`'s grace and notice; read by the `status` map |
| When a slow reader's queries are cancelled, and when its connection is closed | `Connection::send`, with deadline `max(last_progress, wait_start) + SLOW_READER_GRACE` (and the same rule from the first expiry for the second) | every send of the driver |
| Whether a peer is served | `daemon::peer_is_owner` | the accept loop |
| The cache's counts | `Cache::stats()` | the daemon's `stats`; the TUI's status line |
| A query's matcher settings | `GlobalOpts::glob_options()` (flags to settings), `GlobOptions::matcher` (settings to matcher) | the daemon, `ls`, `dl`, `Session::query_glob` |
| Whether the socket path may be taken | the daemon's bind step under `flock(<path>.lock)` (lock, probe, temporary bind and rename) | — |
| When the daemon exits, and with what status | the shutdown sequence, bounded by `SHUTDOWN_BOUND` | `main` |

### Tests

Each check sits at the lowest layer that can see it.

- **Unit, in `src/daemon/tests.rs`**, over `FakeKeyspace` through a real
  `Cache` and `Session`, driving a connection over `tokio::io::duplex`
  (the driver is generic over `AsyncRead + AsyncWrite`), with a paused
  clock where a bound is involved:
  - the wire maps' golden JSON, one case per variant (above);
  - `parse_request`'s table, one case per error code and id-echo rule;
  - one test per row of the lifecycle table, named for its (state,
    input), with an exhaustiveness guard: the test module lists the
    (state, input) pairs it covers, and a test enumerates every state
    and input (each through an exhaustive `match`) and fails until a new
    one is classified;
  - the socket rules, with a real `UnixListener` in a temp directory.
- **Integration, in `tests/integration/daemon.rs`**, a module of the
  `integration` test binary (not a new `tests/daemon.rs` binary: `mise
  run test-unit` selects `not binary(integration)` to keep the S3
  container out, and the container helpers live in that binary). Two
  tests drive the real binary against the container:

**The acceptance test.** A bucket with `ac/a.txt`, `ac/b.txt` and
`ac/c.log`. The daemon starts with `--socket <short tempdir>/s3.sock
--bucket <bucket>`; the test waits for the socket to accept.

1. `query` `q1` `ac/*.txt`: the events end in exactly one `status`,
   `completed`, and the matches are exactly `ac/a.txt` and `ac/b.txt`.
2. `stats`: the counts equal what `q1` listed. The expected numbers
   come from the glob's plan, which the implementer pins first in a unit
   test over the fake (which questions `ac/*.txt` asks, and so which
   records it leaves). The plan is an `any_key_under` of `ac/` (a
   one-key first page of the recursive listing, which then stops) and
   one delimited listing of `ac/`: `listings.stopped` 1,
   `listings.exhausted` 1, `pages` 2, `objects` 4 (`c.log` was listed,
   not matched).
3. `query` `q2` `ac/*.txt` again: `completed`, the same matches, every
   `served.questions[].mode` is `hit`, and every `listed_at` is one of
   `q1`'s: served from cache, with its listed-at times. `q2` answers
   both questions from the delimited record, so its
   `served.oldest_listed_at` is that listing's `listed_at`. A second
   `stats` is unchanged (a hit writes nothing).
4. `kill -TERM <pid>`: the connection reads `shutdown` then EOF, the
   daemon exits 0, and the socket path is gone.

**Task 005's AC 11: a `StartAfter` resume through `Bucket`.** It needs a
recursive record left `Open(Token(t))`, a resume whose token fails on
its first use (row 16, which turns the record into
`Open(StartAfter(f))`), and then a resume with `StartAfter = f` that
S3 answers.

- Fixture: six objects `resume/k0` … `resume/k5`.
- The daemon runs with `--max-retries=0` (so one fault fails one
  request), `--no-recursive-auto-parallel` (so `resume/**` is one
  recursive listing of `resume/`, which the implementer confirms on the
  fake), `--page-size=2` (decision 5 below), and its endpoint through the
  `FaultProxy`.
- The proxy gains a fault target for ListObjectsV2 requests under a
  prefix that carry a `continuation-token`, failing the first two, and
  a log of every listing request it saw (prefix, delimiter, whether it
  had a token, `start-after`).
- **The fault count of two is load-bearing.** The first failure is
  `q1`'s page-1 request (row 12, which leaves the record `Open(Token)`),
  the second is `q2`'s resumed token request (row 16, the one under
  test). With one, `q2` resumes via the token and succeeds, and row 16
  never runs; with three, `q3`'s own token request for its second live
  page fails, and `q3` doesn't complete. The test asserts the proxy
  injected exactly two.
- `q1` `resume/**`: page 0 (`k0`, `k1`) arrives; the token request for
  page 1 fails. Row 12 keeps the record `Open(Token(t))`. `q1` ends
  `failed` / `incomplete` with one message and matches `k0`, `k1`.
- `q2` `resume/**`: resumes via the token: replays `k0`, `k1`; the
  resumed token request is the lineage's first and fails. Row 16: the
  record becomes `Open(StartAfter(resume/k1))`. `q2` ends `incomplete`;
  its listing question's `mode` is `resume` and `recording` is
  `no_page`.
- `q3` `resume/**`: resumes with `StartAfter = resume/k1`: replays
  `k0`, `k1`, then S3 answers `k2` … `k5`. `q3` ends `completed` with
  each of the six keys exactly once; its question's `mode` is `resume`,
  `recording` `recorded`. The proxy log shows exactly one request with
  `start-after=resume/k1` and no token, after the two failed token
  requests, and no request for `resume/` from the beginning after
  `q1` (whose `any_key_under` probe and first page both start there).
- `q4` `resume/**`: `completed`, every question a `hit`, and the proxy
  log has grown by nothing.

### Decisions

Accepted by the supervisor for the maintainer in task 008's design
review:

1. **One cache shared by every connection**, one session per connection
   with `CancelPrevious` (*Processes, sessions and the cache*). The task
   file said each connection owns its session; this design keeps that
   and shares the cache.
2. **Backpressure**: a full writer channel blocks; 10 s with no writer
   progress cancels the connection's queries (cause `slow_reader`) and
   drops nothing; another 10 s closes the connection; `WRITER_CAPACITY`
   64 replies. The bound is honest, not a hard cap: 64 replies plus the
   current query's undelivered results.
3. **Read EOF means the client is gone**: a half-closed client's query
   is cancelled.
4. **Shutdown by SIGINT/SIGTERM only**, no shutdown op; a 5 s bound;
   exit 0 only when every connection closed in time.
5. **A hidden `--page-size` global flag** (1 to 1000, hidden like
   `--min-prefixes`, unset by default): when set, `Bucket` fills an
   unset `max_keys` with it; when unset, requests carry no `max-keys`
   and S3 uses its own default of 1000. `page_size()` reports the flag,
   or 1000 when it is unset. `Pages` and the fake are
   untouched, so the fake's fault addresses don't move. It lets the
   AC 11 test use six objects instead of more than 1000 uploads per
   test.
6. **The cancel cause on the wire** (`client`, `superseded`,
   `slow_reader`, `shutdown`), which the session does not know.
7. **No limit on connections, and no check that ids are unique.** The
   socket is owner-only, and the ordering rules keep a reused id
   readable.
8. **Unix only**: no `daemon` subcommand on Windows.
9. **The integration tests live in the `integration` binary**, in
   `tests/integration/daemon.rs`, not the task file's `tests/daemon.rs`.
10. **One daemon per path by `flock`, and a peer-uid check at accept**
    (*The socket*).
11. **In `Superseding`, the no-progress grace cancels both queries**:
    the same reader is behind both.

### Diagrams

![Daemon: the connection lifecycle, and a connection's query, supersession, stats and shutdown](docs/diagrams/daemon.svg)

Source: [`docs/diagrams/daemon.d2`](docs/diagrams/daemon.d2).
Render it with `d2 docs/diagrams/daemon.d2 docs/diagrams/daemon.svg`.

## Self-update

`s3glob self-update` (`src/self_update.rs`) replaces the program that runs with
the newest release. The crate `axoupdater` does the work: it reads the receipt
that dist's shell and PowerShell installers leave, asks GitHub's API for the
newest release that isn't a prerelease, and runs that release's
`s3glob-installer.sh` or `.ps1`, told to install where the receipt says. s3glob
downloads that script itself, from the same repository. TLS is what
`platform_tls` has: rustls with aws-lc and the system's verifier.

**What vouches for the program that is installed is TLS to GitHub.** The shell installer
also checks it against a SHA-256 checksum that the script holds, but skips that where
there is no `sha256sum`. The PowerShell installer has no checksum, and relies on TLS alone.

**Only a copy that those installers put there is replaced.** What decides, in order:

| The copy | Known by | What happens |
| --- | --- | --- |
| Homebrew's | `Cellar/s3glob` in its path | refused, with the command to run |
| mise's | `mise/installs` in its path | refused, with the command to run |
| the `.msi`'s | it is in `s3glob` under `%ProgramFiles%` | refused, with the file to get |
| cargo's | `.crates.toml` beside its `bin` has this version | refused, with the command to run |
| an installer's | it is named `s3glob`, in `bin` under the prefix that the receipt names | updated |
| any other | none of these | refused: update it the way it was installed |

- The path is the one without symlinks, so a link to Homebrew's copy is Homebrew's.
- cargo and the installers share a directory, `~/.cargo/bin`, so the receipt
  can't tell their copies apart. An older version in cargo's record is from
  before the installer ran.
- `bin` is where both installers write when they are given a prefix, whatever layout the receipt
  names. axoupdater alone would take a program in the prefix itself too.
- A refusal comes before any request, and changes nothing.
- A program that somebody copies over the installer's own is taken for it.

Every failure exits 1 and leaves the reason on stderr. The directory is tried before the
installer is asked for, so that one without write access is named. The installer's output
is shown only when it fails.

**"Updated" is said only of a program that is there.** Left to download the script itself,
`axoupdater` runs whatever comes back, an error's page too, and takes an exit status of 0 for an update.
So `installer` refuses an HTTP error and an empty file, and `check_installed` runs the
installed program with `--version` and fails if it doesn't run or still says the old version. It reads
nothing else in the answer, so that a later release can say there what it likes.

On Windows a program that runs can't be written over, so axoupdater renames it to
`s3glob.exe.previous.exe` first. It puts it back if the installer fails and deletes it if not.
An update that is cut off between the two leaves no `s3glob.exe`, and nor does an installer that
exits with 0 and installed nothing. The install script puts one there again.

The desktop app is never updated. If `gui::installed` finds it, or it is in
`/Applications`, the command says that it is a separate download.

The tests (`tests/self_update.rs`) run a copy of the program in a home of their own.
`S3GLOB_INSTALLER_GHE_BASE_URL`, which dist's installers read too, sends it to a
loopback port instead of GitHub.

## The shared app core

The TUI and the GUI (`s3glob gui`, on gpui) are two apps over one core.
**The core decides what a query, the history, the marks, the download
sheet, the limit control and the questions `q` and Esc ask do.** An app
turns its toolkit's events into the core's inputs and draws the core's
state. The rules themselves are in *TUI*: its tables are the spec for both
apps, except for the cells, the terminal and the mouse's text selection,
which are the TUI's alone.

**The two apps offer the same features. They needn't look or act the same.** What is shared is
what must be right in both: what is listed and downloaded, how it signs in, and what is asked
before something is lost or sent. How a control works in the window is the toolkit's: use
gpui-component's own, with its own keys and behaviour, before one of ours, and don't bring it
into step with the TUI. No test compares the two apps, and none should.

*TUI § Modules* lists what is where. *In the GUI* is the GUI as it is. What its
later parts need of the core is in *What the GUI adds*, and comes with the part
that calls it, so the core has no public item without a caller.

### Crates

![The crates, and what passes between an app and the core](docs/diagrams/app-core.svg)

Source: [`docs/diagrams/app-core.d2`](docs/diagrams/app-core.d2).

| Package | Holds | May not name |
| --- | --- | --- |
| `s3glob-core`, a library in `crates/s3glob-core` | the engine (matcher, listing, cache, session, bucket, retries, downloads, `stderr_capture`, `progress`), the global options, `connect`, and `app`, the shared app core | ratatui, crossterm, tui-panel-select, gpui: none is in its `Cargo.toml`, so naming one does not compile |
| `s3glob`, the root package and binary | the command line, `ls`, `dl`, the daemon and the TUI | gpui |
| `s3glob-gui`, a binary in `crates/s3glob-gui` | the gpui app | ratatui, crossterm, tui-panel-select |

The only edges between them are from each binary to `s3glob-core`. There
is no edge between the binaries: `s3glob gui` starts the other program.

**The library's crate name is `s3glob`** (`[lib] name = "s3glob"` in the
package `s3glob-core`), as a package's own library usually shares its binary's
name. So the engine's modules keep their paths: `S3GLOB_LOG=s3glob::session=debug`,
the `s3glob::` paths in `clippy.toml` and nextest's `binary(s3glob)` all go on
matching, with no mapping. The app's modules write no log lines. What does
change is the source file named in each log line and panic message,
`crates/s3glob-core/src/session.rs`. The cost is a warning from `cargo doc
--workspace`, whose two `s3glob` pages share a path.

**`tui-input` is the core's, without its default features.** Those are its
terminal backend; without them it depends on `unicode-segmentation` and
`unicode-width` alone, and holds only text, cursor and kill buffer. Cargo
merges features across a build, so another package that asked for the backend
would bring ratatui under the core without touching the core's `Cargo.toml`.
`cargo tree -p s3glob-core` does not show that, since it looks at one package's
features. `Cargo.lock` does: it lists a dependency's optional crates once any
member turns them on. So a test in the core, `no_terminal_crate_is_under_the_core`,
walks `Cargo.lock` from `s3glob-core` and fails on ratatui, crossterm,
tui-panel-select or gpui, from `s3glob` and fails on gpui, and from
`s3glob-gui` and fails on ratatui.

**Why not one library with features.** Cargo compiles a crate once with
the union of its features. A core and a TUI in one crate can both name
ratatui whenever the TUI is on, so the boundary would hold only in a build
nobody runs. A core crate beside one binary with an optional `gui` feature
would hold it, but that binary would link gpui, open a console window on
Windows, and give the musl build a feature it can't have. Three packages is
the least that gives a compiler-checked core and a GUI program of its own.

**A build of the command line never builds gpui.** The workspace's
`default-members` are the root and `s3glob-core`, so plain `cargo build`,
`clippy` and `nextest` leave the GUI out; it has a CI job of its own, `gui`, on
Linux, macOS and Windows, and a mise task, `mise run gui`. `cargo llvm-cov` runs the core's tests too, but silently reports only
the packages it is given, so every coverage command names both.

- `dist` builds `--workspace` by default, gpui and the musl target
  included. `dist-workspace.toml` therefore sets `precise-builds = true`,
  which builds each released package for its own targets.
- The GUI has `dist = true` for Windows alone, with an MSI as its one installer.
  dist can't make an app for macOS or Linux, so `local-artifacts-jobs` runs
  `package-macos.yml` and `package-linux.yml` for those. The release waits for
  both. The core has `publish = false` and no `dist = true`, so dist leaves it out.
- `homebrew-cask.yml` publishes the signed Mac app as the cask `s3glob-gui`, beside dist's
  formula `s3glob` in the same tap. It is one of `post-announce-jobs`, so that it never pushes to the tap
  while this release's formula is.
- `winget.yml`, the other one, submits the two MSIs to winget while they are signed and the variable
  `WINGET_RELEASES` is `on`. Its token can write to every public repository of an account, so only the step that
  opens the pull request has it, and only komac, whose checksum is pinned, gets it.
- `packages.yml` makes the desktop packages without a release, for a pull request with the
  label `build-packages` or by hand. It calls those two and runs `dist build` for Windows, so
  what is tried is made as a release makes it, but never signed for a pull request.
- `cargo install --path .` is unchanged. `cargo install --git <url>` has to
  name a package once there are two with binaries:
  `cargo install --git <url> s3glob`, or `… s3glob s3glob-gui` for both.
- The packages share one version: each says `version.workspace = true`, the root
  too. The core and the GUI have `[package.metadata.release] release = false`,
  and still get the new version. `tag = false` is not enough: the changelog hook
  would run for each of them.

**What holds for the root has to be said for each member.** The lints are in
`[workspace.lints]`, and every package says `lints.workspace = true`; a
package's own `[lints]` reaches no other. `clippy.toml` is found from a member's
directory upwards, so the one file serves all.

**X11 is a feature of the GUI's, off by default.** `s3glob-gui` is built for
Wayland alone unless it is given `--features x11`, which links
`libxkbcommon-x11`, whose development files a desktop often lacks. CI builds
with it, and the AppImage has it. A build without it says so where there is only
an X11 display.

**`s3glob gui [bucket[/glob]] [global flags]`** looks for `s3glob-gui`
beside its own executable, then on `PATH`, where a relative entry is passed
over, and runs it with the same arguments, after one that says who started it
(*Downloading*, *Where To starts*). An argument that is no option can be
`gui` too, so `gui::arguments` finds the subcommand by parsing. That program's
command line is `options::GuiOpts`, in the core, so that the test of `arguments`
parses its result with it. It takes an option given twice, since `s3glob` takes
one before `gui` and again after it; the last one counts, but `-v` and `-q` add
up. On Unix `s3glob` becomes that program; on Windows it waits, and exits with
its status. When there is none it prints this and exits 1:

```text
s3glob gui needs the program s3glob-gui, which is not installed.
Install it beside s3glob, or on your PATH, from
  https://github.com/quodlibetor/s3glob/releases/latest
or with
  cargo install --git https://github.com/quodlibetor/s3glob s3glob-gui --locked
```

A package that holds both programs side by side makes `s3glob gui` work
from one install. A double-clicked app starts `s3glob-gui` directly, which
on Windows is built for the windows subsystem, so no console opens.

**The global options are one type.** `GlobalOpts`, a clap `Args`, is in
the core with `glob_options`, `error_policy` and `connect`. Both programs
flatten it into their command line, and give it to `connect` with the split
argument, the log's path and a `Retrier`. What comes back, a `Connected`, is the
one way to a `driver::Config`, and so to a `Driver`: a program can't put one
bucket's listings beside another's client or glob. *The start screen* connects
with the same options while the app runs.

### Inputs and outputs

`app::Driver` keeps its two halves. Something produces an `Input`;
`Driver::apply` is the one decider for what it does.

```text
Input = Key { key: Key, held: Held, selected }     a key press
      | Paste(String)                              text pasted, for the box that has the keys
      | Press(PressOn)                             the left button went down: on the answers, or elsewhere
      | Click(Target)                              a control or a row was clicked
      | Wheel { pane, wheel }                      the window moves by items, the selection stays
      | ScrolledTo { pane, first, whole }          the app has moved the window to start at an item,
                                                   and shows so many whole
      | Viewport { results, history, count_line }  how many rows the panes hold, and whether
                                                   "… and N more" takes one of them
      | Close                                      the person closes the app's window
      | Other                                      an app event with no meaning here
      | AnswerDue | Deadline | Finished | Past | Looked | Progress | Query | StreamEnded | Tick
Held     = No | Yes | Unknown                     the first press, a repeat, or the app can't tell
Selected = Nothing | InPane
Target   = Pattern | Limit | Download | Row(RowRef) | Mark(RowRef) | Answer(AnswerRef) | Look | CloseLook | ReadOn | DownloadLooked
Flow     = Continue | Quit | Scroll(Move)                 the last is a preview's text, which the app moves
Key      = { code: KeyCode, modifiers: Modifiers }
```

An app sends `Press` before the press's `Click`: `Press(Elsewhere)` is what withdraws a
question and a refusal's words. A history entry has no mark, so `Mark` on
one is `Row`.

**The input is a key, not an intent.** What a key means depends on the
focus, the text's cursor, the rows, whether the wheel has left the selected row
off screen, the open sheet or preview and the question asked.
An app that sent intents would have to work that out, which is the copy this
design is for avoiding. So `handle_key`, `handle_sheet_key`,
`line_edit::request` and the hints stay in the core, over the core's own
`Key`. The one thing an app decides is which native event is which `Key`:
one total function (`tui::keys::key`, and the GUI's), with no focus or state
among its arguments.

- `KeyCode` has the keys the tables name, `Char(char)`, and `Other` for the
  rest. `Modifiers` has Shift, Ctrl, Alt, Super, Meta and Hyper, since the
  line edits match modifiers exactly.
- A key release is no `Key`. The TUI's function drops the repeats that a
  terminal marks too, and *A key acts once* is its rule. But most terminals send a
  repeat as a press, so each of its keys is `Held::Unknown`. The GUI sends a repeat as
  `Held::Yes` and a press as `Held::No`, but for X11, where gpui marks no repeat and
  each key is `Unknown`.
- `Selected::InPane` says that the app holds a selection of a pane's text (in the
  TUI, a `Selection`), a press or a drag still in progress included, which Esc
  takes away first (E2). The app owns that selection, and drops it itself.
- `Press(Elsewhere)` ends a question and a refusal's words, wherever the left button went down
  (*The mouse*). The other buttons send nothing.
- `Click`, `Wheel`, `ScrolledTo` and `Press` do nothing while the sheet or a preview is open, but
  on what is in it (To in the sheet, Close, the offers and the text or list in a preview), and on a question's answers
  (*Questions, and what answers them*). `App::takes_mouse()` is that rule: `apply` asks it, and so does an app before it
  starts a selection of its own, as the TUI must (M19).
- **A row is named by a `RowRef`**, which `App` hands out with each row and an
  app can't make: the query's id and an index, the shown marked list's id and an
  index, a history entry's id, or the Marked entry. An index alone could mark a
  file that has taken the row's place. `apply` ignores a `RowRef` that names
  nothing now. Each showing of the marked list gets a new id, since its files are
  fixed while it is shown and differ the next time. These ids count from 0 in each
  `Driver`, and no click reaches a later `Driver` than the one that was drawn (*Back from an
  open bucket*). The TUI
  turns a line into a `RowRef` when the button is released, after
  `Selection::check` has dropped a click whose line changed, so M12 stays its own
  rule.
- `Wheel` is a step that the core takes, and `ScrolledTo` a place where the app's
  own list already is.
- `Scroll::select` follows the clicked row. In the TUI every clicked row is in
  the window, so nothing moves; the GUI's last row can be shown in part.
- `Close` asks what `q` asks, and its answer is `Flow` (*Focus, `d`, `x` and `q`*).
- After every input, `Other` included, `apply` refreshes the history from the
  session, as today.

**The output is `&App`**, read through accessors, and `Flow`. Copying,
the clipboard and an app's errors are not outputs: `Stops`, a terminal that
ended and a failed draw are the TUI's loop's, and so is `Flow::Copy`.

### Geometry

**The core counts in items and never in cells or pixels.** It owns each
pane's `Scroll`: the selected item, the first one shown, and whether the wheel
has left the selection outside the window. So it is the core that knows a row is
off screen (`OffScreen`), and that a key which acts on such a row only shows it
(`KeyOutcome::needs_row`, `Show`).

| What | Owner |
| --- | --- |
| How many whole items a pane holds | the app, told to the core as `Viewport` at the start and on each resize |
| Paging, End, following the selection, arriving rows, how far a wheel moves the window | the core, `Scroll` |
| Which item or control is under a point, the mark column | the app |
| Text selected with the mouse, and copying it | the app |
| Fitting words and keys into a width | the app, through `Fit` (*Words*) |

The TUI keeps `render::layout`, `shown`, `Selection`, `LineView` and the
clipboard, in `tui::Screen`: the `Driver`, the terminal's size and the
selection. `Screen` turns a terminal event into inputs, and does around
`Driver::apply` what `Driver` does today: a press drops the selection, a new
size drops it, and `Selection::check` runs after every input.

### Text boxes

**The core owns the three texts**, pattern, limit and To: text, cursor, selection,
undo and kill buffer, each in a `LineBox` over a private `tui_input::Input` (*TUI §
Line editing*). `line_edit` shows the apps `LineBox`, `Keymap`, `TextAct` and two
questions, `is_edit_key` and `word_at`. Nothing of `tui-input` leaves it, and the apps
don't depend on `tui-input`, so they can't name its types.

`line_edit::request` is one table from `Key` to `Edit`, whose rows say which of the
four keymaps have them. An app names its keymap once, in `Config`. `tui-input` is built
without its terminal backend, whose key map takes crossterm events.
`line_editing_keys_do_what_they_say` pins the terminal's bindings over the product of
keys and modifiers, and the GUI pins the other three through its window's own events.

The driver has one path from there: only a changed text in the pattern arms
the debounce, a whole new text goes through `replace`, and an emptied pattern
clears. `input::leaves_box` is the one decider for which key may leave a box or act
in place of editing it: in a terminal the crossing keys with any modifiers, and
in a window only alone.

#### A paste, and how long a text is

**A paste is one input, `Input::Paste(String)`, of the start screen and of the
driver**: the whole text as the app got it, from the terminal's `Event::Paste` or from
the clipboard. It is text and never a key, so no line end in it is an Enter, no tab a
Tab and no letter a command. It can't open a bucket, agree to an endpoint, answer a
question, start a download or quit. What a terminal sends as keys, though it was pasted,
is not one (below). The core decides the rest:

| Where the keys are | A paste |
| --- | --- |
| a box | takes the selection's place, or goes in at the cursor, as one undo step |
| the limit | the same with its ASCII digits alone |
| To, with the text that it opened with untouched | takes that text's place, as the first character typed does |
| no box, as while a preview is open; or a bucket is being opened | nothing at all: a question stays, and so does what a line says |

- **A box is one line, so every line end of a paste, `\r` and `\n`, is dropped**, inside
  it and at its end. A key that was wrapped over two lines is whole again. Nothing else is
  dropped: a tab stays, drawn with its mark. A paste with nothing left does nothing, and
  the selection stays.
- A question that is up stays unless the text changes. It then goes unanswered, as when a
  character is typed in a box.

**A box takes at most `line_edit::MAX_BYTES`, 4,096 bytes of UTF-8.** S3's keys have at
most 1,024. `LineBox` is the one decider, for a character typed, a paste, a `C-y` and
what an app's own box puts in. The search field in a window's list of profiles is the
toolkit's own and no box of the core's, and has no such limit:

- An edit that would leave a text over the limit, and longer than it was, is refused
  whole: text, cursor, selection and undo stay as they were. `Applied::TooLong` says so,
  and `status::TOO_LONG` is said in both apps until the next key, press or change: in the
  place of the key hints in an open bucket, the sheet open too, and on the start screen's
  line, in the place of a refusal.
- What the program itself puts in has no limit: an argument, a row of the history or of the
  start screen, a picked key, undo and redo. Such a text runs as any other, and can be made
  shorter, but not longer.

**A terminal without bracketed paste sends a paste as keys**, which can't be told from
typing: the Windows console, and what doesn't know mode 2004. There a line end is Enter and
a letter over a list a command, so the rules that a pasted text must not get far as keys
are for it (*Downloading § Keys in the sheet*, `q` while a bucket is being opened).

**A paste that itself holds `ESC[201~`, the sequence that ends one, ends there, and the
rest acts as keys**: a line end is Enter. Most terminals take the sequence out of what they
paste. With one that doesn't, the rest can't be told from typing either, so the same rules
are for it.

### Words

Which thing is said is the core's, as closed enums: `StatusLine`,
`QueryState`, `Why`, `Age`, `NotALimit`, `StartRefusal`, `Refused`,
`SetOf`, `DownloadOutcome`, `RunState`, `Question`, `Hint` and `MatchColumns`.
So is its wording: the maps from those enums to
text are in `status` and `sheet`, and `status::current_hints` says which hints
there are.

**A pane with no rows says why.** `status::instead_of_rows` is the one decider,
over what the results show and the current query's phase. An 80-column terminal
has 38 columns there, which every line fits but two: one names the bucket, and
one is a parse error. Each app wraps those.

| No rows, and | The pane says |
| --- | --- |
| the marked list is shown | "no marked files" |
| nothing is issued | "Type a glob to list s3://bucket/", then "For example: logs/\*\*/\*.gz" |
| the query lists | "Listing: no matches yet" |
| it completed | "No matches" |
| it stopped at the prefix limit | "No matches before the prefix limit", then "Raise it in the box beside Download" while the limit control is shown |
| part of it failed or was lost | "No matches, but part was not listed" |
| it was cancelled | "No matches before the listing stopped" |
| the glob doesn't parse | the parse error, as on the status line, whole |

An earlier query's rows stay, dim, until the next has a match, under a title that
names them. When that query had none there is nothing to name, so the title is
"Results".

**Words that ask to be noticed say so as a `Tone`**: `Plain`, `Question` or
`Alert`. The core gives it with the words, as a `Said`, and an app decides what
it looks like. The GUI has a colour for each, and the TUI draws them alike.

| `Alert` | Decider |
| --- | --- |
| a parse error, on the status line and in the pane | `status::words`, `instead_of_rows` |
| a download that lacks a file, on the status line, in its news and on its entry | `DownloadEnd::failed` |
| the limit control's text refused | `status::limit_words` |

`Question` is for `q`'s and Esc's. The sheet's refusals are an `Err` of
`sheet::plan`, and `Refused` has words of its own, so neither needs a tone.

**Fitting stays one rule over the app's measure.** What a line gives up
first when it is too long (`Part`, `fitted`, `joined`) is a rule, so it is
the core's. It takes the room and a `Fit`:

```text
trait Fit { fn width(&self, text: &str) -> usize; fn symbols(&self, text: &str) -> Vec<String>; }
```

`symbols` is a text as the app draws it, in the units a cut keeps or drops
whole: `fitted` cuts a message between two of them, and only the app's drawing
knows where a grapheme ends. The TUI's `Fit` is `line_view::Columns`: columns,
and `�` for a character no cell would show. `symbols` carries a safety rule,
that text from a key shows every character, so a `Fit` must show a control and
a zero-width character as something visible, at least 1 wide. The GUI's is
`fit::Measure`: pixels in the line's font, and `�` for the same characters.

`copy_words`, `LineView` and `select::runs` are the TUI's, and the "… and N more"
line is each app's own.

### The driver's loop

**`Driver::poll_input(&mut self, cx) -> Poll<Input>` is the one place that
orders the core's own events**: deadline, finishing, past queries, a preview's answer, progress, query, tick,
as *The event loop* gives them. `next_input` is `poll_fn` over it.

The TUI's loop is a biased `select!` over `Stops`, the terminal, then
`next_input`. gpui can't await `next_input`: its driver
lives in an `Entity`, which can't stay borrowed across an await, so its loop
borrows the entity for one poll at a time.

Four things follow from polling and not awaiting:

- **Timers outlive a poll.** `Timer` owns the deadline's `Sleep` and is the
  only thing that knows of a deadline: `arm`, `clear`, `is_set` (what
  `QueryView::typing` asks) and `poll`. `sleep_until`, rebuilt each pass, would
  lose its wake-up when a poll that left it pending returned.
- **`apply` wakes the waker the last poll left.** A key that arms the
  deadline or issues a query changes what there is to wait for, and the
  pending poll was registered on the old one. After a poll that gave an input
  there is nobody to wake: the app polls again until one is pending.
- **A pending poll can wake itself once**, after a query has begun to finish:
  `FuturesUnordered` asks to be polled again whenever it has just polled all it
  holds and none was done. The next poll rests.
- **tokio is entered, not run on.** `query_glob`, a download's start and a new
  timer need a runtime entered, so an app that doesn't run on tokio enters its
  own around `Driver::new` and each `apply`, and never holds the guard across an
  await. The waits themselves, `poll_input`, work on any executor.

**The `Driver` is `Send` and not `Sync`**, and nothing needs either: the TUI
runs it under `block_on`, gpui on its main thread. The core has no lock and
no second thread for app state.

**Ending.** `Driver::close` ends a bucket, for quitting and for going back to the
start screen (*Back from an open bucket*). At once it clears the debounce, closes
the query log and cancels the downloads and the searches, and it returns a future
that owns what it waits for, up to `STOP_WAIT`, so it borrows no `Driver`. It has
a tokio timer in it, so it is polled with a runtime entered. The stop signals are
the core's too, `stop::StopSignals`, since both apps end on them alike (*TUI §
Ending without a key*). The end of the terminal's input and restoring the terminal
are the TUI's.

### The start screen

What `s3glob tui`, `s3glob gui` and a double-clicked app show when they are given no
bucket, and when a person goes back from one: a box to type one in, a button that opens it,
the searches of earlier runs, and in their place, when asked for, the account's buckets.

**With an argument the TUI is as before**: it connects on the normal screen and prints why it
can't. **The GUI opens its argument on this screen**, as if it had been typed and Enter pressed
(`StartConfig::first`). So it is in the box while the window connects, Esc stops that, and what
refuses it leaves it there with the reason. There is one way to connect in a window, with this
screen's three retries and its reasons, and no page that only says an error. An argument with
no bucket in it (`/x`) is one that names nothing. A flag that can't be read, or whose value
can't be used, ends the program with its message before there is a window.

![The start screen's states, and what it hands over](docs/diagrams/start-screen.svg)

Source: [`docs/diagrams/start-screen.d2`](docs/diagrams/start-screen.d2).

#### Who owns it

**`app::start::Start` is the whole screen, in the core**, as `Driver` is of the screen
after it: the box, the list, the attempt to connect, the focus and the words. It has
`poll_input`, `apply` and accessors, and an app drives it as it does a `Driver`.

```text
Start::new(StartConfig { opts, retrier, log, keymap, first }, StartViewport) -> Start
start::Input  = Key { key, held } | Click(start::Target) | Wheel | ScrolledTo
              | Text(StartBox, TextAct) | Paste(String) | Viewport | TerminalLent | Close | Other
              | HelperNext | Answered | Saved | Profiles | Tick     only poll_input makes these
start::Target = Box | Button(Action) | SignIn | Change(Previous | Next) | Row(SavedRef)
              | Options | Field(Field) | Turn(Field, Previous | Next) | Remedy(Remedy)
              | Choose(StartFocus, Choice)     a pick in a window's list
              | Pane(PaneAct) | Bucket(BucketRef)     *The account's buckets*
start::Action = Open | Stop
start::Flow   = Continue | Copy(String) | LendTerminal | Quit | Open(Connected) | Fail(String)
```

`first` is a text to open at once, the GUI's argument; the TUI gives none.

**`Connected` is the only way on to a `Driver`**, as it is with an argument. Its fields
are private, and it holds the bucket that answered, with its `Retrier`, the glob, the
access, the options and the log's path. In a program only
`connect` makes one; in tests `app::testing` does too. The program gives the `Retrier`, and so has its throttling summary
after a failure as well.

- `Connected::into_config` takes the clock and the app's `Keymap`, and gives a
  `driver::Config`, which holds the `Cache` as well; `Driver::new` takes that and the
  viewport. So the glob of one bucket can't meet the
  client or the listings of another.
- `Config`'s fields and its constructor are private to the core. Beside `Connected`, only
  a builder in `app::testing` makes one, which the programs aren't built with.
- **An app has one `Driver` at a time.** The screen ends when it hands over, and the way back
  makes another (*Back from an open bucket*). A row of the start screen is a
  `SavedRef`, another type, so neither screen takes the other's.
- An app holds one or the other: the GUI by its `shell::State`, and the TUI
  runs a loop over `Start` and then the `Driver`'s, round and round, inside one `TerminalGuard`,
  with one `Stops`. The terminal is entered once, but for a helper program that it is lent to.

#### States

The screen is **Choosing**, with or without a line that says why the last attempt was
refused, or **Connecting**. Once a bucket is open the screen is gone.

| Event | Choosing | Connecting |
| --- | --- | --- |
| Enter in the box, on the button, on the sign-in control or in a field; a click on Open | S1: opens what is typed: `options::split_pattern` splits it. No bucket in it: the line says so. Else Connecting | nothing |
| Enter on a row, a click on one | S2: the box takes the row's text, and the control and the fields its sign-in and settings, or, for what the log doesn't say, by *The options*' rules. Then Connecting | nothing |
| the box's text changes, typed or pasted | S3: the line goes | nothing: the box only shows |
| an edit would make the text of a box too long (*A paste, and how long a text is*) | S3: the line says that, until the next key or click | nothing |
| `e` on a row | S4: as S2, but the keys go to the box and nothing connects. The line goes | nothing |
| the sign-in control changes | S5: the line goes | nothing |
| Tab, the arrows and the other moving keys; a click on the box or the control | S6: *The keys and the mouse* | nothing |
| the bucket answers | — | S7: `Flow::Open` |
| it is refused; or the attempt's receiver closes, as after a panic, which is `Other` | — | S8: Choosing, the line says why, the box has the keys. The text and the sign-in stay |
| Esc; a click on Stop | S9: Esc goes from the list, the control or the button to the box; in the box it does nothing. A click on Stop does nothing | S10: stops the attempt. Choosing, with no line; the focus is where it was |
| `q` | S11: quits, status 0; in the box it is a letter | the same, but in the box it does nothing |
| Ctrl-C | S12: the TUI quits. In a window it copies, or does nothing | the same |
| closing the window | S13: quits, 0. Nothing is asked: no download can run | the same |
| the first SIGINT, SIGTERM or SIGHUP; the terminal's input ends | S14: ends as it does with a `Driver`: the terminal restored, status 1 | the same |
| the platform ends the app | S15: at once: nothing is half done | the same |
| the saved searches are read | S16: the list appears. No focus, text or line changes | the same |
| the profiles are read | S17: they join the choices, but not under `--no-sign-request`. The present one stays, a profile that a row brought and that isn't among them too | the same |
| the wheel, a resize, a tick | S18: scrolls the list, lays out, counts the seconds. No state, focus or text changes | the same |
| the attempt comes to a `credential_process`; the terminal is lent | — | S19: *A helper that may ask something*. No text, focus or sign-in changes |

- **A click on Open is Enter in the box, and a click on Stop is Esc.** `Start::apply` does
  the one by S1's function, with the keys gone to the box first, and the other by S10's. So
  the focus after a click is what it is after the key: the box, whatever had the keys before
  Open; and where it was, after Stop. *The button* has the clicks that do nothing.
- The pane of the searches can have the account's buckets instead: S24 to S31, in *The account's
  buckets*. Asking for them is an attempt too, so what is said here of Connecting holds for it.
- **An attempt belongs to its state.** `Connecting` holds the attempt's `RunControl`
  and the receiver of its answer, and leaving the state cancels the one and drops the
  other. So a late answer has nowhere to go, and no id has to be compared. S1, S2,
  S24 and S28 exist only in Choosing, so one attempt never overtakes another: Esc, then Enter.
- Cancelling drops the request at its next await. A file being read is read to its end,
  and a helper program of `credential_process` that has begun runs to its end; nobody
  reads either.
- The attempt is a task of `spawn_until_cancelled`, since reading credentials and making
  the TLS client can block.
- **Enter never stops.** While it connects Enter does nothing, on the button too: a terminal
  can't tell a held Enter, which would stop what it had opened, and open it again. Esc is the
  key for it, from every focus.
- **A held Enter starts one attempt.** `Held::Yes` does nothing for Enter here, or a
  refusal would be tried again at the keyboard's repeat rate. In a terminal, which
  mostly can't tell, that does happen, and stops with the key.
- **A key that is held when the window's screen becomes another does nothing there**
  (`page::route`, by `Wires::pressed`): its repeats act once a key has been pressed on what is shown, be that the
  screen after a refusal or an open bucket. Enter would run that bucket's search again at the
  keyboard's repeat rate, and a letter would clear the refusal unread. A terminal can't tell, and nor can gpui under
  X11, where they act.
- Keys typed while it connects are dropped, and not kept for the next screen, where
  they would be commands. **`q` is dropped too when Enter was pressed in the box**: from a
  terminal that sends a paste as keys, `logs`, a line end and `my-queue` would connect and quit.
- In the GUI the box's `Content` then has `types` and `has_keys` false, or an input method
  would compose into a box that drops the text.
- Quitting waits for nothing: no download, and no log to write.

#### What it looks like

Choosing, just started:

```text
┏ Bucket, or bucket/glob ━━━━━━━━━━━━ Help: F1 ┓┌──────┐┌ Sign in with ────────┐
┃▏                                             ┃│ Open ││◂     AWS default    ▸│
┗━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━┛└──────┘└──────────────────────┘
  ▸ Options  endpoint, region, delimiter
┌ Recent searches · 6 ─────────────────────────────────── List buckets: Ctrl-L ┐
│  slow/a/*                  2 matches · ran 1m ago · at http://127.0.0.1:19000│
│  logs/2026-*/*.gz                                     42 matches · ran 3m ago│
│  noaa-goes16/ABI-L1b-RadC/2026/001…  24 matches · ran 2h ago · no credentials│
│  logs/2025-12-*/api/**/error-*.json.gz              1204 matches · ran 5h ago│
│  team-data/exports/**     87 matches · incomplete · ran 1d ago · profile work│
│  scratch/tmp/*                  3 matches · ran 2d ago · at http://minio:9000│
│                                                                              │
│                                                                              │
│                                                                              │
│                                                                              │
│                                                                              │
│                                                                              │
│                                                                              │
└──────────────────────────────────────────────────────────────────────────────┘
┌ s3glob ──────────────────────────────────────────────────────────────────────┐
│                                                                              │
│                                                                              │
│Enter: open what you type · ↓: recent · Tab: sign in · Ctrl-C quit            │
└──────────────────────────────────────────────────────────────────────────────┘
```

The same screen in its other states, without the empty rows.

Choosing, with a profile chosen and then Down, Down:

```text
┌ Bucket, or bucket/glob ───────────── Help: ? ┐┌──────┐┌ Sign in with ────────┐
│nosuch/a                                      ││ Open ││◂ company-…nistrator ▸│
└──────────────────────────────────────────────┘└──────┘└──────────────────────┘
  ▸ Options  endpoint, region, delimiter
┏ Recent searches · 6 ━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━ List buckets: Ctrl-L ┓
┃  slow/a/*                  2 matches · ran 1m ago · at http://127.0.0.1:19000┃
┃  logs/2026-*/*.gz                                     42 matches · ran 3m ago┃
┃> noaa-goes16/ABI-L1b-RadC/2026/001…  24 matches · ran 2h ago · no credentials┃
┃  logs/2025-12-*/api/**/error-*.json.gz              1204 matches · ran 5h ago┃
┃  team-data/exports/**     87 matches · incomplete · ran 1d ago · profile work┃
┃  scratch/tmp/*                  3 matches · ran 2d ago · at http://minio:9000┃
┗━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━┛
┌ s3glob ──────────────────────────────────────────────────────────────────────┐
│                                                                              │
│                                                                              │
│↑↓ j k: move · Enter or click: open this search · e: edit · Esc: back · q quit│
└──────────────────────────────────────────────────────────────────────────────┘
```

Connecting, from the first of them:

```text
┌ Bucket, or bucket/glob ──────────────────────┐┌──────┐┌ Sign in with ────────┐
│slow/a/*                                      ││ Stop ││◂     AWS default    ▸│
└──────────────────────────────────────────────┘└──────┘└──────────────────────┘
  ▸ Options  endpoint, region, delimiter
┌ Recent searches · 6 ─────────────────────────────────── List buckets: Ctrl-L ┐
│> slow/a/*                  2 matches · ran 1m ago · at http://127.0.0.1:19000│
│  logs/2026-*/*.gz                                     42 matches · ran 3m ago│
│  noaa-goes16/ABI-L1b-RadC/2026/001…  24 matches · ran 2h ago · no credentials│
│  logs/2025-12-*/api/**/error-*.json.gz              1204 matches · ran 5h ago│
│  team-data/exports/**     87 matches · incomplete · ran 1d ago · profile work│
│  scratch/tmp/*                  3 matches · ran 2d ago · at http://minio:9000│
└──────────────────────────────────────────────────────────────────────────────┘
┌ s3glob ──────────────────────────────────────────────────────────────────────┐
│Connecting to s3://slow… 3s                                                   │
│                                                                              │
│Esc: stop · q quit                                                            │
└──────────────────────────────────────────────────────────────────────────────┘
```

Refused, with what was typed kept:

```text
┏ Bucket, or bucket/glob ━━━━━━━━━━━━ Help: F1 ┓┌──────┐┌ Sign in with ────────┐
┃nosuch/a▏                                     ┃│ Open ││◂     AWS default    ▸│
┗━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━┛└──────┘└──────────────────────┘
  ▸ Options  endpoint, region, delimiter
┌ Recent searches · 6 ─────────────────────────────────── List buckets: Ctrl-L ┐
│  slow/a/*                  2 matches · ran 1m ago · at http://127.0.0.1:19000│
│  logs/2026-*/*.gz                                     42 matches · ran 3m ago│
│  noaa-goes16/ABI-L1b-RadC/2026/001…  24 matches · ran 2h ago · no credentials│
│  logs/2025-12-*/api/**/error-*.json.gz              1204 matches · ran 5h ago│
│  team-data/exports/**     87 matches · incomplete · ran 1d ago · profile work│
│  scratch/tmp/*                  3 matches · ran 2d ago · at http://minio:9000│
└──────────────────────────────────────────────────────────────────────────────┘
┌ s3glob ──────────────────────────────────────────────────────────────────────┐
│There is no bucket named “nosuch”                                             │
│Correct the name, then press Enter                                            │
│Enter: open what you type · ↓: recent · Tab: sign in · Ctrl-C quit            │
└──────────────────────────────────────────────────────────────────────────────┘
```

With `--no-history`, no searches, and with `--no-sign-request` too no pane:

```text
┏ Bucket, or bucket/glob ━━━━━━━━━━━━ Help: F1 ┓┌──────┐┌ Sign in with ────────┐
┃▏                                             ┃│ Open ││◂     AWS default    ▸│
┗━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━┛└──────┘└──────────────────────┘
  ▸ Options  endpoint, region, delimiter
┌ Buckets ─────────────────────────────────────────────── List buckets: Ctrl-L ┐
│Ctrl-L lists the buckets of this account                                      │
└──────────────────────────────────────────────────────────────────────────────┘
┌ s3glob ──────────────────────────────────────────────────────────────────────┐
│                                                                              │
│                                                                              │
│Enter: open what you type · Tab: sign in · Ctrl-C quit                        │
└──────────────────────────────────────────────────────────────────────────────┘
```

In a window, in the system's fonts and the theme's colours, with the box, the button and the
control as high as the pattern box and the Download button:

The frame of the list has its title in it, as every pane of a window has.

```text
╭───────────────────────────────────── s3glob ─────────────────────────── – □ ✕ ─╮
│ ╔══════════════════════════════════════════════╗ ╭──────╮ ╭──────────────────╮ │
│ ║ bucket, or bucket/glob                       ║ │ Open │ │ AWS default    ⌄ │ │   choosing: the words
│ ╚══════════════════════════════════════════════╝ ╰──────╯ ╰──────────────────╯ │   in the box are dim
│ › Options   endpoint, region, delimiter                                        │   *The options*
│ Recent searches · 5                                           [ List buckets ] │
│ ╭────────────────────────────────────────────────────────────────────────────╮ │
│ │ logs/2026-*/*.gz                                  42 matches · ran 3m ago  ▐ │
│ │ noaa-goes16/ABI-L1b-RadC/…    24 matches · ran 2h ago · no credentials     ▐ │
│ │ team-data/exports/**     87 matches · incomplete · ran 1d ago · profile work │
│ │                                                                            │ │
│ ╰────────────────────────────────────────────────────────────────────────────╯ │
│ Enter: open what you type · ↓: recent · click: open one · Tab: sign in         │
╰────────────────────────────────────────────────────────────────────────────────╯

connecting   the box, the control and the options are dim, and take no keys; the button
             isn't dim, and says Stop
             Connecting to s3://logs… 4s
             Esc: stop · q quit                    from the box, only Esc: stop
refused      No AWS credentials were found                              in the alert colour
             Choose a profile, or “no credentials” for a public bucket (Tab, then ←→)
             Enter: try again · ↓: recent · Tab: sign in
no history   no searches: the pane is for the buckets (*The account's buckets*)
open         the bucket's own screen, in the same window
```

The hint names what Enter does, and says "try again" only after a refusal that the same
text can get past, once something outside s3glob has changed. While it connects from the
box, it is "Esc: stop · Ctrl-C quit" in the TUI. A row is drawn selected only while the list has the keys, or had them
when Enter was pressed. The three lines at the foot keep their place when they are empty,
so nothing moves. The seconds show from the third on, on the screen's one-second tick.
On a low terminal the TUI drops the empty lines, once the list is down to five rows, and
then those; a
glob is cut before the words beside it, until it has 20 columns. In the TUI the control's hint is
"←→: change · Enter: open what you type · ↓: recent · Esc: back · q quit", and on a list
whose selected row is off screen "↑↓ j k: move · Enter e: show selected row · Esc: back · q quit".

On the button the hint is "Enter: open what you type · ↓: recent · Esc: back · q quit". The
box's and the control's don't name the button, which says itself what a click does; while it
connects the hint is "Esc: stop", since that is the key for it.

**The button has the width of the wider of its two words** (`status::action_words`), and so
the same for both: 8 columns, or 64 pixels. Nothing moves as Open becomes Stop. **The box gives
up the room.** At 80 columns it keeps 48, and some 380 pixels in a window of 800, the narrowest
that the window asks to be. In a smaller one the box has what is left, as the pattern box does
on the next screen. The button has a frame, as Download has, and no outline of its own.

**Three things are said otherwise in a window**, by `Start::has_terminal`. The box's hints add
"click: open one" after "↓: recent", unless Tab leads to what helps with a refusal; in the TUI
the line would be 83 columns long. On a control with choices they have "↓ or Enter: open the
list" (*The lists in a window*), and on an option "q quit" too, for which 80 columns have no
room. And a helper is one "which may open a window or a browser page", since it can ask nowhere else.

**The label stands before the control**, as the TUI has it in the title. It keeps its
width, and the name is cut, at its end.

**In a window a row is outlined while the mouse is on it**,
since a click on it does something at once. That is no selection: the mouse and the wheel move
none, here as everywhere. While a bucket is being opened nothing is outlined, and a cover over
the box and one over the control keep the box's menu shut. Stop has none. The wheel still
scrolls.

`status::row_words` cuts a row by two measures, since a window has the search in its fixed
font and the words beside it in the proportional one. 20 characters, and not 20 of whatever
the app counts in, are the search's.

#### The box

It is a `LineBox`, with the keymap, selection, undo, clipboard, mouse and input method
of every other box, and nothing of its own. In the GUI it is a `text_box::TextBox`, whose
`Out` becomes `start::Input::Text`. It shows no `s3://` before the text, since a person
may type one.

| Text, at Enter | What happens |
| --- | --- |
| what the argument takes: `b`, `b/`, `b/glob`, `s3://b/glob` | what that argument does: a glob runs at once, and a bare bucket opens an empty pattern box |
| empty; `s3://`; `/x` | "Type a bucket, or a bucket and a glob: my-bucket/logs/*.gz". Nothing is sent |
| a name no bucket can have (`My Bucket`), a link, an ARN, a glob for the bucket (`log*/x`) | the SDK or S3 is asked, and refuses it. s3glob has no rule for names, since other stores have theirs |
| a glob that doesn't parse | the bucket opens, and the pattern box says why, as with the argument |

A space at either end counts, as in an argument: a key can end in one.

#### The button

It says what it does: Open while Choosing, Stop while Connecting (`Start::action`). It adds
no rule for opening or stopping, only a place to click, without which the mouse alone can
neither open what is typed nor stop an attempt.

**It never looks off.** With an empty box a press does what Enter does there: the line says
what to type, and the box has the keys. The Download button does so with an empty pattern too.
A button that is off would say neither, and would need `split_pattern` at every frame.

**A click names the action that was drawn**, `Button(Open)` or `Button(Stop)`, and `apply`
drops one that isn't the present action. In a window the two are elements with ids of their
own. So a press on one and a release on the other is no click, as with a row (M12). In a
terminal a press on the button is the click, as on the Download button.

**A click on the button does nothing until its action has stood for `DOUBLE_CLICK`** (500 ms,
the time that a question waits for its answer from the close button). The core knows when it
last changed: `apply` compares `is_connecting` before and after each input, and
`tokio::time::Instant` is the clock, as for the seconds. This one rule covers every way that
a click can come to mean the other thing. Until an input has changed the action there is nothing
to wait for: a click on a screen just made acts, on Stop too when it opened its argument.

| Click | Without the rule |
| --- | --- |
| the second of a double click on Open | stops what the first began |
| the second of a double click on Stop | begins it again |
| one meant for Stop, as the refusal arrives | tries again what was refused |

Esc and Enter always act. An empty box changes no action, so there a second click says the same
again. Of the rest of the screen only the list's pane comes to mean another thing under a
pointer. Its label waits as the button does, and the label and the rows wait once the pane has
other rows than before (*The account's buckets*). A row waits for no change of the button's
action, so one that is clicked just after a refusal opens.

**A click that lands as the bucket opens starts nothing on the next screen.** The button is
drawn to the left of the control, so that what comes to lie there starts nothing: in a terminal
the pattern box, or the limit control if the first listing has already stopped; in a window
those or the label above them. It is never the Download button, which opens its sheet.

- In a terminal a press there focuses the pattern box, which has the keys already, or the limit
  control. A release alone does nothing.
- In a window a first press is a press on what is shown: at most it puts the cursor in the
  pattern.

**In a window a double click ends with what it began on.** The core's 500 ms run from the first
release, and a person may hold the second press for longer, or have set the system to a longer
interval. And on the next screen a second press selects the word under it, which the next letter
would replace. So a page drops a left press whose `click_count` is over 1 until it has seen a
first press since it became what it is (`Wires`): when it is made, and when `is_connecting`
changes, as for a held key. Presses have a flag of their own: a key pressed doesn't let a second
press through, nor a press a key's repeat. The press is dropped before anything under it hears
it, so its release is no click. That covers a row that was double-clicked too. The core's rule
stays, for the terminal, which counts no clicks, and for a refusal that arrives under the
pointer.

**What is being composed is opened.** A press anywhere in a window first ends what is half done
in the box (`page::settle`), so its text is the core's before the release that is the click.

**While the terminal is lent there is no button**: the screen isn't drawn and the mouse isn't
read. The words name Ctrl-C.

**A screen reader** gets a button named "Open" or "Stop", whose press is the click. While it
connects no part of the screen has the keys, the button neither; the status line says what
connects. The button is beside the box in the tree, as it is drawn.

#### The keys and the mouse

`start::handle_key` is the one decider. The focus is on the box, the sign-in control, *The
options* with its own keys, the button or the list, in that order for Tab, which wraps;
Shift-Tab goes back. A list with no rows, or none at all, is passed over, and
the hint doesn't name it.

**Tab from the box goes to the sign-in control, though the button is drawn between them.** On
the screen after this one Tab goes to the Download button first, since that is how a key gets
there at all. Here Enter opens from the box and from the control, so the button needs no key;
the control does, and the hint and the refusals say "Tab" for it. The limit control too comes
later for Tab than it is drawn. Left and Right go by what is drawn.

| Key | Focus | Does |
| --- | --- | --- |
| Ctrl-L | any | lists the account's buckets, or brings the searches back (*The account's buckets*) |
| F1; `?` where no text box has the keys | any | opens the help (*The help*). While it connects, neither |
| Down, or Right at the end of the text | box | goes to the list, on its first row, and with no rows does nothing; goes to the button. With modifiers as in the pattern box |
| Copy, and a key that types its character | box | `Start::copied` and `Start::types_in_box`, the deciders that `App` has for the screen after it: what is selected, and whether the platform may compose. While it connects, neither |
| Left, Right | control | the previous or next choice, wrapping, as the sheet's fields do |
| Left, Right | button | goes to the box, with its cursor where it was; goes to the control |
| Down | control, button | goes to the list, as from the box |
| Up, `k`, Down, `j`, PageUp, PageDown, Home, End | list | move, by `Scroll`. Up on the first row goes to the box |
| Enter | box, control, button | S1 |
| Enter | list | S2 |
| `e` | list | puts the row's text, sign-in and settings in place, and goes to the box. Nothing connects |
| another printable character, Space too | control, button, list | goes into the box, at its end, as from the results and the Download button. `q` is no such character there |

- **A row that the wheel left off screen is only shown** by Enter and `e`, as
  everywhere (*Focus and keys*).
- **Picking a row opens it**, by Enter and by a click. The history of an open bucket
  differs: there Enter only recalls, and a click only selects, since the next key is a
  step away. Here opening is all that a row is for. A click counts
  as it does there: pressed and released on the same row (M12), named by its
  `SavedRef`.
- A click on the box or the control gives it the keys, and one on `◂` or `▸` also
  changes the choice. In a window it opens the control's list (*The lists in a window*). A click on the button is *The button*'s. In the TUI there is no text to select here; Shift and a drag is the
  terminal's own.

#### The list

**One row for each search**: a bucket, where it is, and a glob. The newest line of the
log that has all three gives its words, its sign-in and its settings. The row that ran last is first,
and there are `PAST_SHOWN` at most. A row for each bucket would lose the globs.

- The words are the history's (`status`: "42 matches · incomplete · ran 1d ago"), then the
  sign-in if the line has `none` or a profile, then "at <endpoint>" for a store that isn't
  AWS's.
- **The box never changes these rows.** Enter in the box opens what is typed, whatever rows
  there are.
- **A search longer than `SAVED_LIMIT`** (4 KiB), with its bucket and its endpoint, isn't
  shown. A key ends at 1,024 bytes, and a glob picked from one is at most three times as long.
  Each frame measures what it cuts, so a hostile line would hold up the screen.
- **A damaged line isn't shown.** `saved` skips one whose text doesn't split back into its
  own bucket and glob: `{"bucket":"a/b","glob":"c"}` would show as `a/b/c` and open
  bucket `a`.
- Rows are fixed once read, so `SavedRef` is a place in that reading. What another app
  adds meanwhile shows at the next start.
- The reading is `query_log`'s, on the blocking pool, by the functions that `Driver`
  reads with. It writes nothing and doesn't rotate: the `Driver` that follows does. A line
  that can't be read is skipped and a file that can't be is a `debug!` line, as there.

| No rows, and | The list says |
| --- | --- |
| the log is still being read | nothing |
| it has no search | "No searches yet: they show here once one has matched something" |

#### The account's buckets

**The start screen lists the buckets of the account that is signed in to, when the person asks**,
for one who doesn't know a name. They take the place of the recent searches, in the same pane, and
typing narrows them. Nothing else depends on it: typing a name works as without it.

**It is never asked by itself.** It sends a signed request to whatever endpoint is set, and can start
a `credential_process`, which may ask the person for something.

| | Key | To click | Where that is |
| --- | --- | --- | --- |
| TUI | Ctrl-L, from every control | "List buckets: Ctrl-L" | at the right end of the list's top border |
| Window, every system | the same | a gpui-component `Button`, "List buckets" | at the right end of the list's title line. Its tooltip is "List the buckets of this account (Ctrl-L)" |

- **While the buckets are shown, both bring back the recent searches**, and say so: "Recent searches:
  Ctrl-L". Asking again is Ctrl-L twice, with a pause between. No list is held behind the searches,
  so none is shown that wasn't just asked for.
- Ctrl-L is free in every text box (*The keys*). On a Mac it is the same key, so no menu has to
  have it.
- It is no stop for Tab, as no key needs it, and the hints don't name it, since it names its key.
  In a terminal too narrow for the title and the label together the title alone is there, and the
  key still works.
- Under `--no-history` there are no searches to go back to. The pane is "Buckets" from the start,
  and both list them, again too.
- Under `--no-sign-request` there is neither label nor key, as the option promises that nothing is
  signed. With `--no-history` as well there is no pane.

```text
┏ Bucket, or bucket/glob ━━━━━━━━━━━━ Help: F1 ┓┌──────┐┌ Sign in with ────────┐
┃logs▏                                         ┃│ Open ││◂        work        ▸│
┗━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━┛└──────┘└──────────────────────┘
  ▸ Options  endpoint, region, delimiter
┌ Buckets · 3 of 214 ───────────────────────────────── Recent searches: Ctrl-L ┐
│  acme-logs                                                                   │
│  acme-logs-archive                                                           │
│  logs                                                                        │
└──────────────────────────────────────────────────────────────────────────────┘
┌ s3glob ──────────────────────────────────────────────────────────────────────┐
│                                                                              │
│                                                                              │
│Enter: open what you type · ↓: buckets · Tab: sign in · Ctrl-C quit           │
└──────────────────────────────────────────────────────────────────────────────┘
```

In a window the same is at the right end of the title line:

```text
│ Buckets · 3 of 214                                         [ Recent searches ] │
```

**Asking is an attempt, as opening a bucket is.** The screen is Connecting, with "Listing the buckets…
3s", and the attempt and its message (`Message::Connecting`) have what is asked for,
`Tried = Bucket(name) | Buckets`. All that holds for opening so holds here, by the same code: Stop and
Esc, the seconds, three retries, the `HelperGate` and the lent terminal, the refusals, and that quitting
waits for nothing. Meanwhile the pane keeps what it had, and the sign-in and the options can't change.
An attempt that is stopped has nowhere to leave its answer, **so a late one can't show another
account's buckets**.

**What is asked.**

- **The settings are judged as for a bucket, by `connect::prepared`** (*The region*): a profile that
  isn't in `~/.aws`, then the region, then the endpoint, before anything is sent. What needs a bucket's
  name (`Prepared::may_open`) isn't asked. `Prepared::pass_to_list(before_helper)` is the list's own way
  on, as `MayOpen::pass` is a bucket's, and announces a helper by the same function. **It gives no client:
  its `Lists` can only make a `ListBuckets` request**, so no bucket is asked for by a way round
  `may_open`. `connect::buckets` sends the request.
- **`Start` refuses before there is an attempt**: `Fields::read`, and `UnsignedList` for "no
  credentials", as a store has no list for somebody it doesn't know. Only then `Fields::agree` runs, so
  what was refused there agrees to nothing.
- **An endpoint out of the log is asked only once the person has agreed to it.** Picking a row puts
  none in the field, so Ctrl-L after a refused row asks the store that this app uses, with the sign-in
  and region that the row brought, which the screen shows. The region that the row ran in counts here
  whatever the box names by now, until it ends (`Fields::ran_in_last`). Once Tab has put the row's endpoint there,
  Ctrl-L is a second act, as Enter is, and agrees to that host with the sign-in shown.
- Up to 10,000 names in one request (`max-buckets`). A store that gives fewer has a token for the rest,
  and is asked again until there is none or there are 10,000 names; one that ignores the number may
  give more, and the first 10,000 count. **Every end is said or refused.** The token's rule is the one of
  `listing::page_end`, in a function of its own for both: an empty one is none, and one that repeats is
  stuck. A token with no new name is stuck too. A stuck listing (`Other`) and a page that is refused
  refuse the whole, since a part would look like all. The SDK's paginator isn't used: it ends quietly
  at a token that repeats.
- They are sorted by name, each once, since a row is known by its name.
- S3 lists what the account owns. Another account's bucket, a public one and a directory bucket
  aren't there, so the words never say that a bucket doesn't exist.

**What came is a `Buckets { of, asked, names, unshown, more }`**: what it was asked with, the region that
came to (`Asked`), the names, how many can't be shown, and whether there are more than 10,000. The pane
has it as a `Listed`, with what narrows it and the rows that leaves.

**The names are the server's, and so untrusted.** They are drawn by the functions that draw keys, so a
control character is a mark in both apps and never reaches the terminal. One too long for the pane is
cut in its middle. They are written nowhere: not in the query log, on disk or in a log line.

- **A name is shown only if the box can hold it and gives it back**: `pattern_text` of it, with nothing
  after the `/`, passes the decider of what a text box takes (4,096 bytes of UTF-8), and `split_pattern`
  makes the same name of it. One with a `/` in it would open another bucket.
- A bucket's name is no glob, so nothing in it has to be escaped. `connect::checked` judges it when it is
  opened, as one that is typed.
- **The title counts them**: "Buckets · 214", "Buckets · 3 of 214", "Buckets · 3 of the first 10000", and
  with names that aren't shown "Buckets · 214 · 1 can't be opened". That last part goes first where there
  is no room, and then the label.

**Typing narrows them.** `start::narrowed` keeps a name that has `narrowed_by` anywhere in it, without
regard to case. That is empty as the list comes. An edit of the bucket's box, and of no other, sets it
to the bucket that the box then names (what is before the first `/`, without `s3://`). So what the box
had before doesn't narrow, or the list would begin with the one bucket that was just left; and a pick
leaves the rows as they are, so that another can follow it.

- When the list comes, the box has the keys and its text is selected, so that what is typed takes its
  place. Undo brings that back.
- **Enter in the box opens what is typed**, whichever rows there are. Down goes to the first row.

**A pick opens the bucket**, as it does a search: the box gets its name and a `/`, and it opens with an
empty pattern box. `e` puts the same in the box and gives it the keys, to add a glob. The sign-in and the
fields stay. **The bucket is expected at the store that listed it** (`Fields::take_bucket`), as a picked
search is at its own (`Fields::expects`), and in the place of a search that was picked before, which can
be of a bucket with the same name. The region that the list was asked in, `Asked`'s, becomes the bucket's
`ran_in` while the region's field is empty. So a `~/.aws` that was changed meanwhile doesn't send the pick
elsewhere: with another region there it is asked in the list's, and with another endpoint there
`Prepared::may_open` refuses it, `ListedElsewhere`, before a helper runs or anything is sent. AWS itself is
another store than any endpoint. After that refusal the list goes, as no bucket of it would open, and the
region goes with it. Ctrl-L lists at the store that is in force now. The bucket in the box still expects its
own store, until the person changes the endpoint's field or picks another row.

**The list goes when the sign-in, the endpoint or the region is another than it was asked with.**
`Buckets::of` is what the request was sent with (`WantedBuckets`), given back by `connect::buckets`. At the end
of every `Start::apply` it is compared with the control and with `Fields::store`, the usable endpoint and
the region that `Fields::read` is made of; the text itself would differ, as `usable` completes it. Endpoints
are compared whole, since a `Place` leaves out the path. The region is compared as the field says it,
"as found" too, and not by the name that was asked, which the field doesn't have. Beside it the `ran_in`
that counted has to be the same, or the region that the list was asked in, as a pick makes it. An edit that is undone doesn't bring the list
back. Nothing else ages it: a new bucket shows when it is asked for again. It goes with the screen too,
so after a way back the pane has the searches.

**A `credential_process` runs for the list, and again for the bucket that is opened**, as each
attempt loads its own credentials and keeps none.

| No rows, and | The pane says |
| --- | --- |
| nothing was asked yet, under `--no-history` | "Ctrl-L lists the buckets of this account" |
| there are none | "This account has no buckets. One of another account opens by its name" |
| none has `narrowed_by` | "None of these has “lgos” in its name. Enter opens what you type" |

These rows continue *States*. What the pane has is no state of the screen:
`Pane = None | Reading | Searches | NotListed | Buckets(Listed)`, which `Start::pane` tells.

| Event | Choosing, searches shown | Choosing, buckets shown | Connecting |
| --- | --- | --- | --- |
| Ctrl-L, a click on the label | S24: refused before there is an attempt: the line says why, the box has the keys, and nothing is sent. Else Connecting, for `Buckets` | S25: the searches, from the top; the box has the keys. Under `--no-history` S24 | nothing |
| Ctrl-L less than `DOUBLE_CLICK` after another, or held; either under `--no-sign-request` | nothing | nothing | nothing |
| the buckets come | — | — | S26: Choosing with no line, buckets shown, not narrowed, from the top; the box has the keys, its text selected |
| they are refused | — | — | S8: the pane keeps what it had |
| Esc, a click on Stop | S9 | S9 | S10: the pane keeps what it had |
| an edit of the bucket's box | S3 | S27: S3, and it narrows the rows, from the top | nothing |
| Enter on a bucket, a click on one | — | S28: its name in the box, then Connecting, for `Bucket` | nothing |
| `e` on a bucket | — | S29: its name in the box, which has the keys. The line goes | nothing |
| the sign-in, the endpoint or the region is another | S5, S21, S22 | S30: the same, and searches are shown, from the top | nothing |
| a picked bucket is refused, as another store is in force than listed it | — | — | S31: S8, but searches are shown, from the top |
| the saved searches are read | S16 | S16, unseen | S16 |

- **Ctrl-L acts only if none has come for `DOUBLE_CLICK`**, and one that did nothing counts, while it
  connects too. A terminal can't tell a held key, and this one doesn't leave the screen when it
  succeeds, as Enter does: held, it would send request after request and run helper after helper. Where
  the system waits longer than that before it repeats a key, the first repeat acts once more, and no
  other does.
- **The end of an attempt that had the terminal lent starts that wait too.** The app heard no repeats
  meanwhile, so a key that is still down would ask again, and under `--no-history` run the helper again.
- **A click on the label or on a row counts only once the pane has had what it has for `DOUBLE_CLICK`**,
  since S25, S26, S30 or S31, and only if it names what is there: `Target::Pane` what the label says,
  `Target::Row` a search while searches are shown, `Target::Bucket` one of the rows, by its name. **One on
  the label waits for the button's action too**, as one on the button does. So the second click of a
  double click neither puts away a list that came quickly nor opens a bucket that nobody chose. The
  searches that are read (S16) start no wait: until then the pane had no row to click. In a window a row's element id is made of the name, so that a press and a release
  on two buckets are no click.

**Why it is refused.** `Refusal::of` decides, told what was `Tried`, which `Refused` keeps beside the
reason for the words. There are two reasons more.
Neither is in the alert colour, since the person has done nothing wrong:

| `Refusal` | When | The first line | The second line | Remedy |
| --- | --- | --- | --- | --- |
| `UnsignedList` | "no credentials" is chosen | "Listing buckets needs credentials" | "Choose them (Tab, then ←→), or type a bucket's name" | `SignIn` |
| `MayNotList` | `AccessDenied` or `AllAccessDisabled`, for `Buckets`: many may open a bucket and not list them (`s3:ListAllMyBuckets`) | "These credentials may not list the buckets" | "You may still open one: type its name, then press Enter" | none: the box has the keys |

The others keep their remedy. Where words name a bucket or what to press, they are an exhaustive `match`
over `Tried`. For `Buckets`:

- `NoCredentials`, `CredentialsFailed`, `Rejected` and `Expired` say "choose others (Tab, then ←→)" and
  not “no credentials”, which can't list.
- To try again is Ctrl-L, since Enter opens what the box has; the hint isn't "Enter: try again".
- `WrongRegion` is "The store is in another region", and its second line asks for the store's. `Other` is
  "Could not list the buckets", after a panic too. `NoSuchBucket`, which no store should answer, is
  `Other` here.
- `status::lent_words` begins "Listing the buckets: running the profile's credential_process". For a bucket
  it begins "Connecting to s3://logs", with the name marked as a row marks it.

On a bucket's row the hint is "Enter or click: open this bucket".

| Rule | Decider |
| --- | --- |
| What the label and Ctrl-L do now, and whether they are there | `Start::pane_act() -> Option<PaneAct>`, `ListBuckets` or `ShowSearches` |
| Whether a key is Ctrl-L | `Key::is_ctrl_l`: Ctrl and nothing else, as `is_ctrl_o`. AltGr is Ctrl and Alt on Windows, and with L types `ł` |
| Whether the pane is there | `Start::has_list`: a history is kept, or `pane_act` has something |
| Whether a profile, a region and an endpoint can be used | `connect::prepared`, for a bucket and for the list |
| When a request may be sent | `MayOpen::pass` for a bucket, `Prepared::pass_to_list` for the list |
| Which names are shown | `Buckets::of`, over what the store gave |
| Which rows there are | `start::narrowed` |
| Whether the list is still of what is set | `Buckets::is_of`, at the end of `Start::apply` |
| What a pick does | `Start::take_row`, for either kind of row |
| Whether a Ctrl-L, or a click on the pane, is one that counts | `Start::on_key`, by `Start::pane_key`; `Start::on_click`, by `Start::pane_since` |

| Invariant | Test | The fault it catches |
| --- | --- | --- |
| No request for a list but by Ctrl-L or a click, and one for each act | `only_asking_lists_the_buckets`: an S3 that counts, over a start, each control turned, each row picked, a way back; then Ctrl-L every 30 ms over answers that come at once, with and without a history: one request. A first repeat after 660 ms: at most one more | a list fetched at the start; a held key that asks again and again |
| Nothing is asked of a host that only the log named until the person agrees, and none is asked unsigned | `a_rows_endpoint_waits_for_the_person`, with Ctrl-L after each way to pick a row; then Tab and Ctrl-L, after which a row there with another sign-in still asks; Ctrl-L with "no credentials" agrees to nothing; a row that is picked and asks nobody is in `the_list_is_of_the_store_in_force`. `nothing_on_the_screen_signs` | an `agree` left out, or before the refusal |
| The endpoint in force is the one asked, and a region with a dot asks none | `the_list_is_of_the_store_in_force`: a typed one, with a path too, and the environment's; `a_region_is_one_label`, for the list too | a client of its own |
| No list is shown but for the sign-in, endpoint and region that are set | `prop_the_buckets_are_of_what_is_set`: any order of inputs, answers late and early, each naming what it was asked with; after every step the rows are those of the last answer for what is set, or the searches. A typed endpoint without its last `/`, and one that differs in its path | a field that is changed another way; an answer after Esc; a list that goes as it comes |
| A picked bucket is the one opened, at the store that listed it | `a_picked_bucket_is_the_one_that_opens`: names with `s3:`, a space, a `/`, a control character, one too long; after a refused search of the same name at another store; in the region that the list was asked in. `a_picked_bucket_is_not_opened_at_another_store`: `endpoint_url` in the profile is another by then; `a_saved_endpoint_is_only_compared`, with AWS against an endpoint both ways; `buckets_of_another_store_go`. A `Place` leaves out the endpoint's path, so two stores that differ in it alone count as one, as for a picked search | `expects` left from the row before; a region found anew; an endpoint read anew |
| Every name that the store gave is shown or counted, and the asking ends | `the_whole_list_or_its_reason`, against `Store`: one page, several, an empty token, one that repeats, a new token with no new name, a store that ignores `max-buckets`, 10,000 names and one more, a second page refused | a part shown as all; a store that is asked for ever |
| No name reaches the terminal raw, or is logged | `a_buckets_name_is_drawn_as_a_key_is`: an escape sequence in a name, by the bytes written and s3glob's own log lines | a title or a refusal that quotes one raw |
| Only an edit of the bucket's box narrows, and Enter opens what is typed | `typing_narrows_the_buckets`: after a way back with a text in the box, an edit, an undo, a delimiter typed, a pick refused while narrowed | a list that begins with the bucket just left; a delimiter that narrows |
| Every key has an answer, and one gesture does one thing | the tests of *What holds it*, and `nothing_else_acts_while_it_lists`; `a_click_on_the_pane_waits_for_what_it_has`: a click on each kind of row while the other is shown, and on each before `DOUBLE_CLICK` has gone by since S25, S26 and S30, and at once after S16 and a refusal; `a_helper_waits_for_the_terminal`: Ctrl-L after a terminal that was lent | a second click that puts the list away or opens a bucket; a row that is dead after a refusal; a held key that runs a helper again |
| A helper runs for the list only once it has the terminal | type: `Lists` comes of `Prepared::pass_to_list` alone; `a_helper_waits_for_the_terminal`, for `Buckets` too | a gate for buckets alone |
| Every error has its reason, for both of `Tried` | `each_refusal_has_its_reason` and `each_failure_to_ask_has_its_reason`; for the list `each_refusal_to_list_has_its_reason`, a profile that isn't there among them, and `each_refusal_to_list_says_what_helps` | "There is no bucket named" for a list; a missing profile asked with other credentials |
| The label is where it is drawn, in each app | `a_click_on_the_lists_label_is_on_what_it_says`, `a_click_is_on_what_is_under_the_pointer_here` | a border that takes no click |

#### Signing in

**One control says which credentials are used**, and so also covers a public bucket:

```text
Access = Usual             the SDK's own chain: the environment, AWS_PROFILE or the default profile, …
       | Profile(name)     that profile of ~/.aws, whatever the environment has
       | Unsigned          no credentials: a public bucket
```

It starts at `Usual`, which reads "AWS default", or the name of the profile that
`AWS_PROFILE` says, unless keys in the environment come before that. That profile is then
one choice and not two. The TUI cuts a name that is too long in its middle, since those that
begin alike differ at their ends; in a window the open list is wider than the control. The
choices are `Usual`, each profile's name in alphabetical order without regard to case, and
`Unsigned`, which reads "no credentials". The names come from the SDK's own reader
(`aws_config::profile::load`), so `AWS_CONFIG_FILE` counts. Until it has read the files,
and if it can't, there are the two.

- **Why it is there at once.** A double-clicked app has no environment. A person whose
  `~/.aws` has a default profile needs no control. One who has only named profiles, as
  `aws configure sso` leaves them, and anybody opening a public bucket, could do nothing
  in the app without it. It is one control and not two, since the choices exclude each
  other.
- `Profile` gives the client that profile's own provider
  (`ProfileFileCredentialsProvider`), which asks for an SSO profile's keys, or a role's,
  with the TLS client, the region and the FIPS and dual-stack flags of the connection. `ConfigLoader::profile_name` alone doesn't do: the
  chain asks the environment first, so a stale `AWS_ACCESS_KEY_ID` would win over the
  profile that was picked.
- s3glob never asks for a key, and stores none.

`--no-sign-request` makes `Unsigned` the only choice, for a picked row too, as a promise that no
credential is sent. No words then name another choice. The store and the rest are *The options*'.

#### What a picked row connects with

The log's `sign_in` (*History across runs*), which every app writes, for an argument too.

```text
{"at":"…","bucket":"noaa-goes16","glob":"ABI*/*","matches":24,"end":"complete","sign_in":"none"}
{"at":"…","bucket":"team-data","glob":"exports/**","matches":87,"end":"failed","sign_in":{"profile":"work"}}
{"at":"…","bucket":"logs","glob":"2026-*/*.gz","matches":42,"end":"complete","sign_in":"usual"}
```

- **A line without it doesn't say, and puts the control to what the person last chose on
  it**, or to where it started. To read it as `Usual` would sign a request for a person who
  had chosen "no credentials", and to leave the control alone would use what an earlier row
  had put there. A value that this program doesn't know reads the same, and the line still
  shows.
- **A run under `AWS_PROFILE` names that profile**, unless keys in the environment come
  before it, as the control does (`credential_process::usual_profile`). Picked in an app
  that was started without the variable, the row uses that profile. A profile that gives
  no credentials of its own leaves the run to the rest of the chain, an instance role say;
  its row is then refused, and the control has the other choices.
- **`usual` is the SDK's own chain with no profile chosen for it**, and not which
  credentials that came to. Picked, it uses what that app's own chain finds, which may be
  nothing or another account; then the bucket opens or refuses, and the control has the
  profiles.
- A profile's name is written, and nothing out of the profile. It is no secret, and
  whoever can change the log can change `~/.aws` too. One that isn't in `~/.aws`, an empty
  name too, is refused as one without credentials, before all else, since the endpoint it
  had is gone with it.
- It is not part of the `Place`: an open bucket's history shows all its lines,
  however it was signed in to.

**A row is never connected to where the log says**, unless the person agrees to it (*The
options*). The client's endpoint comes from its field, the environment and `~/.aws`. Before
anything is sent, these are settled in this order, the first two by `connect::prepared` and the others
by `connect::checked`:

1. The region is one that the SDK can't use: `BadRegion`. The SDK's own resolver
   (`config::endpoint::DefaultResolver`) is asked for it with a plain bucket's name, **no
   endpoint and the bucket in the host name**, whatever is set: only so does it refuse a
   region with a dot in it. This is settled before the SDK's settings are loaded, whose
   providers ask STS in that region, and again with the FIPS flag that is then in force
   (*The region*).
2. An endpoint is set that the SDK can't use: `BadEndpoint`. The same resolver is asked, with
   the plain name, a plain region, and the FIPS and dual-stack flags, so only the endpoint
   can be at fault. It takes only an `http` or `https` address, so each that passes has a
   `Place`, and "no place" is never compared as if it were AWS.
3. The bucket's name is one that the SDK can't use: `BadName`. It is asked with both.
4. The row's endpoint isn't the client's, both as `Place` has them: `OtherEndpoint` for a
   search, and `ListedElsewhere` for one of the account's buckets.
   Neither credentials nor a request go to a host that was read from a file, and the search
   doesn't run on another store's bucket of the same name.

`s3_endpoint_url` works out the endpoint by the SDK's precedence, which could change. So
when it finds one, the client is given it, and what is compared is what is used.

Rows of another endpoint are shown, with it. Hiding them would look like lost history, and
which they are depends on the profile, whose `endpoint_url` can be the one that fits.
After the refusal the box has the text, and still expects the row's store, or the list's.

#### The options

What the command line and the environment set can be set here, for a person who started the app
by a click. **It is one line under the box, "Options"**, which opens to five fields in two
rows. Most people never open it.

**What gets a control** is what changes which store is asked, or what a glob matches. A control
that nobody who opened the app by a click would look for is left out.

| Option or variable | Control | Why |
| --- | --- | --- |
| `AWS_ENDPOINT_URL`, `AWS_ENDPOINT_URL_S3`, a profile's `endpoint_url` | Endpoint | there is no S3-compatible store without it. There is no flag |
| `--force-path-style` | Bucket in | such a store at a host name mostly needs it |
| `--region` | Region | such a store may insist on its own name for it (`garage`). On AWS a bucket's region is found, but only from a region of the same partition: China's need `cn-north-1`, GovCloud's `us-gov-west-1` |
| `AWS_REGION`, `AWS_DEFAULT_REGION`, a profile's `region` | Region | they are what the empty field means (*The region*) |
| `--delimiter` | Delimiter | changes what matches |
| `--cross-delim`, `S3GLOB_CROSS_DELIM` | ? and [!a] | changes what matches |
| `--no-sign-request`, `AWS_PROFILE` | Sign in with | *Signing in* |
| `--max-prefixes` | *The limit control* | there when it is hit |
| `AWS_ACCESS_KEY_ID` and the rest of a key | none | s3glob asks for no key and stores none. A profile has it |
| `AWS_CONFIG_FILE`, `AWS_SHARED_CREDENTIALS_FILE`, `AWS_USE_FIPS_ENDPOINT`, `AWS_USE_DUALSTACK_ENDPOINT` | none | somebody who has moved the files sets it for every program; the last two are a profile's settings too |
| `--max-parallelism`, `--max-retries`, `--max-backoff` | none | s3glob lowers its parallelism by itself when it is throttled, and Esc stops what takes too long |
| `--no-recursive-auto-parallel` | none | the same matches, by other requests |
| `--fail-fast` | none | an app shows an error as it comes, and Esc stops the rest |
| `--no-history`, `S3GLOB_HISTORY` | none | off for one run only is of little use, and there is no file to remember it in |
| `-v`, `-q`, `S3GLOB_LOG`, `RUST_LOG` | none | they are about stderr, which an app started by a click doesn't have |
| `S3GLOB_PLATFORM_TLS` | none | on is right for a store with a company's own certificate; off is for a fault of the system's verifier, and a silent server is then waited for without end |
| `--min-prefixes`, `--page-size` | none | hidden, for tests and tuning |

`dl`'s own options, `--path-mode` and `--flatten`, are in the download sheet, and `ls`'s are
about what it prints.

**An S3-compatible store needs** its endpoint; the bucket in the path, unless its DNS has a name
for each bucket; a region only if it checks the one that is signed for, and most take
`us-east-1`; and a profile of `~/.aws` with its key.

**What it looks like.** Closed, just started:

```text
┏ Bucket, or bucket/glob ━━━━━━━━━━━━ Help: F1 ┓┌──────┐┌ Sign in with ────────┐
┃▏                                             ┃│ Open ││◂     AWS default    ▸│
┗━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━┛└──────┘└──────────────────────┘
  ▸ Options  endpoint, region, delimiter
┌ Recent searches · 3 ─────────────────────────────────── List buckets: Ctrl-L ┐
│  logs/2026-*/*.gz                                     42 matches · ran 3m ago│
│  noaa-goes16/ABI-L1b-RadC/2026/001…  24 matches · ran 2h ago · no credentials│
│  scratch/tmp/*                  3 matches · ran 2d ago · at http://minio:9000│
└──────────────────────────────────────────────────────────────────────────────┘
┌ s3glob ──────────────────────────────────────────────────────────────────────┐
│                                                                              │
│                                                                              │
│Enter: open what you type · ↓: recent · Tab: sign in · Ctrl-C quit            │
└──────────────────────────────────────────────────────────────────────────────┘
```

Closed, with settings changed. Nothing that is changed is hidden:

```text
┏ Bucket, or bucket/glob ━━━━━━━━━━━━ Help: F1 ┓┌──────┐┌ Sign in with ────────┐
┃▏                                             ┃│ Open ││◂       minio        ▸│
┗━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━┛└──────┘└──────────────────────┘
  ▸ Options  endpoint http://minio:9000 · region garage · delimiter “|”
┌ Recent searches · 3 ─────────────────────────────────── List buckets: Ctrl-L ┐
│  logs/2026-*/*.gz                                     42 matches · ran 3m ago│
│  noaa-goes16/ABI-L1b-RadC/2026/001…  24 matches · ran 2h ago · no credentials│
│  scratch/tmp/*                  3 matches · ran 2d ago · at http://minio:9000│
└──────────────────────────────────────────────────────────────────────────────┘
┌ s3glob ──────────────────────────────────────────────────────────────────────┐
│                                                                              │
│                                                                              │
│Enter: open what you type · ↓: recent · Tab: sign in · Ctrl-C quit            │
└──────────────────────────────────────────────────────────────────────────────┘
```

Open, with nothing changed: two rows, which begin on the line's own. In the empty field the words
are dim:

```text
┏ Bucket, or bucket/glob ━━━━━━━━━━━━ Help: F1 ┓┌──────┐┌ Sign in with ────────┐
┃▏                                             ┃│ Open ││◂     AWS default    ▸│
┗━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━┛└──────┘└──────────────────────┘
  ▾ Options  Endpoint [AWS, unless set elsewhere     ]  Region [us-east-1      ]
  Bucket in ◂ auto (host name) ▸  Delimiter [/ ]  ? and [!a] ◂    match it    ▸
┌ Recent searches · 3 ─────────────────────────────────── List buckets: Ctrl-L ┐
│  logs/2026-*/*.gz                                     42 matches · ran 3m ago│
│  noaa-goes16/ABI-L1b-RadC/2026/001…  24 matches · ran 2h ago · no credentials│
│  scratch/tmp/*                  3 matches · ran 2d ago · at http://minio:9000│
└──────────────────────────────────────────────────────────────────────────────┘
┌ s3glob ──────────────────────────────────────────────────────────────────────┐
│                                                                              │
│                                                                              │
│Enter: open what you type · ↓: recent · Tab: sign in · Ctrl-C quit            │
└──────────────────────────────────────────────────────────────────────────────┘
```

Refused, after a click on the last row, in an app that uses AWS. Nothing was sent:

```text
┏ Bucket, or bucket/glob ━━━━━━━━━━━━ Help: F1 ┓┌──────┐┌ Sign in with ────────┐
┃scratch/tmp/*▏                                ┃│ Open ││◂     AWS default    ▸│
┗━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━┛└──────┘└──────────────────────┘
  ▸ Options  endpoint, region, delimiter
┌ Recent searches · 3 ─────────────────────────────────── List buckets: Ctrl-L ┐
│  logs/2026-*/*.gz                                     42 matches · ran 3m ago│
│  noaa-goes16/ABI-L1b-RadC/2026/001…  24 matches · ran 2h ago · no credentials│
│  scratch/tmp/*                  3 matches · ran 2d ago · at http://minio:9000│
└──────────────────────────────────────────────────────────────────────────────┘
┌ s3glob ──────────────────────────────────────────────────────────────────────┐
│That search was at http://minio:9000, and s3glob now uses AWS                 │
│To search there, press Tab to use that endpoint, then Enter                   │
│Enter: open what you type · ↓: recent · Tab: use that endpoint · Ctrl-C quit  │
└──────────────────────────────────────────────────────────────────────────────┘
```

Then Tab, which puts that endpoint in place and gives it the keys. Enter opens the search:

```text
┌ Bucket, or bucket/glob ──────────── Help: F1 ┐┌──────┐┌ Sign in with ────────┐
│scratch/tmp/*                                 ││ Open ││◂     AWS default    ▸│
└──────────────────────────────────────────────┘└──────┘└──────────────────────┘
  ▾ Options >Endpoint [http://minio:9000▏            ]  Region [us-east-1      ]
  Bucket in ◂    auto (path)   ▸  Delimiter [/ ]  ? and [!a] ◂    match it    ▸
┌ Recent searches · 3 ─────────────────────────────────── List buckets: Ctrl-L ┐
│  logs/2026-*/*.gz                                     42 matches · ran 3m ago│
│  noaa-goes16/ABI-L1b-RadC/2026/001…  24 matches · ran 2h ago · no credentials│
│  scratch/tmp/*                  3 matches · ran 2d ago · at http://minio:9000│
└──────────────────────────────────────────────────────────────────────────────┘
┌ s3glob ──────────────────────────────────────────────────────────────────────┐
│                                                                              │
│                                                                              │
│Tab: next · Enter: open what you type · ↓: recent · Esc: back · Ctrl-C quit   │
└──────────────────────────────────────────────────────────────────────────────┘
```

The keys on the last field, with other settings, and nothing above or below:

```text
  ▾ Options  Endpoint [http://minio:9000             ]  Region [garage         ]
  Bucket in ◂    auto (path)   ▸  Delimiter [| ] >? and [!a] ◂ don't match it ▸
┌ s3glob ──────────────────────────────────────────────────────────────────────┐
│                                                                              │
│                                                                              │
│←→: change · Tab: next · Enter: open what you type · ↓: recent · Esc: back    │
└──────────────────────────────────────────────────────────────────────────────┘
```

In 60 columns, three rows:

```text
  ▾ Options  Endpoint [AWS, unless set elsewhere           ]
  Region [us-east-1      ]  Bucket in ◂ auto (host name) ▸
  Delimiter [/ ]  ? and [!a] ◂    match it    ▸
```

The same in a window. A field that takes text has the box's look, and one with choices is a
list, as the sign-in control is:

```text
╭──────────────────────────────── s3glob ──────────────────────────────── – □ ✕ ─╮
│ ╔══════════════════════════════════════════════╗ ╭──────╮ ╭──────────────────╮ │
│ ║ bucket, or bucket/glob                       ║ │ Open │ │ AWS default    ⌄ │ │
│ ╚══════════════════════════════════════════════╝ ╰──────╯ ╰──────────────────╯ │
│ › Options   endpoint, region, delimiter                                        │   closed
│ Recent searches · 3                                           [ List buckets ] │
│ ╭────────────────────────────────────────────────────────────────────────────╮ │
╰────────────────────────────────────────────────────────────────────────────────╯

│ › Options   endpoint http://minio:9000 · region garage · delimiter “|”         │   changed

│                      ╭─────────────────────────────╮          ╭──────────────╮ │   open, at the default
│ ⌄ Options   Endpoint │ AWS, unless set elsewhere   │   Region │ us-east-1    │ │   width: two rows
│                      ╰─────────────────────────────╯          ╰──────────────╯ │
│           ╭────────────────────╮           ╭───╮            ╭────────────╮     │
│ Bucket in │ auto (host name) ⌄ │ Delimiter │ / │ ? and [!a] │ match it ⌄ │     │
│           ╰────────────────────╯           ╰───╯            ╰────────────╯     │

│ The bucket is in another region                                                │   refused; the line that
│ Type its region in Options (Tab), then press Enter                             │   says Tab is a button
│ Enter: open what you type · ↓: recent · Tab: region                            │
```

- **The line says what is changed** (`status::settings_words`): each setting that isn't what it
  is by itself, whether a flag, the person or a row changed it. With nothing changed it has
  three dim names, so that somebody with a store of their own finds it. The endpoint is as
  `Place` has it, and is cut in its middle if the line is too long; what still has no room is
  counted ("and 1 more").
- **Open, the fields flow in rows from the line on.** Their order is Endpoint, Region, Bucket
  in, Delimiter, ? and [!a]. The line, now only its name, is on the first row with Endpoint.
  There is no frame.
- **`start::flow` decides the rows, for both apps**, over widths that each has measured. All five
  on one row if they fit. Else two, with the break before Bucket in, so that Endpoint and
  Region stay together, with the room. Else a field goes on the row while it fits, and begins
  the next when it doesn't. None is split, and only one that is alone on a row too narrow for
  it is cut. The name and Endpoint count as one. Endpoint is at least three tenths of the width
  and 20 characters, and takes what its row has left. A field with choices is as wide as its
  longest, and Region has room for 15 characters, so nothing moves as a value changes.

  | The terminal's columns | Rows |
  | --- | --- |
  | 181 and more | one |
  | 79 to 180 | two |
  | 58 to 78 | three |
  | 47 to 57 | four |
  | fewer | five |

  A window has two at its default width and at the narrowest that it asks to be, 800 pixels.
  In one that is too low for them the list goes, and then the last rows.
- **What has the keys is marked `>`** in the TUI, in the gap before a field or the line, with
  its cursor if it takes text; in a window by its outline.
- **It starts closed, always**, and only Tab after a refusal opens it unasked. Whether it was
  open isn't remembered.
- While a bucket is being opened the line and the fields are inert and dim, like the box.
- **What the list keeps, in a terminal of 80 columns.** Closed the line takes one row from it,
  open two. Open, on 24 rows, it shows 12 searches. It keeps five down to 15 rows, once the
  foot's empty lines have gone, and one at 11. Below that it goes; then the rows of fields that
  don't fit, but never the one with the keys; the line goes last.
- **An open bucket has the same words after its name** (`status::bucket_words`), at the foot:
  in the TUI's frame, and in a window's line over the state
  ("s3://logs · at http://minio:9000 · delimiter “|”"), since they say what a typed glob will
  match. The endpoint is after "at", as in a row, and one that the environment or a profile says is
  named too, which the closed line doesn't do: a row "at http://minio:9000" would else open as
  what looks like a bucket of AWS's. A long bucket's name leaves the words half the width,
  and is cut in its middle.

**The fields.**

```text
Settings { endpoint: Endpoint, path_style: bool, region: RegionSaid, delimiter: char, cross_delim: bool }
Endpoint   = AsSet            what the profile or the environment says, or else AWS
           | Aws              AWS itself, whatever they say
           | Typed(TypedUrl)
RegionSaid = AsFound | Said(String)   what is found, or what the flag or the field says
Addressing = Auto | Path | Host        the field's; Fields::read makes a path_style of it
```

| Field | Takes | Empty, or untouched |
| --- | --- | --- |
| Endpoint | an `http` or `https` address, a path allowed; or `AWS`, in either case | `AsSet` |
| Region | a region's name | `AsFound`: what the environment or the profile says, or else `us-east-1`, which the empty field shows (*The region*) |
| Bucket in | "auto", "path", "host name" | auto, or the path with `--force-path-style`. Auto is the path at a typed endpoint, and else the SDK's way, the host name. The field says which: "auto (path)" |
| Delimiter | one character | `/` |
| ? and [!a] | "match it", "don't match it": the delimiter, which stands before it | the first |

- The words are the same in both apps, and short for the sake of 80 columns. A screen reader gets
  "? and [!a] match the delimiter", and the line says "? and [!a] don't match the delimiter". The
  empty Endpoint's "elsewhere" is the profile or `AWS_ENDPOINT_URL`.
- **`Fields::read` is the one decider for what the fields say.** It gives a `Settings` or why
  not, and is asked when a bucket is opened. What it needs the SDK for (whether a region can be
  one) `connect::prepared` decides before anything is sent. Spaces around an endpoint or a
  region don't count; one in Delimiter is the delimiter.
- **Auto is the path at a typed endpoint** because nearly every such store takes that,
  and few have a DNS name for each bucket. An endpoint that the environment or the profile says
  keeps the SDK's way, as `ls` has it. `Fields::read` resolves it, so it follows an endpoint
  that is typed later. The SDK puts the bucket in the path for an address in numbers, whatever
  the field says.
- **A typed endpoint is given to S3's client alone**, last, over the profile's and the
  environment's. The loader of the settings isn't told: it would let `AWS_ENDPOINT_URL_S3` win
  over the typed one. `Aws` unsets it at the same place.
- **An endpoint can hold a password.** A typed one with a user name, a password, a query or a
  fragment is refused before it is used: S3 has no use for them. In the environment or a
  profile the SDK accepts a user name and password, and so does s3glob. What is typed is shown
  in its field, and nowhere else: not in the line, a refusal, a log line or the query log.
  Those have scheme, host and port. `TypedUrl` is a type of its own, whose `Debug` prints only
  its `Place`, or "no address" for a text that has none, since the options are logged whole
  (`debug!(?opts)`) and a `Settings` could be.

**Flags and variables are where the fields start.** `--region`, `--force-path-style`,
`--delimiter`, `--cross-delim` and its variable fill them, and from then on the field counts,
so a person or a row can change it. A variable that names an endpoint or a region, and a
profile's, fill nothing: they are what an empty field means. **`--no-sign-request` is no start but a promise**:
`Unsigned` is the only choice, for every row and every endpoint, and no field can lead to a
signed request.

**The keys** are those of the top row: Tab goes from one to the next, the arrows leave a text
at its ends, and Down goes to the list. **None depends on where a row breaks**: `handle_key`
isn't told the rows, and no key means "the field below".

| Key | On the line | In a field that takes text | On one with choices |
| --- | --- | --- | --- |
| Tab, Shift-Tab | next, previous: box → sign-in → Options → Endpoint → Region → Bucket in → Delimiter → ? and [!a] → button → list, which wraps. Hidden fields are passed over | the same | the same |
| Right | opens the fields; open, goes to Endpoint | moves the cursor; at the end, the next field | the next choice, wrapping |
| Left | closes them | moves the cursor; at the start, what Shift-Tab goes to | the previous choice, wrapping |
| Down | the list; with no rows nothing | the same | the same |
| Up, Esc | the box; the fields stay as they are | the same | the same |
| Enter | opens the fields, or closes them | S1: opens the bucket | S1 |
| a printable character | goes into the box | is typed, `q` too | goes into the box |
| `q` | quits | is typed | quits |

- So Tab reaches every field, and the arrows alone go from a text to its neighbours but not past
  one with choices, as with the sign-in control. A field that is left keeps its cursor. Which
  modifiers an arrow may have as it leaves is `leaves_box`'s, as for the box.
- **Delimiter has its text selected when a key brings the keys to it**, so that the character
  typed takes its place. So do a remedy, and an attempt that ends there. An arrow first drops
  the selection, as in every box, and it goes with the keys. It is the one that a terminal's
  box shows, reversed.
- Down in the box still goes to the list, past the fields.
- **A field that takes text is a `LineBox`** with everything that a text box has: the keymap,
  selection, undo, the clipboard, paste, the mouse and the input method. `types_in_box` and
  `copied` ask about the box that has the keys, and `Input::Text` names the box it is of.
- A click on the line is Enter there. One on a field gives it the keys, and one on an arrow
  changes the choice too. A held Enter does nothing on the line, as everywhere on this screen.
- The hints. On the line: "→ or Enter: show the options · ↓: recent · Esc: back · q quit", and
  open "← or Enter: hide the options · Tab: next · ↓: recent · Esc: back · q quit". In a text:
  "Tab: next · Enter: open what you type · ↓: recent · Esc: back · Ctrl-C quit". On choices:
  "←→: change · Tab: next · Enter: open what you type · ↓: recent · Esc: back" in the TUI, and
  "←→: change · Tab: next · ↓ or Enter: open the list · Esc: back · q quit" in a window.
  With no rows "↓: recent" is left out. With a remedy a
  window's hint leaves out "click: open one".
- A hidden field never has the keys: only the line's own keys and a click on it hide the
  fields, and each leaves the keys on the line.

##### The lists in a window

**Sign in with, Bucket in and ? and [!a] are gpui-component's `Select` in a window**
(`choices::ChoiceList`), with its keys, its popup and its look. The TUI has the arrows.

- **The core has the choices and the present one** (`Start::choices_at`), and a pick goes to it
  as `Target::Choose`, a change by the person, as an arrow is. What it has changed itself, by a
  row or by the profiles being read, the list is given after each input,
  or once it closes (`ChoiceList::follow`), and `Select` reports none of that as a pick. Which
  row is highlighted, what is searched for and whether the list is open are the widget's own.
- **Closed, a list has Up, Down, Enter and Space**, which open it; the core has every other key,
  so Left and Right change the choice as in the TUI, and Enter opens no bucket there. **Open, it
  has every key but Tab**, which closes it and goes on in the core's order. Esc closes the list
  alone. `ChoiceList::takes` is the one decider, asked by `page::route`.
  A held Enter or Space acts once.
- **The keys of the window follow the core's focus** to the list's own handle, and a press on a
  list moves the core's focus there. While a bucket is being opened the lists are disabled.
- The second press of a double click that picked or closed a list does nothing, since it is on
  what was under the list.
- Sign in with has no words before it, which its choices make plain: its name is told to a screen reader. It is as wide as its longest choice, up to 200 pixels, so that the bucket's box has the row; the open list is
  wider, for the names that are cut then. It has a search box, for `~/.aws` with many profiles. It is the widget's and not the
  app's text box: its keys and its clipboard are gpui-component's.
- Their icons are `gpui-kit-assets`', which `main` gives the app. Without them gpui-component's
  widgets draw blanks.

**A refusal that names a control leads to it.** `Refusal::remedy` is the one decider: it gives
`SignIn`, a field, `UsePlace` or nothing, by an exhaustive `match`; the table of refusals has
it for each. While such a line shows, **Tab in the box goes to that control**, opening the
fields if it is one of them, and the hint names it ("Tab: region"). For `SignIn` that is where
Tab goes anyway. A click on the line that says what Tab does is the same, be it the first or the
second: `status::remedy_line` says which, by the refusal and not by its words, since a bucket or
a key may be named "Tab". **The click names the remedy that was
drawn**, `Remedy(which)`, `UsePlace` with its `Place`, and `apply` drops one that isn't the
present one, as for `Button(Action)`. Under `--no-sign-request` no refusal has `SignIn`. Any
edit takes the line away, and Tab is as before.

These rows continue *States*. While Connecting each does nothing.

| Event | Choosing |
| --- | --- |
| Enter or a click on the line; Right on it while they are hidden, Left while they are shown | S20: the fields are shown, or not. The refusal's line stays |
| Tab, an arrow at a text's end, Up, Down, Esc, Right on the open line; a click on a field | S6: only the focus moves, by the table above |
| a field changes, by a person | S21: the refusal's line goes. An endpoint whose `Place` changes ends what a row expects, and is the person's own unless a remedy once put that `Place` there (below) |
| Tab in the box, or a click on the line at the foot, with a remedy | S22: its control has the keys. For `UsePlace` the row's endpoint is put in the field, as one to agree to, and the line goes. Nothing connects |
| Enter, or Open, and `Fields::read` refuses | S23: the line says why; the box has the keys. Nothing is sent |

**What is remembered** is each search's own, in its line of the query log: `region`,
`path_style`, `delimiter` and `cross_delim`, beside the endpoint and `sign_in` that it has.
They change the store or the matches, so without them the row wouldn't bring back the search
that it shows. Nothing is remembered for the app itself: there is no configuration file, and
the next start has the flags' values or the plain ones.

- Every new line says all four, the plain values too, so that a line keeps its meaning if a
  default changes. The region is the one that was asked first, and not where S3 said that the
  bucket is.
- **A line that doesn't say** `region` or `path_style` gets what the person last set in that
  field, or where it started, as with `sign_in`: they are about reaching a store. One that says
  the region that is found now leaves the field empty (*The region*). A region is
  the person's if it differs from what the last pick left there, so a slip that is corrected
  isn't. One that doesn't say `delimiter` or `cross_delim` puts those two back to **where the
  field started**: a `|` that was set for another bucket would change what an old search
  matches.
- They are no part of the `Place`, nor of what makes two lines one search. A row for each
  delimiter would show the same words twice. The newest line counts.
- **A region from the log can't choose a host.** `BadRegion` lets only one DNS label through,
  without a dot, and the rest of the name is AWS's. The SDK alone doesn't: with the bucket in
  the path it takes `a.b`, and asks `s3.a.b.amazonaws.com`.
- In the history of an open bucket Enter runs a past glob under the settings now in force, as
  before (*History across runs*).

**What a picked row brings back**: its text, its sign-in and those four. Its endpoint is never
brought back by itself:

- **The row expects its store.** `Fields` keeps the row's bucket and where that was, a `WasAt`, as
  `expects`. An Open whose text names that bucket gives it to `checked` as `was_at`. **No edit of the text ends it**: a name that is changed and put back is still the
  row's. It ends when the person changes the `Place` in the endpoint's field, agrees, or picks
  another row.
- **A pick leaves the endpoint's field alone, or empties it** (`Fields::take_row`). It stays
  only if it says the row's `Place`, and is the person's own or was agreed to for the sign-in
  that the control has after the pick, which covers a line that doesn't say. Else it is
  emptied, a text that has no `Place` (`minio:9000`) too. Nothing brings back an endpoint
  that was emptied.
- **A row's endpoint is used without asking exactly when it is the one that this app would
  use anyway**, for that sign-in: in the field now, set in the profile or the environment, or
  AWS's own with none of these. They are compared as `Place`s, and the person's own is what is
  used, with its path.
- **Else nothing is sent, and `OtherEndpoint` asks.** The person agrees with two different
  acts: Tab, or a click on the line, puts the endpoint in the field, where it is read, with the
  keys at its end; then Enter or Open. No single key or click, held or doubled, does both.
  Nor does a paste, which is text. Only a terminal without bracketed paste sends one as keys,
  or the rest of one that holds the end of a paste (*A paste, and how long a text is*),
  and there, once a picked row has been refused, a pasted tab and line end agree to that row's
  host with the sign-in shown.
- **The agreement is to the host with what signs the request**, which the control beside it
  shows. So the fields keep each store that a remedy put there, for as long as the app runs, with
  what was agreed to, and whose the endpoint is follows from what it names now:

  ```text
  no such store        the person's own
  one, not agreed to   the remedy's; nothing has been opened with it since it was put there
  one, Agreed(Access)  the remedy's, and then opened with this sign-in
  ```

  A row at that host that is signed otherwise finds it emptied, and `OtherEndpoint` asks again,
  now with that sign-in in the control. Without this a second row could have a profile sign for
  a host that was agreed to for "no credentials", and the log would have chosen both. A profile
  that the person changes by hand is their own act: the next Open agrees with that one instead,
  and asks nothing.

  **No edit makes such a store the person's own**: not a slip that is corrected or undone, not
  the same `Place` typed or pasted anew or spelled otherwise, not another row in between. What
  the field held before can't be told from an address that the person brought, so who does type
  that very host is asked once more. Only another `Place` is their own.
- **The same text asks again** until the person has said otherwise. So a second Enter doesn't
  run the search on another store's bucket of that name. To do that, type `AWS`, or the other
  endpoint.
- **Where the bucket goes comes back as the path, or not at all** (`Fields::follow_path_style`),
  with the endpoint's field as the pick leaves it, and again as the remedy fills it, unless the
  person has set the field since:

  ```text
  the row's bucket was   the person's own setting   the field
  in the host's name     any                        the person's own
  in the path            gives the path             the person's own
  in the path            doesn't                    the path
  ```

  - **A row never puts its bucket in the host's name.** Its bucket is the log's as well, so the
    two together would choose the host: with `evil` in the line, a request signed for
    `http://localhost:9000` would go to `evil.localhost:9000`. `was_at` can't tell, since a
    `Place` has the endpoint without the bucket. So a search that ran with "host name" chosen at
    a typed endpoint comes back with auto, the path, and the person chooses it again if the store
    needs it.
  - **That is only the default. What decides is the address that the SDK resolved**
    (`Prepared::may_open`), for some names take no notice of the path style: a directory bucket's
    (`evil--use1-az4--x-s3`) goes before the endpoint's host, and the alias of an access point on
    an Outpost (`…--op-s3`) there or to a host of AWS's, whatever the endpoint is. With an
    endpoint, whoever set it, and the bucket in the path, the address has to have the endpoint's
    scheme, host and port, and the bucket after its path. Else it is `NotInPath`, before anything
    is sent and before a helper runs. No list of names is kept, since the SDK may add more. AWS
    itself, with no endpoint, is asked as the SDK does it. A typed endpoint of AWS's own for
    directory buckets needs "host name" too.
  - **Nor does it take a bucket out of the path** that the person's own setting, or
    `--force-path-style`, puts it in. AWS takes both, so an ordinary row opens all the same.
  - **"Host name", chosen by the person, holds for a row's bucket too, and at whichever endpoint
    is then used**: one typed later, or one that a row offered and the person agreed to. It is
    their word that a bucket's name is a host's, whichever bucket is opened, and the field or the
    closed line says it.
  - **So does an endpoint that the environment or a profile names**, with no path style set:
    auto is the host name there, as for `s3glob ls`, and a row's bucket goes before that host, or
    an Outposts alias to a host of AWS's, if the row was in the host's name or doesn't say. The
    endpoint and the way to ask it are the
    person's own configuration, and it is the same for a bucket that they type.
  - An ordinary row of AWS's pins nothing for an endpoint that is typed later, and one whose
    store has the bucket in the path keeps that where a profile names the endpoint, for which
    auto is the host name.
- **It holds for one run of the app.** The log can't say who agreed, since whoever can write
  the endpoint into it could write that too. A person who uses such a store daily puts
  `endpoint_url` in its profile, and is never asked.
- What the log has is scheme, host and port. An endpoint with a path comes back without it, and
  the person adds it.

**Only here can they be changed.** An open bucket's client, cache and history are for one
store, and its history has one entry for each glob, so a second delimiter would put two answers
in one. So a person goes back to this screen, which has them as they were (*Back from an open
bucket*).

| Rule | Decider |
| --- | --- |
| What the fields say, and why not | `Fields::read` |
| Which fields share a row | `start::flow`, over each app's widths |
| What a flag or variable starts a field with | `Fields::of`, from `GlobalOpts` |
| What a run lists with | `GlobalOpts::with`, which puts a `Settings` over the flags; `glob_options` and the client read that. It sets `cross_delim` and clears `no_cross_delim`, which would win over it |
| What a line says of the settings | `SavedSettings::of`, from what the bucket was opened with |
| What a pick does to the fields | `Fields::take_row`; where the bucket goes, there and as a remedy fills the endpoint, `Fields::follow_path_style` |
| Whether a click on a refusal's line counts | `Start::on_click`, by the `Remedy` it names |
| Which endpoint is used | `build_s3_client`, from `Endpoint` |
| Whether a row's endpoint may be used | `Prepared::may_open`, by `was_at` |
| Whether a bucket may be asked for at an endpoint with the path style | `Prepared::may_open`, by the address that the SDK gives |
| What a row still expects | `Fields::expects`, given the bucket named at Open |
| Where a refusal leads | `Refusal::remedy` |
| What is said to be changed | `status::settings_words` |

| Invariant | Test |
| --- | --- |
| Every option has a control or a reason | `every_option_has_a_control_or_a_reason`: `GuiOpts`' own list of arguments against the table's |
| A setting that isn't plain is always said, and no password is | `settings_words` takes `Settings` apart with no `..`; `a_changed_setting_shows`, each alone and all at once, on the closed line and after an open bucket's name; an endpoint with a user name, a path and a query. `a_typed_delimiter_decides_what_a_glob_matches`: the environment's endpoint, after an open bucket's name |
| With an endpoint, no bucket that only the log named chooses the host that is asked. The exception is its name before the person's own host, or, for an Outposts alias, a host of AWS's, where they chose "host name", or where the environment or a profile names the endpoint and no path style is set | The decider, `Prepared::may_open`: `a_name_that_leaves_the_path_is_never_asked_for`, by rows whose names the SDK keeps out of the path: a server hears nothing, and no helper runs; `only_the_endpoints_own_host_gets_a_bucket_in_the_path`, each kind of such a name, and ordinary ones. The default, `Fields`: `a_rows_bucket_stays_out_of_the_host`, by the `Host` that a server hears: the endpoint typed before the pick and after it, offered, typed and undone, one row after another, an attempt after a refusal, and one in the environment with `--force-path-style`. `no_row_puts_the_bucket_in_the_host`: every order of four acts on the fields, under each setting of the person's |
| No request, and no credential, goes to a host that only the log named, until the person agrees to it with that sign-in | `a_rows_endpoint_waits_for_the_person`, against a server that counts what reaches it: each way to pick a row, then Enter twice; a double click; `e` and Enter; the bucket's name changed and put back. Then an unsigned row agreed to and opened, and a second row there whose line names a profile: nothing more arrives until it is agreed to. The same with a path added to the endpoint before it is agreed to, and with a slip in it corrected, undone or typed over. `what_was_offered_is_never_the_persons_own`: each way that the text comes to name the store again. A profile changed by hand asks nothing |
| `with(s)` lists with exactly `s` | `with_puts_every_setting_over_the_flags`: the region, path style, delimiter and `cross_delim` that come out, for each of `--cross-delim`, `--no-cross-delim`, its variable, `--force-path-style`, `--region` and `--delimiter`, given or not, in every combination |
| A row pins no default | `an_ordinary_row_leaves_the_bucket_automatic`: a row of AWS's, then a typed endpoint; a row of a store's, with its endpoint typed, offered and set in a profile |
| No region has a dot | `a_region_is_one_label`: `a.b`, with and without an endpoint, and with the bucket in the path |
| `--no-sign-request` holds | `nothing_on_the_screen_signs`: every control turned, every row picked, an endpoint typed, with keys in the environment |
| No typed password is in a debug text | `a_typed_endpoint_debugs_as_its_place` |
| A typed endpoint is the one used | `a_typed_endpoint_wins`, over both variables and the profile's; `AWS` too |
| A row brings back the search that it shows | `a_row_brings_back_its_settings`, over lines that say each, some or none, after a delimiter was set for another bucket; `a_typed_delimiter_decides_what_a_glob_matches`, from the fields through the log to another app's results |
| A line of either age reads | `a_line_of_either_age_reads`, `a_line_holds_only_its_fields` |
| No refusal asks for a restart, and each control that one names has the keys after Tab | `each_remedy_is_where_tab_goes`, for every `Refusal` and both values of `sign_in_changes` |
| Every field is reached, Tab and Shift-Tab undo each other, and no hidden field has the keys | `every_field_is_reached`: a walk from each focus, by Tab and by the arrows, closed and open, with and without rows |
| No key depends on where a row breaks | type: `handle_key` has no rows and no width |
| No field is split, lost or out of order, and there are no more rows than putting each where it first fits gives | `prop_the_fields_flow`: `start::flow` over any widths; the table's columns are in the test of the clicks, below, with a window of 1100 and of 800 pixels |
| Nothing moves as a value changes | `a_choice_changes_only_its_word`, in each app |
| What is drawn is what is clicked, wherever the rows break | `a_click_on_the_options_is_on_what_is_drawn_there`: in a terminal at each side of each bound of the table, in a window at four widths |
| A click on a refusal's words does what Tab does | `a_click_on_a_refusal_goes_to_what_helps`, in each app |
| The delimiter that is typed is the one that counts | `a_typed_delimiter_decides_what_a_glob_matches`, from the field to the results of a `Driver`; `a_key_to_the_delimiter_selects_it` |

#### The region

S3 is asked in one region first. If the bucket is in another one of the same partition, the
answer says which (`x-amz-bucket-region`), and everything after goes there. So the first
region matters only in some cases:

| Case | If `us-east-1` is asked first | What a person sees |
| --- | --- | --- |
| AWS, a bucket elsewhere in the partition | works, for one request more | nothing |
| AWS, a directory bucket (`…--x-s3`) in another region than the one asked | its host is made of its zone and that region (`….s3express-use1-az4.eu-west-1.amazonaws.com`), and there is none of that name | "Could not reach S3" |
| China or GovCloud, a key of the profile's own | AWS's own partition doesn't know the key, and names no region | `ls`: "failed to find the bucket's region", then the SDK's debug text. An app: "S3 did not accept your credentials", which isn't so |
| the same, a role or a web identity | STS is asked in that region too, and refuses first | `ls`: the same words, then STS's code. An app: "Your AWS credentials could not be loaded" |
| the same, with no credentials | the bucket isn't in that partition | "There is no bucket named …" |
| a store that checks the region (`garage`) | `AuthorizationHeaderMalformed`; to a `HEAD`, no code | `ls`: "failed to find the bucket's region". An app: "The bucket is in another region", which leads to the field |
| a network with a way to one region only, as a VPC endpoint gives | nothing answers | "Could not reach S3" |

So what `AWS_REGION` or `~/.aws` says is asked first, as every other tool does, and in each
`--region` or the field is the way out. The store that checks the region and the role were
tried, against a server that prints what it was signed for. The other rows follow from the
code and from how AWS's partitions work, and weren't tried.

![Where the region comes from, and what it passes](docs/diagrams/region.svg)

Source: [`docs/diagrams/region.d2`](docs/diagrams/region.d2).

**The order**, the same in every command and both apps, at every endpoint and however requests
are signed:

1. what was **said**: `--region`, or the field;
2. `AWS_REGION`;
3. `AWS_DEFAULT_REGION`;
4. the `region` of the profile in use, or else its `source_profile`'s, and on, as the SDK
   follows it;
5. `us-east-1`.

2 to 5 are what is **found**. Between 1 and 2 the start screen has one more, the region that a
picked row ran in (*A row runs where it ran*, below).

```text
Settings.region: RegionSaid = AsFound | Said(String)       what the flag or the field gives
Wanted.ran_in: Option<Asked>                               the region of the row that was picked, `Row` or `Listed`
Asked      = { name: String, from: RegionFrom }            what one run asks first
RegionFrom = Said | Row | Listed | AwsRegion | AwsDefaultRegion | Profile(name) | Plain
UsableRegion                                               a name that the SDK's resolver took
NotLoaded  = NoProfile(name) | BadRegion { asked: Asked, why: NotOne | NoFips }
```

- **An empty value counts as none**, of a variable, a flag, a profile, the field or a line of the
  log, and spaces around one don't count (`settings::named`). The SDK takes an empty `AWS_REGION`
  for a region, and can then ask nothing.
- **A value that can't be a region is refused, and not passed over** for the next: to ask
  somewhere else than a person configured would hide their mistake.
- **The profile in use** is the one whose `endpoint_url` counts: the one picked in "Sign in with",
  and else `AWS_PROFILE`'s or `default`, for no credentials too, and where keys in the environment
  come before the profile's. So in the apps the region found changes with the control. Where a
  region is said to come from a profile, that is the one whose section has the line: for a role
  without a region, its source.
- **A variable comes before a picked profile's region**, though that profile's key comes before
  the environment's. It is the order for the endpoint too, and that of the AWS CLI's `--profile`.
- **The machine's own region (EC2) isn't asked for.** Off EC2 the question goes to an address where
  nothing answers, and each start would wait for it.
- **STS is asked in the same region**, by the SDK's providers for a role and a web identity. That
  is what a role in China or GovCloud needs. SSO has a region of its own, `sso_region`.
- **`~/.aws` that can't be read** gives no region, as it gives no endpoint. The SDK reports it
  if a credential was to come from there.
- **`daemon` decides once**, when it starts, from its own environment, as for every flag. A
  client's environment counts for nothing.

**No request goes to S3 or STS for a region that wasn't judged.** STS's address is made of the
region that the loader of the settings is given, so the region is judged before that, in one place:
`connect/load.rs`, a module of its own whose types have private fields.

```text
load(said: &RegionSaid, ran_in: Option<&Asked>, access) -> Result<Loaded, NotLoaded>
  1. load_profiles; a picked profile that isn't there is NoProfile
  2. Asked::of: what was said, or ran_in, or what is found
  3. UsableRegion::of(name), or BadRegion NotOne
  4. the SDK's loader, given the UsableRegion; it sends nothing
  5. the flags that are in force are the loaded settings': BadRegion NoFips
Loaded { config, helper, sso, asked }
  Loaded::client(endpoint, path_style)                    the client, and the endpoint's label
  Loaded::client_in(name, endpoint, path_style)           for a region that an answer named,
                                                          or None if it can't be one
```

Of the settings `Loaded` tells only what others judge by: the FIPS and dual-stack flags, whether a
helper may run, whether the credentials come of an SSO login, and what was asked.

- **The command line's `connect::open` and the start screen's `connect::prepared` both call it**, so
  it holds for `ls`, `dl` and `daemon` too, which call nothing else of the start screen's. There is
  no other way to a client, and no `SdkConfig` leaves the module, so a provider of credentials
  can't be polled for a region that `load` refused.
- `UsableRegion::of` asks the SDK's resolver for that region with a plain name, no endpoint, and the
  bucket in the host name, so that only one DNS label passes. A region
  that an answer names goes through it too, and counts as none named if it doesn't pass.
- **With FIPS endpoints on it is asked again, with that flag.** AWS's Chinese partition has none, which
  would come out as a fault of the bucket's name. The flag is a variable's or the profile's, and for a
  picked profile the SDK tells it only with the settings loaded: hence step 5, which is still before
  there is a `Loaded`. Dual stack needs no question: the SDK has it for every partition.
- **The region is refused before the endpoint is.** Each is asked about with the other plain, so the
  order changes no reason, only which of two comes first.
- `sso_region`, which an SSO profile's own requests go to, isn't judged here. It is the SDK's to
  read and to use.

**What needs a bucket's name comes after** (`connect/prepared.rs`), and the types give the order:

```text
prepared(settings, ran_in, access) -> Prepared        load, and the endpoint judged
Prepared::may_open(self, bucket, was_at) -> MayOpen   BadName, NotInPath, OtherEndpoint, ListedElsewhere
MayOpen::pass(self, before_helper) -> Passed          the only way to a client for a bucket
Prepared::pass_to_list(self, before_helper) -> Lists  makes a ListBuckets request, and gives no client
```

`may_open` takes the `Prepared`, so that no client for a bucket is had without it.

**What was asked goes with the bucket**: `Loaded::asked` → `Connected::asked` → `Config` →
`SavedSettings::of(&Settings, &Asked)`, for a bucket of the start screen and for one of an argument
alike. The settings alone would say `AsFound`, which is no region to write in a line.

**The field** shows which it is, as Endpoint does:

- Empty, it means what is found, and shows that in its dim words: `eu-west-1`. They follow the
  sign-in control at once. Until `~/.aws` has been read they are blank, unless a variable
  decides, so that no region is shown that is then another.
- A text in it was said. `--region` fills it, and nothing else does at the start: `us-east-1`
  typed is not the same as the field left empty.
- **What is shown is for the eye.** Open reads the file again, and asks what it says then.

| Event | Field empty | Field with a text |
| --- | --- | --- |
| the app starts, with `--region x` | `x` | |
| the app starts, without | stays empty | |
| a person types, or empties it | their own: said, or as found; `ran_in` ends | the same |
| `~/.aws` has been read | the dim words | nothing |
| "Sign in with" changes | the dim words, and what will be asked; `ran_in` ends | nothing |
| a row is picked that ran in the region now found for its sign-in | nothing; `ran_in` is the row's | emptied; `ran_in` is the row's |
| a row is picked that ran in another | the row's | the row's |
| a row is picked that doesn't say | the person's own, which may be empty; no `ran_in` | the same |
| one of the account's buckets is picked | nothing; `ran_in` is the region that the list was asked in | nothing |
| Open, and the region can't be one | `BadRegion`, by its source; nothing is sent | `BadRegion`; nothing is sent |
| back from an open bucket | as it was; `~/.aws` is read again | as it was |

**What a line of the log saves** is the name that was asked first, whatever it came from. Its
form doesn't change, and an older s3glob reads it. Where the name came from isn't saved: "from
`AWS_REGION`" is no use in an app that is started without it.

**A row runs where it ran.** A bucket of that name in another partition is another bucket.

- **The attempt carries the row's region** (`Wanted::ran_in`), as it carries the row's store in
  `was_at`. At Open, if the field says nothing and what is then found isn't `ran_in`, `ran_in` is
  asked. So a `~/.aws` that was changed since the screen began doesn't send the row elsewhere.
- **The comparison at the pick decides only what the field shows.** If the row's region is the one
  found, as far as the screen has read, the field is emptied, so an ordinary row pins nothing. If it is
  another, or nothing has been read yet, it is put in the field, where it is said.
- If the two are still the same at Open, `Asked` has the source that was found, and else `Row`, or
  `Listed` for one of the account's buckets.
- **`ran_in` ends** when the sign-in changes, when the field is edited, though the edit is undone, and
  when another row is picked. It counts only for an Open whose text names the row's bucket, as `expects`
  does: a name that is changed and put back is still the row's. For the account's buckets, which have
  no name to compare, it counts until it ends. A refusal doesn't end it, nor does
  the way back from the bucket.
- While it counts, the dim words are `ran_in`, so that they are what will be asked.
- **A line from before says `us-east-1`** unless a flag or the field said otherwise, and its bucket
  opened by that. Where another region is found now, such a row puts `us-east-1` in the field, and
  opens as it did then. Running it with the field emptied writes a new line.

**What the words say.**

- The closed line and an open bucket's name have the region if it was **said**, `us-east-1` too,
  as they have `AWS` typed for an endpoint. An open bucket's have a `Row`'s and a `Listed` one too, since it isn't what
  the environment would give. One that was found isn't there: it changes neither the matches nor,
  within a partition, the store.
- **A refusal says where the region came from if nobody typed it**: `from` is neither `Said` nor
  `Plain`. `AWS_REGION=us-east-1` is found, and is said. The words are "asked in cn-north-1, from
  AWS_REGION", "from the profile “work”", "where this search ran" of a picked
  search's, or "where it was listed" of a picked bucket's.
- `status::asked_in` decides it, by an exhaustive `match` over `Refusal`:

| `Refusal` | Typed, or `us-east-1` by itself | Else |
| --- | --- | --- |
| `BadRegion`, `NotOne` | "“us east” is not a region", "Correct it in Options (Tab): us-east-1, eu-west-2" | the same, then "AWS_REGION says it: correct that, or type one in Options (Tab)"; of a profile, "~/.aws says it for “work”: …"; of a picked search, "The search that was picked says it: type one in Options (Tab)"; of a picked bucket, "The buckets were listed in it: type one in Options (Tab)" |
| `BadRegion`, `NoFips` | "FIPS endpoints are on, and cn-north-1 has none", "Choose a profile without it, or type another region in Options (Tab)"; under `--no-sign-request` "Type another region in Options (Tab)" | the same: the first line names it |
| `WrongRegion` | as it is | "s3glob asked in eu-west-1, from AWS_REGION. Type the bucket's in Options (Tab)", or where that has no room "Asked in eu-west-1, where this search ran · type the bucket's (Tab)" |
| `NoSuchBucket` | as it is | "Correct the name · asked in cn-north-1, from AWS_REGION" |
| `CredentialsFailed`: STS that is asked in the wrong partition is among them | as it is | "Asked in …", then the detail, STS's own words. With an SSO login, "Run `aws sso login` first" comes before both (*Connecting, and why it fails*) |
| `Rejected`; `Other`, which has a store's own code for a region that it doesn't take; `Unreachable` with no endpoint | as they are | the detail, then "· asked in …" |
| `NothingNamed`, `NotAllowed`, `NoCredentials`, `HelperFailed`, `Expired`, `BadEndpoint`, `BadDelimiter`, `BadName`, `NotInPath`, `OtherEndpoint`, `ListedElsewhere`; `Unreachable` with an endpoint | as they are | the same: another region wouldn't help |

**What is cut where there is no room**, in this order: the detail, down to 20 characters where it
stands before the region; a profile's name, in its middle, down to 9; then what said the region
goes; the region's own name last. **Before "Run `aws sso login` first"**, which is never cut for them,
all of these give way: the rest of the detail goes after what said the region, and the region after
that, if they have no room beside it.

The remedies stay; both of `BadRegion` lead to Region. `ls`, `dl` and `daemon` say the same:
"AWS_REGION says “us east”, which is not a region", and "failed to find the bucket's region, asked in
eu-west-1, from AWS_REGION". A `debug!` line has the name and its source in every command.

| Rule | Decider |
| --- | --- |
| Which region is found, and by what | `connect::found_region`, a pure function of the sign-in, the two variables and the profiles. The field's dim words, a pick and `load` ask it |
| Which region is asked: said, the row's, or found | `Asked::of`, which `load` calls with what it read |
| Whether a name can be a region, and with FIPS | `UsableRegion::of`, asked by `load`, and of a region that an answer names |
| Whether a row's region still counts | `Fields::ran_in`, given the bucket named at Open |
| Which region a line saves | `SavedSettings::of`, from the `Asked` that `Loaded` has |
| Whether the field or the flag says a region | `RegionSaid::of` |
| What a pick does to the field | `Fields::take_row`, given what is found |
| What a refusal says of it | `status::asked_in`, exhaustive over `Refusal` |
| Whether credentials come of an SSO login, and of which profile | `SsoLogin::of`, asked by `load` |

| Invariant | Test |
| --- | --- |
| The order | `the_first_that_says_a_region_is_found`: every combination of the sources, set, empty and missing, for each `Access`, on `found_region`. `s3_and_sts_are_asked_in_the_first_region_that_is_said`: `s3glob ls`, as a program, against a server that says which region it was signed for |
| A profile's region is what the SDK finds | `a_profiles_region_is_what_the_sdk_finds`: the same profiles, with chains, loops and a missing `source_profile`, given to the SDK's `ProfileFileRegionProvider`. Empty and blank values are left out, since the SDK takes them for regions, and have rows of their own |
| No request, of S3's or STS's, for a region that wasn't judged | type: the loader's region and both ways to a client take a `UsableRegion`, and `load.rs` lets no `SdkConfig` out. `no_source_of_a_bad_region_gets_a_request` and, in `ls`, `ls_asks_nothing_for_what_is_no_region`: each source, with the path style and a role to assume: a server that is S3 and STS hears nothing. `a_region_that_an_answer_names_is_judged` |
| China with FIPS is the region's fault, not the name's | `a_region_with_no_fips_endpoint_is_named`, and the `ls` test above: `cn-north-1` with the flag of the environment, of `AWS_PROFILE`'s profile and of a picked one, on the start screen, and of the first two in `ls` |
| A row runs where it ran | `a_row_runs_where_it_ran`: a row picked while its region is the one found, then `~/.aws` rewritten, then Enter: the server hears the row's region. The same after a refusal, and after the bucket's name was changed and put back. With the sign-in changed, the field edited, or another bucket named, it hears the one found |
| What is shown is what is asked | `the_region_that_is_shown_is_asked`: the dim words before Open, and the region that the server hears, for each source and each sign-in, with a file that doesn't change |
| A line says the region that was asked | `a_line_has_the_region_that_was_found`, from the start screen; `a_run_under_aws_profile_names_it`, from an argument |
| A row pins no default | `a_row_brings_its_region_back`: a row, then another sign-in |
| A row brings its region back | `a_row_brings_its_region_back`: lines with the region found now, with the older `us-east-1`, and with none; `a_row_brings_back_its_settings`: with others |
| A found region is in no line of what was changed, and a said one always is | `a_changed_setting_shows`, with `us-east-1` said, and an open bucket whose region was found, or a row's |
| Each refusal that another region could cure names the source | `a_refusal_says_where_its_region_came_from`: the words of every `Refusal`, for each `RegionFrom`, in 80 columns with a long detail; `a_bad_region_says_who_says_it` |
| An SSO login is named, whole, exactly where it helps | `the_profile_that_signs_in_by_sso_is_found`; in 80 columns, with a long detail and a long profile's name, `an_sso_login_is_named_first`, `no_other_login_is_named_sso` and `an_unknown_login_may_be_sso` |
| The help says the order | `the_help_says_the_order`: `--help`'s text of `--region` names each source in turn |

**What it costs.**

- **A variable or a profile can name a region without the store in it.** A store that takes only its
  own name for a region, asked with the `AWS_REGION` that is meant for AWS; a public bucket of AWS's
  under a profile of GovCloud; a directory bucket in `us-east-1` under any other region; a misspelled
  region, which makes a host that isn't there. `--region`, or the field, puts it right, and the
  refusal says where the region came from.
- **A region with a dot in it is refused at every endpoint**, at one that isn't AWS's too. The same
  name without an endpoint would choose the host.
- **FIPS on, with an `AWS_REGION` that has no FIPS host of S3's** (`eu-west-1`), probably ends as
  "Could not reach S3", where `us-east-1` has one. It wasn't tried on AWS.

#### Connecting, and why it fails

**A `HEAD` can't say why.** Its answer has no body, so no code, and what it does have
misleads:

| What was tried | `HEAD` | A listing of one key |
| --- | --- | --- |
| AWS, somebody's private bucket, unsigned | refused, with the bucket's region | `AccessDenied` |
| AWS, a public bucket, a key that doesn't exist | refused, with the region | `InvalidAccessKeyId` |
| AWS, no such bucket, a key that doesn't exist | 403, with no region | not tried |
| AWS, no such bucket, unsigned | not seen: the network failed | `NoSuchBucket` |
| versitygw, no such bucket | 404 | `NoSuchBucket` |
| versitygw, a bucket that is there, an unknown key | **404** | `XAdminUserNotFound` |
| versitygw, a wrong secret | 403 | `SignatureDoesNotMatch` |

`connect_bucket` takes any answer with a region for a connection. So on AWS a bucket that
may not be listed and a rejected key both "connect", and the first listing fails in the
open app, where nothing can be done about it but to go back. That isn't good enough here.

**So the start screen asks once more, only when the `HEAD` was refused**: a listing of
at most one key, under the glob's literal lead and with the delimiter, in the region that
the `HEAD` named. If it succeeds the bucket opens, whatever the `HEAD` said. If not, its
code is the reason. It asks under the lead, since a person may be allowed one directory:
they are refused for `team` and let in for `team/me/*`. An expired session was not tried:
its codes below are from S3's list of errors.

**The screen refuses no bucket and glob that the argument would have listed.** A denied
lead shows that nothing can be listed only if the engine asks for the lead too, and it
does, first, unless an alternation or a class follows it: for `{alice,bob}/*` it asks for `alice/`
and for `bob/`. So `AccessDenied` is no refusal when one of those follows the lead, or
when the glob doesn't parse. The bucket opens, and its screen says what S3 says, as with
the argument. The parser's parts tell (`Matcher::asks_for_lead`). The one difference left is a
network that fails for a while: this screen gives up sooner, and Enter tries again.

`connect::Refusal::of` is the one decider, from an SDK error to a closed set; what is
refused before anything is sent is `checked`'s. `status` has the words.

| `Refusal` | When | The first line | The second line | Remedy |
| --- | --- | --- | --- | --- |
| `NothingNamed` | the text has no bucket | "Type a bucket, or a bucket and a glob: my-bucket/logs/*.gz" | | none |
| `NoSuchBucket` | `NoSuchBucket`, `InvalidBucketName` | "There is no bucket named “logz”" | "Correct the name, then press Enter" | none |
| `NotAllowed` | `AccessDenied`, `AllAccessDisabled`, for a lead that the engine asks for | "You may not list s3://team"; unsigned, "s3://team is not public" | "Add the part you may list (team/dir/), or pick “no credentials” (Tab, then ←→)", or under `--no-sign-request` "If you may list part of it, type that part too: team/dir/". Unsigned: "Choose the credentials to use (Tab, then ←→)", or under `--no-sign-request` that s3glob was started with it | `SignIn`; under `--no-sign-request` none |
| `NoCredentials` | the chain or the profile has none (`CredentialsNotLoaded`) | "No AWS credentials were found"; of a profile, "~/.aws has no profile “work”, or no credentials in it" | "Choose a profile, or “no credentials” for a public bucket (Tab, then ←→)" | `SignIn` |
| `CredentialsFailed` | there are some and they can't be loaded (any other `CredentialsError`), an SSO login that has ended among them | "Your AWS credentials could not be loaded · try “no credentials” (Tab, then ←→)" | by `SsoLogin` (below) | `SignIn`; under `--no-sign-request` none |
| `HelperFailed` | the profile's `credential_process` gave none | "Could not sign in: " and the guard's own words (*Credentials*), over both lines | | none |
| `Expired` | `ExpiredToken`, `TokenRefreshRequired` | "Your AWS credentials have expired" | "Renew them, then press Enter, or choose “no credentials” (Tab, then ←→)" | `SignIn`; under `--no-sign-request` none |
| `Rejected` | `InvalidAccessKeyId`, `SignatureDoesNotMatch`, `InvalidToken` | "S3 did not accept your credentials · try “no credentials” (Tab, then ←→)" | the detail | `SignIn`; under `--no-sign-request` none |
| `Unreachable` | no answer: no network, no such host, refused, TLS, a time limit | "Could not reach S3", or "Could not reach http://minio:9000" | the detail. At an endpoint that isn't numbers, with the bucket in the host name: the detail, then "Does the bucket go in the path? See Options (Tab)", which is never what is cut | Bucket in, when the line names it |
| `WrongRegion` | `PermanentRedirect`, `AuthorizationHeaderMalformed`, `IllegalLocationConstraintException`, with no region named | "The bucket is in another region" | "Type its region in Options (Tab), then press Enter" | Region |
| `BadEndpoint`, typed | `Fields::read` refuses it, or the SDK's resolver | "The endpoint can't be used" | "Type one like http://minio:9000, with no user name, password or query (Tab)" | Endpoint |
| `BadEndpoint`, set | the resolver refuses what the environment or the profile says: no address, one with a query | "The endpoint that is set can't be used" | "Type another in Options (Tab), or correct AWS_ENDPOINT_URL or ~/.aws/config" | Endpoint |
| `BadEndpoint`, with FIPS | there is an endpoint, and FIPS endpoints are asked for | "FIPS endpoints are on, and so no other endpoint can be used" | "Choose a profile without it, or type AWS in Options (Tab) to use AWS itself". Under `--no-sign-request`: "Type AWS in Options (Tab) to use AWS itself" | Endpoint |
| `BadRegion` | the resolver refuses the region, or has no FIPS endpoint in it | "“us east” is not a region" | "Correct it in Options (Tab): us-east-1, eu-west-2". What says it, and the words with FIPS: *The region* | Region |
| `BadDelimiter` | the field has more than one character | "The delimiter is one character" | "Correct it in Options (Tab). Most buckets use /" | Delimiter |
| `BadName` | the resolver takes the endpoint and refuses the name: the SDK reads it as an ARN | "“arn:aws:s3:::my-bucket” is not a bucket s3glob can open" | the detail | none |
| `NotInPath` | there is an endpoint and the bucket is to go in the path, but the resolver gives another host for this name, as for a directory bucket | "“data--use1-az4--x-s3” can't go in the path at this endpoint", the name cut in its middle | "If the server wants it in its host name, set Bucket in to host name (Tab)" | Bucket in |
| `OtherEndpoint` | a picked row's isn't the present one | "That search was at http://minio:9000, and s3glob now uses AWS" | "To search there, press Tab to use that endpoint, then Enter". For a row of AWS's, "press Tab to use AWS". Each endpoint is cut in its middle, never at its end, so that `https://s3.us-east-1.amazonaws.com.….evil.com` shows its end too | `UsePlace`, the row's |
| `ListedElsewhere` | a picked bucket was listed at another store than the present one | "These buckets were listed at http://minio:9000, and s3glob now uses AWS", each endpoint cut as above | "To list again, press Ctrl-L. Or type the endpoint to use in Options (Tab)" | Endpoint |
| `Other` | anything else, throttling, a clock that is wrong and a panic among them | "Could not open s3://logs" | the detail | none |

- **A refusal that a public bucket can meet when it is tried with credentials names
  “no credentials”**, which opens it: nothing is retried unsigned by itself.
  `HelperFailed` doesn't, as the helper's words take both lines. Under `--no-sign-request`
  there is no other choice, so the words above that name one are left out.
- **The detail is `RetryError::brief`**: S3's code and message, or the innermost cause
  ("Name or service not known"), or s3glob's own words for a server that fell silent. For
  credentials it is the innermost cause too.
- **No debug text is on the screen.** The full text, which holds an answer's headers, is
  a `debug!` line, so `s3glob -v tui` prints it when it ends, and `s3glob gui -v` on
  stderr.
- The credentials' errors are inside a `DispatchFailure` of kind `Other`, and are found
  by downcasting along `source()`. An SSO login that has ended and one never made are one
  reason, since the same login cures both. The SDK's words don't name `aws sso login`.
- **Whether a login is what helps, `SsoLogin::of` decides** (`connect/sso.rs`): of the profile
  in use and those that it takes its credentials from by `source_profile`, the first with an
  `sso_session` or an `sso_start_url`. `CredentialsFailed` has it, for the second line:

  | `SsoLogin` | The second line |
  | --- | --- |
  | `Yes` | "Run `aws sso login --profile work` first", then the detail, and the region if one was found |
  | `No` | the detail, and the region if one was found; nothing of SSO |
  | `Unknown`: `~/.aws` can't be read | "With SSO, run `aws sso login` first.", then the detail. With a region that was found, that and the detail come first, and the hint after them only if it has room |

  The profile is named if one was picked, or if a role's `source_profile` is what signs in, since
  the CLI's login takes only a profile that has the SSO settings itself. It is quoted for a shell if
  it needs that, and left out if the line has no room for it.
- An endpoint can hold a password. The words show it as `Place` does: scheme, host and
  port. `BadEndpoint` has no detail, since the SDK's quotes the endpoint whole.
- **None asks for a restart.** The one that names a flag, "s3glob was started with
  --no-sign-request, so it uses no credentials", tells of a promise and offers nothing
  against it. What isn't s3glob's to mend (`aws sso login`, `~/.aws`) is done beside the
  running app, and Enter then reads it again.

**How long it takes.** With the default ten retries, a machine with no network says so
after 44 s. **The start screen's requests are retried three times**, or `--max-retries` if
that is less, since a person is there to press Enter. They go through a `Retrier` of their
own; the bucket that opens gets one by the options, which `Connected` carries. A host that
never takes the connection is given up at the SDK's time limit for connecting, a few
seconds. One that takes it and then says nothing is waited for once, for a minute
(*How long a request may take*), and not again: a request is retried only within half a
minute after its first attempt began (`START_PATIENCE`). That attempt loads the credentials,
so after a `credential_process` that takes as long, a first request that fails isn't sent
again. The seconds show, and Esc stops it sooner.

**Helper programs.** A profile's `credential_process` runs in every command, as it does in
the AWS CLI. An app opened from Finder has the `PATH` of
`launchd` (`/usr/bin:/bin:/usr/sbin:/sbin`), so a helper named without its directory
isn't found, and the guard's words say to give its full path. s3glob doesn't run a login
shell to learn the `PATH`: that starts whatever
the person's shell does, and can hang. An SSO profile needs no program.

**A helper that may ask something.** One can ask for a code, in the terminal or by a
dialog, and has a minute. So the attempt stops before the first request that could run it
(S19), and only when the credentials come from a profile that has one:

- **In a window** it goes on at once. From the third second, and until the helper ends, the second
  line says "Waiting for the profile's credential_process, which may open a window or a browser
  page". The window stays as usable as while anything connects: Esc stops the attempt, and closing
  ends the app at once, with the helper left to end by itself.
- **A helper of a window finds no terminal**, since there is none that could be lent: the shell
  that started the window reads it again, or waits for the window. So before anything else
  `s3glob-gui` leaves it (`terminal::leave`, by way of `launch::ask_then_leave`, which first asks
  whether there is one): its input becomes `/dev/null`, and it gives up
  its controlling terminal (`TIOCNOTTY`). What it starts inherits both. A helper that reads its
  input gets its end at once, and one that opens `/dev/tty` an error, where it would else take
  the shell's keys, or, in a background job, be stopped until its minute is over. A process that
  leads its session, as in `xterm -e s3glob-gui`, keeps the terminal, which no shell reads.
  The app stays in the shell's job, so Ctrl-C there and a closed terminal end it. **On Linux**
  the system tells the whole job in the foreground. **On macOS** it tells only the processes of
  the job that have the terminal, so before the app leaves it, it forks one that keeps it
  (`keeper::Keeper`), and that does nothing but wait: a second `s3glob-gui` in the list of
  processes. A SIGINT, SIGQUIT or SIGHUP ends the keeper, and a thread of the app raises the same
  on the app. A SIGQUIT that the app was started to ignore, the keeper ignores too. So there:
  - The terminal's first Ctrl-C is the only one that the app hears. `END_WITHIN` bounds the
    end that it asks for.
  - Ctrl-Z stops neither: the app hasn't the terminal, and the keeper ignores it.
  - Any other end of the keeper's is not the app's: `kill %1` sends each its own SIGTERM, and a
    second one would end the app before it has cleaned up. An app that has lost its keeper so
    runs on, and no longer hears the terminal. A SIGINT sent to the whole job by
    a program does count twice, as two of them do in *Ending*.
  - The keeper ends with the app, however that ends: it waits on a pipe that only the app holds.

  On Windows `s3glob gui` gives the window an empty input. `s3glob-gui` itself has no console
  there, so a helper gets one of its own.
- **In a terminal the helper reads the keys that s3glob reads**, and what it writes draws
  over the screen. So `Flow::LendTerminal` asks the app to put the terminal back as it was
  and to stop reading it, and `Input::TerminalLent` lets the helper run. The normal screen
  says "Connecting to s3://b: running the profile's credential_process, which may ask you
  for something. Ctrl-C quits." Esc is the helper's meanwhile. The terminal stays lent until the attempt
  is over: a later request of it may run the helper again. Then the screen, or the bucket's own,
  takes the terminal again, and drops what was typed and not read.
- **The one reader of the terminal (`tui::reader`, *TUI § The event loop*) has ended before the
  terminal is lent.** `stop_reading` stops it and waits, puts the terminal back, and then drops
  what lay unread there. What it had read by then is dropped too, as keys are while it connects.
  A key typed in the moment after that is the helper's.
- **The wait for the reader is awaited**, so that a signal still ends the app. It is over
  within `LOOK_FOR`, but for one case: crossterm, given the first half of a key, as Alt-O
  is, or a bracketed paste whose end hasn't come, blocks until there is the rest. Then the
  wait lasts as long, with the screen as it was.
- **The bucket's own screen goes on with the same reader**, so no key typed while it connected is
  lost or changes its place.
- An error of the reader's, a panic too, ends the app as a read error does.
- **A helper that is given up still runs, and still reads.** Nothing stops its process, so
  the terminal can't be taken back: `Flow::Fail` ends the app with the reason, as with an
  argument.

#### What holds it

| Rule | Decider |
| --- | --- |
| Whether an app starts here | the TUI: its argument is absent; a window always does |
| What a key or a click does | `start::handle_key`, `Start::apply` |
| What the button does now, and what it says | `Start::action`; `status::action_words` |
| Whether a click on the button counts | `Start::on_click`, by the action it names and `DOUBLE_CLICK` |
| Whether a press continues a double click that began on another page, or in the other state | `page`, by `Wires` |
| What has the keys, what they type, what Copy takes | `Start::has_keys`, `types_in_box`, `copied` |
| How many rows a window's list has room for | `draw::start::Room::rows` |
| Where a keystroke goes in a window | `page::route`, as on the screen after it |
| What a text names | `options::split_pattern` |
| Which searches there are, and their order | `query_log::saved`, over the function `newest` is over |
| Which credentials are used | `connect::Access`, and `--no-sign-request` over it |
| Whether a bucket opens, and why not | `connect::checked`, over `prepared` and `may_open`, `Refusal::of`, `Matcher::asks_for_lead` |
| What each refusal says | `status::refusal_words`, an exhaustive `match` |

| Invariant | Test | The fault it catches |
| --- | --- | --- |
| A click on Open is Enter in the box, and one on Stop is Esc | `the_button_is_the_keys_it_stands_for`: from each focus, with a text, an empty box and `s3://`; the state, focus, text, sign-in and line are compared with the key's | an Open that leaves the keys on the list; a Stop that moves them |
| One gesture on the button does one thing | `a_click_on_the_button_waits_for_its_action_to_stand`: both actions, named while the other holds and has stood, and before and after `DOUBLE_CLICK` has gone by since an Open, a Stop and a refusal, to the millisecond; Esc acts at once, and so does a click on Stop on a screen that opened its argument | a double click that stops what it opened; one that opens what it stopped; a click for Stop that tries a refusal again |
| Enter never stops an attempt | `nothing_else_acts_while_it_connects`, from the button too | a held Enter that opens and stops by turns |
| The button keeps its place and size as it changes, and is where a click finds it | `the_button_changes_only_its_word`, in each app, and in a window a press on Open that is let go on Stop, once that has stood; `a_click_is_on_what_is_drawn_there`, at its corners and one cell outside | a width that follows the word; one id for both |
| The next screen has nothing under the button that starts something | `nothing_that_starts_lies_under_the_button`: its area doesn't meet Download's, with and without the limit control: the TUI at every width from 52 to 200, a window at 400, 800 and 1600 | a button moved to the right edge, over Download |
| In a window a double click ends with what it began on | `a_double_click_stays_with_the_page_it_began_on`: over the pattern box, where a first press then acts; and on Open, the second release coming after `DOUBLE_CLICK`: the attempt goes on. A key pressed between lets no second press through, nor a press a key's repeat | the glob's word selected by the second press, and replaced by the next letter; a slow second click that stops what the first began |
| Stop can be clicked while the box and the control take nothing | `nothing_reaches_the_box_while_a_bucket_is_being_opened`, which then clicks Stop | a cover over the whole row |
| Every key has an answer in every state | `start_key_table_is_exhaustive`: each focus, list and `KeyClass`; `nothing_else_acts_while_it_connects`: each key, click, text and paste from each focus, but a click on Stop, once it has stood | an Enter that starts a second attempt; a `q` typed into the box that quits while it connects |
| A paste opens nothing, moves no focus and quits nothing, and is the text of the box that has the keys | `a_paste_is_only_text`: from the box, the control, the options, a field and the list, with tabs, line ends and `q` in it | a paste that goes to the box from the list; a line end read as Enter |
| A stopped attempt never opens a bucket, and sends nothing more | type: `Connecting` holds the attempt's run and its answer; `nothing_else_acts_while_it_connects`: Esc drops the attempt | an attempt that is detached and not cancelled |
| A `Driver` starts only from a bucket that answered, with its own glob and listings. For an argument, one whose `HEAD` was refused but named a region has answered | type: `Connected`, and `Config` that only the core makes; `what_is_picked_is_what_opens` compares bucket, glob and access | a pick that opens with the text typed before it |
| What the box does is what the argument does | `the_box_takes_what_the_argument_takes`: texts through both | a second parser |
| A row's text reads back as its bucket and glob, and its endpoint is one that `Place::of` gives | `prop_a_saved_search_reads_back`: damaged buckets, globs and endpoints | a glob that starts with `/`; a bucket that holds one; a password on the screen |
| Nothing is sent to an endpoint out of the log until the person agrees | `a_saved_endpoint_is_only_compared`: an S3 at the present endpoint and one at the row's, over each source of the present one | the row's endpoint given to the client; a comparison after the `HEAD` |
| `Unsigned` sends no credential, and `--no-sign-request` holds for a picked row | `a_profile_wins_over_the_environment`, with keys in the environment; `a_row_never_signs_against_a_choice` | a pick that overrules the option; an old line read as `Usual`, or as the row before it |
| A picked profile is the one used, an SSO profile too | `a_profile_wins_over_the_environment` | `profile_name` alone |
| The log holds no secret; old and new lines are read by old and new programs | `a_line_holds_only_its_fields`, `a_line_of_either_age_reads` | a field that is required |
| The list is the newest line of each search | `prop_the_log_is_the_newest_line_of_each_query`, for all places too | another bucket's line that hides one |
| Every error the SDK gives has its reason | `each_refusal_has_its_reason`: an S3 that answers each code; `each_failure_to_ask_has_its_reason`: no credentials, helpers, a dead port, endpoints and names that the SDK refuses. The words hold no debug text, and no endpoint's password | the 404 for an unknown key read as no bucket; an ARN blamed on the endpoint |
| It refuses nothing that the argument would have listed | `prop_a_denied_lead_is_the_end_of_it`: the engine over a store that denies the lead, for globs of every part; `what_the_argument_lists_opens` | a probe of the lead alone |
| A refusal loses nothing typed | `a_refusal_keeps_the_text`, its undo and the sign-in included | a box made anew |
| A helper runs only once it has the terminal, and has it alone | type: the attempt awaits `HelperGate`; `a_helper_waits_for_the_terminal`; `a_program_that_asks_has_the_terminal`, on a real one | what is typed after the program goes to the next screen |
| The terminal has one reader, which has ended when `stop` returns; and it loses no key | type: `Reader::stop` gives back what wasn't taken; `a_reader_that_was_stopped_reads_no_more`, `a_reader_that_fails_says_so`, over a source of the test's; clippy's `disallowed-methods` on crossterm's `event::read` and `event::poll`, with two `expect`s: `Reader`, and `drop_unread` on Windows | a stop that doesn't wait; a panic that leaves the screen deaf |
| A click is on what is drawn in its cell, a list that the wheel turned too | `tui::start`'s `layout`, for drawing and the mouse; `a_click_is_on_what_is_drawn_there`, `the_wheel_turns_the_list_under_the_pointer` | a row opened by a press alone |
| In a window, what is typed, composed, pasted and clicked is the core's, and nothing reaches the box while it connects | `the_box_is_the_apps_text_box`, `what_is_composed_is_what_opens`, by Enter and by a click on Open, `nothing_reaches_the_box_while_a_bucket_is_being_opened`, `a_click_is_on_what_is_under_the_pointer_here` | a box whose `Content` types while it connects; a composition that a click drops |
| The box's menu goes from the screen with its box's keys, and doesn't open while it connects | `the_boxs_menu_goes_with_its_keys`, `nothing_reaches_the_box_while_a_bucket_is_being_opened` | a closed menu that stays drawn until something else changes |
| A held key acts only on the screen that it was pressed on, but under X11, where gpui can't tell a repeat | `a_held_key_stays_with_the_screen_it_was_pressed_on` | an Enter that runs the open bucket's search again and again |
| An argument is opened at once, and stays in the box with what refuses it | `an_argument_is_opened_at_once`, `an_argument_that_cannot_be_opened_is_kept_with_the_reason` | a window that only says an error |
| Every way out of a window's start screen is at once, whatever it waits for | `every_way_out_of_the_start_screen_is_at_once` | a close that waits for a helper |
| A window's helper has neither the shell's input nor its terminal, and the app stays in the shell's job | `a_program_that_asks_finds_no_terminal_and_the_shell_keeps_the_app`, on a real one | a helper that waits for a key of the shell's; a `setsid`, which Ctrl-C would no longer reach |
| On macOS a signal of the terminal's reaches the app by its keeper, which ends when the app does and is never stopped | `keeper::tests`, on every unix; that it is told there and the app is not, only the test above, on a Mac | a keeper that outlives a killed app; a pipe that a helper holds |
| The words name only keys that act, and fit 80 columns | `the_words_fit_80_columns_and_name_keys_that_act`: each state's hints, and every refusal | a hint for a list with no row |

The cases that turn on the environment or `~/.aws` run `checked` in a process of their
own, which has a home and an environment of the test's and nothing of the person's.

#### Back from an open bucket

A person goes back from an open bucket to this screen, to change a setting or to open another
bucket, without starting the app again. **The bucket is closed as quitting closes it, and a new
start screen is made, filled in with what was open.** Nothing of the bucket is kept behind it, so
there is one bucket at a time, and no state in which two are half open.

**How one goes back.**

| | Key | To click | Where that is |
| --- | --- | --- | --- |
| TUI | Ctrl-O, from every control | "◂ Back: Ctrl-O" | at the right end of the status frame's top border, whose left end names the bucket |
| Window, Linux and Windows | Ctrl-O, from every control | a gpui-component `Button`, "‹ Back" | left of the pattern box. Its tooltip is "Open another bucket, or change the options (Ctrl-O)" |
| Window, macOS | Cmd-O | the same, and "Open Another Bucket…" in a File menu | the same |

- It is always on the screen, and names its key, so nobody has to read the hints to find it.
  They don't name it, since none has the room at 80 columns.
- **Ctrl-O is what programs open another thing with.** No text box has it (*The keys*).
  A multiplexer may keep it, as [Zellij does by default](https://zellij.dev/documentation/faq.html)
  for its sessions; the click works there all the same. A letter would be one more that no glob can begin with outside the
  pattern box, and couldn't work inside it.
- **Esc doesn't go back.** It takes away one thing at a time and asks before it clears marks. With
  one more step at its end, one Esc too many would close the bucket.
- The button is no stop for Tab, as no key needs it. A click on it gives it no keys.
- The Mac's menu item first ends what is being composed, as Close does (`page::from_outside`), so
  that the box gets its text. From an open bucket it brings a minimised window forward, for the
  question or the start screen. A held Cmd-O does no more than one press: a question isn't answered by it, and the start
  screen has no use for it.
- In the TUI it takes no row, and no width from the pattern box. In the border the name comes
  first, then Back, and the settings' words take what is left, cut as on the start screen. A name
  too long for the room beside Back is cut in its middle. On a terminal of fewer than 32 columns
  the name alone is there, and the key still works.
- While the sheet or a preview is open neither the key, the button nor the menu does anything: Esc closes
  that first.

```text
┏ Pattern ━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━ Help: F1 ┓┌──────────┐
┃ s3://scratch/tmp/*▏                                              ┃│ Download │
┗━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━┛└──────────┘
┌ Results: tmp/* · 3 ──────────────────┐┌ History ─────────────────────────────┐
│  2026-01-02T03:04:05Z   1.2MB tmp/a… ││tmp/*                                 │
│  2026-01-02T03:04:06Z  11.2MB tmp/b… ││  3 matches · just now                │
└──────────────────────────────────────┘└──────────────────────────────────────┘
┌ s3://scratch · at http://minio:9000 ───────────────────────── ◂ Back: Ctrl-O ┐
│3 matches · 13.38 MB                         cache 1.20 MB · listed just now  │
│type a glob · Enter: list now · ↓: matches · Tab: Download · Ctrl-C quit      │
└──────────────────────────────────────────────────────────────────────────────┘
```

With something to lose, the status line asks:

```text
┌ s3://scratch · at http://minio:9000 ───────────────────────── ◂ Back: Ctrl-O ┐
│go back? stops 1 download, clears 3 marks · y: go back · Esc or n: stay       │
```

Then the start screen, with the search that has just run as the first row:

```text
┏ Bucket, or bucket/glob ━━━━━━━━━━━━ Help: F1 ┓┌──────┐┌ Sign in with ────────┐
┃scratch/tmp/*▏                                ┃│ Open ││◂       minio        ▸│
┗━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━┛└──────┘└──────────────────────┘
  ▸ Options  endpoint http://minio:9000
┌ Recent searches · 3 ─────────────────────────────────── List buckets: Ctrl-L ┐
│  scratch/tmp/*    3 matches · ran just now · profile minio · at http://minio…│
│  logs/2026-*/*.gz                                     42 matches · ran 3m ago│
│  noaa-goes16/ABI-L1b-RadC/2026/001…  24 matches · ran 2h ago · no credentials│
└──────────────────────────────────────────────────────────────────────────────┘
```

In a window:

```text
╭──────────────────────────── s3://scratch · s3glob ───────────────────── – □ ✕ ─╮
│ ╭────────╮ ╔══════════════════════════════════════════════════╗ ╭────────────╮ │
│ │ ‹ Back │ ║ s3://scratch/ tmp/*                              ║ │  Download  │ │
│ ╰────────╯ ╚══════════════════════════════════════════════════╝ ╰────────────╯ │
│ Results: tmp/* · 3                         History                             │
│ ╭────────────────────────────────────────╮ ╭─────────────────────────────────╮ │
│ │ 2026-01-02 03:04   1.2 MB  tmp/a.gz    │ │ tmp/*                           │ │
│ ╰────────────────────────────────────────╯ ╰─────────────────────────────────╯ │
│ s3://scratch · at http://minio:9000                                            │
│ 3 matches · 13.38 MB                          cache 1.20 MB · listed just now  │
╰────────────────────────────────────────────────────────────────────────────────╯
```

**What the start screen has then.**

| Part | What it has |
| --- | --- |
| the box | the bucket and the pattern box's text as it is now, issued or not: `scratch/tmp/*`; with an empty pattern `scratch/`. The cursor is at its end, and the box has the keys |
| Sign in with, the options | what the bucket was opened with. After an argument to the TUI, what the flags and variables say |
| whether the fields are shown | closed, as ever: the line says what is changed |
| what the person last chose in the control, and where each field started | unchanged, so a row that doesn't say gets what it would have got before |
| the list | read again, with the search just run first, if it matched something and a history is kept |
| the profiles | read again |
| the line | nothing |

**Enter opens the same bucket again**, and that is the only way to undo it: there is no key that
returns to the bucket as it was. What that costs:

- The rows and the cache. The search lists again, and so sends its requests again.
- The marks, and the files of a download that was not finished.
- A limit that was raised, and the sheet's To, Paths and Flatten, which start afresh.
- The history pane's order, its entries without a match and what it says of earlier downloads.
  Its searches come back from the query log; with `--no-history` they don't.
- The sign-in: a `credential_process` runs again, and may ask again.

**What becomes of the rest.**

| What | On going back |
| --- | --- |
| a search that runs, and one it replaced that hasn't ended yet | stopped without a question, as by a new glob. Its line in the query log says cancelled, if it had a match (H14). Its requests are dropped at their next await, which is waited for |
| a download that runs | the app asks first. Then it is stopped as by `q`: whole files stay, unfinished ones are removed |
| marks | the app asks first, as Esc does |
| the debounce deadline, while it is set | cleared: no search begins, and the text is in the box |
| the query log | closed before the list is read. After `LOG_WAIT` the list is read without the lines still queued |
| the `Retrier` | the app's own, and stays: what S3 has throttled still counts, as does its summary at the end |
| an endpoint that was agreed to | still agreed to, for that host, that sign-in and this run of the app: `Fields` goes back whole, its offers with it. A row there with another sign-in asks |
| a row's expected store | still expected |
| a held `y`, the question's answer | its repeats are dropped while the bucket closes, and then typed in the start screen's box in a terminal and under X11. Elsewhere the window drops them (`Wires`) |
| a held Ctrl-O | does nothing more: it is no key on the start screen, and a question isn't answered by it |
| a double click on Back | does nothing more. In a window the second press is dropped (`Wires`), and in a terminal it lands on the start screen's empty message line. With a question up it asks the same again |

**The question is answered by `y` or a click on its answers, and not by the act that asked it.** `Question::Leave`'s words
name what is lost, and only that. A terminal can't tell a held Ctrl-O, which would else answer
itself. A second click on Back asks anew, and one on an answer says yes only `DOUBLE_CLICK` after
it was asked. Esc, `n` and a click on No stay, and do nothing else. Any other key, or a press that
is not on an answer, withdraws it and does its own work; the end of the last thing at stake
withdraws it too. `q` and closing under it ask their own.

**A download can't go on behind the start screen.** The closed `Driver`'s view owns it, the start
screen has nowhere to show it, and that screen quits without asking because no download can run
there.

These rows continue *States*. *Open* has a `Driver`; *Leaving* waits for it to stop.

| # | State | Event | Guard | Does | To |
| --- | --- | --- | --- | --- | --- |
| B1 | Open | Ctrl-O, a click on Back, the menu | no sheet or preview; no download runs and nothing is marked | `Flow::Back(text)` | Leaving |
| B2 | Open | the same | no sheet or preview; a download runs or something is marked | asks `Leave` | Open |
| B3 | Open | the same | the sheet or a preview is open | nothing | Open |
| B4 | Open, `Leave` asked | `y`, or a click on Yes that counts | — | `Flow::Back(text)` | Leaving |
| B5 | Open, `Leave` asked | Esc, `n`, a click on No | — | withdraws it, and nothing else | Open |
| B6 | Open, `Leave` asked | Progress, once no download runs | nothing is marked | withdraws it | Open |
| B7 | on entering Leaving | — | — | `Driver::close`, below | Leaving |
| B8 | Leaving | its future is ready, within `STOP_WAIT` | — | drops the `Driver`, then `Start::again` | Choosing |
| B9 | Leaving | a stop signal, the terminal's input ending, the window's close, Ctrl-C in the TUI, the platform ending the app | — | the app ends in place of going back, with the status it has in Open. The wait goes on. Only the platform's end begins one of its own: the quit hook blocks, and waits for the rest for up to another `STOP_WAIT` | ended |
| B10 | Leaving | any other key, a click, the wheel, a text | — | dropped | Leaving |
| B11 | Choosing, Connecting | Ctrl-O, Cmd-O | — | nothing | the same |
| B12 | Leaving | the driver's own inputs: deadline, query, finished, past, progress, tick | — | not polled | Leaving |

While Leaving the last frame stays, without the question. It takes some milliseconds, and up to
`STOP_WAIT` when a disk doesn't answer.

**`Driver::close` is the one function that closes a bucket, for going back and for quitting.** At
once, in this order, it clears the debounce, closes the query log, so that H14 writes the search
that still lists, and cancels every download and every query of the session, those that were
replaced too. Its future waits until all of them have drained and the log is written, within the
same `STOP_WAIT` and `LOG_WAIT`. A second call cancels nothing more, and waits for what is left.

- **A quit too** stops the search at once and waits for its tasks, and a glob typed just before
  it is never issued, whoever polls the `Driver` meanwhile.
- **What outlives `STOP_WAIT` goes on in a process that lives**, where a quit would end it. The
  closed bucket's last line can then come after a line of the bucket that was opened next, and so
  count as the newer. A download whose rename had begun still puts its whole file in place. Both
  take a disk that didn't answer, and nothing guards against them.
- **A `credential_process` that a listing had started goes on too**, to its own end or its limit:
  its run is the connection's (`OneRun`), which no query's end cancels, and nothing stops its
  process. `Driver::close` doesn't wait for it. In a terminal it can still read keys, those of the
  start screen, or those meant for the helper of the next sign-in, if it asks for something then.
  It takes keys from the open bucket in the same way, before anybody goes back.

**Who owns what.**

- **`start::Kept` is what a start screen is made again from**: the flags' `GlobalOpts`, the
  `Retrier`, the log's path, the keymap, the access shown and the one last chosen, and the
  `Fields`. Its own fields are private to `app::start`.

  ```text
  start::Flow   = … | Open(Box<Opened { connected, kept }>)
  Kept::of(StartConfig) -> Kept                     for the TUI's argument, which had no start screen
  Start::again(Kept, text, StartViewport) -> Start
  driver::Flow  = … | Back(String)                  the text for the box
  driver::Target += Back                            the button, the border, a Mac's menu
  ```

- **`Kept` has the options as the program was given them**, not a `Connected`'s, which have the
  screen's settings over them. From those, a row that doesn't say its delimiter would get the one
  last typed and not where the field started. And an endpoint read back out of `Settings` would
  look like the person's own, so that a row could use it with any sign-in, unasked.
- `Start::again` is `Start::new` and then `Kept`'s parts. So there is no attempt, refusal or
  reading of an earlier screen to clear, and the readings begin after the log is closed.
- **The app holds one `Start` or one `Driver`, and beside a `Driver` its `Kept`**: the TUI in
  its loop, and the window in what the open bucket's `Screen` calls once it is closed
  (`screen::Back`), which can be called only once. The window drops the `StartScreen` page
  when a bucket opens, and the `Screen` page when it is left: each has the window's keys while it
  lives.
- **`RowRef` needs no driver's id.** A click goes to the page that drew it, by a weak handle, which
  is dead once the page is dropped; the TUI makes its refs from the present `Screen`. A start
  screen lies between any two drivers.
- **In the window**, `Screen::ending` holds what the wait is for, `Then::Exit(Exit)` or
  `Then::Back(text)`. In B9 `Screen::end` puts an exit in the place of a `Back`, and nothing
  replaces an exit. What it was is read, and the start screen made, in one update of the window, so
  no exit can come between and be lost with the page. From the start of the wait a cover takes
  what the mouse does. `StartScreen::new` sets the window's title back to "s3glob".
- **In the TUI**, `go_round` goes round: `choose`, `open`, and `leave` within it, inside one
  `TerminalGuard`, with one `Stops` and one `Reader`. Each ends early only with an `Ending`, which
  holds a bucket that is still closing: `run` restores the terminal and then waits for that.
- **What has come whole by the time the bucket has closed never reaches the start screen.**
  `leave` drops what comes, but for what ends the app (B9), until the bucket has closed and the terminal
  has been quiet for `QUIET` (50 ms). Without that wait, the rest of a paste that a terminal sends
  as keys would be typed in the box, and a line end in it would open a bucket. A key that is held
  makes the wait longer, until it is let go.
- **A bracketed paste comes when its end does.** One that has begun by then, and ends after the
  quiet, goes whole into the start screen's box, as text: it opens nothing.
- **What comes later is the start screen's**, as a key typed while a bucket connects is the
  bucket's. That holds for the end of a paste as keys that stops for longer than `QUIET` on its
  way. A resize may be among what is dropped, so the start screen asks the terminal for its size.

| Rule | Decider |
| --- | --- |
| Which key goes back, from where | `input::handle_key`, before the focus counts; `handle_sheet_key` and `handle_look_key` have none. With a Mac's keymap none does: its menu has Cmd-O |
| What is lost by going back, whether that asks, and when the question goes | `QueryView::at_stake() -> AtStake { downloads, marks }`, for `Driver::back_or_ask`, B6 and the words |
| What answers the question | `input::answers` |
| What closing a bucket stops, and what is waited for | `Driver::close` |
| The text for the box | `options::pattern_text`, the inverse of `split_pattern`; `query_log`'s rows use it too |
| What the screen is filled in with | `Start::again` |
| What a second end does to the first | `Screen::close`, by `Then`, in the window, `leave` in the TUI, by `end_of` |

| Invariant | Test | The fault it catches |
| --- | --- | --- |
| Nothing of a closed bucket runs once the start screen is there, but for a `credential_process` that a listing had started, and on a disk that doesn't answer | `going_back_leaves_nothing_running`: an S3 that counts, with a listing, the one that it replaced and a download held; back, and the same with a quit, while a task of the one listing or of the other holds on: the wait is `STOP_WAIT` for each, no part file is left, and a second call waits until the closed `Driver`'s runs, queries and downloads, have drained. Then a glob typed, and back within `DEBOUNCE` while a download's clean-up is held: no request arrives after B7, though the `Driver` is polled. Back and open again in turn, four times, with each listing held: `the_search_just_run_is_the_first_row` | a `close` that leaves the query, the replaced one or the deadline, or that stops one and doesn't wait for it; a page that polls its driver while it leaves |
| What is lost is asked about, and only then | `going_back_asks_about_what_it_loses`: downloads and marks, none, each and both; every `KeyClass` as the answer; Ctrl-O again, held or not; the last download ending with and without marks. `ctrl_o_goes_back_but_on_a_mac`: with each keymap | marks cleared without a word; a question that stays when nothing is at stake |
| The box, opened as it is, is the search that was open | `prop_a_pattern_text_splits_back`: buckets and globs, empty and beginning with `/`; `going_back_fills_the_screen_in`: text, sign-in, each setting, the first row | the last issued glob in place of the box's |
| Going back agrees to no store and forgets no agreement | `an_agreement_outlives_the_way_back`, against a server that counts: agreed, opened, back; Enter opens; a row there with the same sign-in opens, one with another sends nothing, nor does a row at another host | an endpoint rebuilt from `Settings`; an agreement for any sign-in |
| A row that doesn't say a setting gets it from where the flags put it, and not from the last bucket | `going_back_fills_the_screen_in`: a delimiter typed, opened, back, then a row that doesn't say one | `Kept` made from `Connected`'s options |
| The list has the search just run | `the_search_just_run_is_the_first_row`, the built program on a real file and terminal, over a listing that never ends | a list read while the bucket is still open |
| An end during Leaving ends the app, once | `an_end_while_leaving_ends_the_app`, in each app: every way out of B9, over a download that is held; on a real terminal `each_key_goes_to_the_screen_it_was_typed_on`: Ctrl-C a moment after Ctrl-O | a signal that is lost, and a start screen after it |
| What has come whole by the time the bucket has closed is not for the start screen, and what comes later is | `what_is_typed_for_a_bucket_is_not_for_the_start_screen`, with a thousand keys read before the bucket has closed; `each_key_goes_to_the_screen_it_was_typed_on`: text sent with Ctrl-O, and once the start screen is there; `a_long_paste_behind_ctrl_o_opens_nothing`: four kilobytes of lines as keys, then a key | keys for the closed bucket in the start screen's box, or a bucket that they open; one lost there |
| At most one thing reads the terminal | *What holds it*, and `a_program_that_asks_has_the_terminal`, run after a way back too | a second reader for the bucket or the screen after it, which takes the helper's keys |
| Back is where it is drawn, and lies over nothing that starts | `back_is_always_shown`; `a_click_on_back_goes_back`; `nothing_that_starts_lies_under_the_button`, for Back under Open; `nothing_that_starts_lies_under_back`, for what the start screen has there; the window's first has both | a double click on Open that goes back |
| It is on the screen in every state but under the sheet and a preview, at every width that has the bucket's name | `back_is_always_shown`, in each app | settings' words that push it out |
| In a window every way back gives the start screen, filled in, with the keys, its title and the window's place; and what was held or half clicked for the bucket does nothing there | `going_back_shows_the_start_screen_filled_in`: by the button, the key and the Mac's menu, on each system, over a composition | a menu item that leaves out what is composed; the bucket's name in the title |
| A bucket that was left keeps nothing in the window | `rounds_leave_nothing_behind`: ten rounds, the pages, boxes and start screens by weak handles, the tasks by the runtime's count | a page that a callback holds, and with it its subscriptions |
| The tooltip names the key that the system has, and goes with the page | `the_tooltip_names_the_key_and_goes_with_the_bucket` | a Mac's window that names Ctrl-O |

#### What is left out

Filtering the searches by what is typed, which can come later; keeping the list of buckets when one is
opened, or on disk; what else S3 says of a bucket, its region and its age; directory buckets, which
have a list of their own; typing a key; a configuration file, and
so an endpoint that is trusted from one run to the next, or a history that stays off;
`--endpoint-url` and `--profile` for the command line; removing a row; `aws login`'s sessions, whose
feature adds crates.

### Tests

- **In the core, once**: the tables that need no screen (key, query, mark,
  Esc, sheet keys, download), `Scroll`'s and `Marks`' properties, line edits
  and words, in `app::tests`. They run on a harness that is a `Driver` over the
  fakes, a paused clock and `Input`s in place of terminal events.
- **In the TUI**: everything that reads a buffer, the mouse and text-selection
  tables, the clipboard, restoring the terminal and the pty tests. A test
  belongs here when it reads a cell, the layout, the text selection, the
  terminal or the loop; one that reads only state or the core's words doesn't.
- **The core's `test-support` feature** holds what another package's tests need:
  `FakeKeyspace`, `Parked`, `FakeS3`, `proptest_support` and the `for_test`
  constructors, each under `cfg(any(test, feature = "test-support"))`. It also
  holds `app::testing`, whose `Drive` trait is the one set of scenarios and waits
  that both harnesses run on, and the hooks into `app` that tests use, such as
  `Driver::finishing`, `Focus::ALL` and `KeyClass::example`.
  The crates they use (proptest, hyper, http-body-util, futures, bytes) are
  optional dependencies that it turns on, on every platform: `FakeS3` uses
  `bytes`, which the daemon needs on Unix only, so a build that got it from there
  would fail on Windows alone. Only dev-dependencies turn the feature on.
- **Production code can't lean on it, and it changes nothing else.** Cargo
  builds the program that an integration test runs with the feature on too, so
  what it adds is inert until a test asks for it. `cargo clippy --all-targets`
  builds the tests too, so the feature is on for everything it checks. The gate
  and both of CI's lint jobs therefore also run `cargo clippy -- -D warnings`,
  where it is off.

- **In the GUI**: what is drawn in each state, native keys, the loop, sizes and the
  end, on gpui's test platform, which needs no display. The accessibility tree of
  a frame is what the tests read, so a screen reader gets what they assert.
  Colours, fonts and what a box's text looks like are not in it: those are for
  the eye. A click or a wheel is gpui's own event, at where an element was drawn.
  A property test drives a list's pixels and a real `Driver` together.

  **A known gap**: a screen reader gets the text of a text box as the core has it. It
  isn't told where the cursor is, what is selected or what is being composed.

### Deciders and invariants

*TUI § Deciders* holds, with the functions in `app`. New or changed:

| Rule | Decider |
| --- | --- |
| Which native event is which `Key` | `tui::keys::key`; the GUI's `keys::key` |
| Which keystroke is the system's, and not the GUI's | the GUI's `keys::is_systems` |
| Which control is drawn as having the keys | `App::has_keys`: none while the sheet or a preview has them |
| Whether the arrows change the sheet's field, and so are drawn and hinted | `sheet::arrows_change`, for `hints` and, through `Sheet::arrows_change`, for both apps |
| What the sheet's list of paths says in so many lines, and which end of a line is kept | `Plan::preview` and `PreviewLine` |
| Which of a result's columns the GUI's pane has room for | `draw::Columns::in_width` |
| How any text but a box's is drawn in the GUI | `draw::text`, by `fit::drawn` |
| Whether the mouse does anything now | `App::takes_mouse` |
| Where a window goes that the app has moved | `Scroll::scrolled_to` |
| Where a GUI list is in pixels, and which items it shows whole | `list::Shape` |
| When the core hears where a GUI list is | `list::List`, which `list::Panes` calls in order |
| How high a GUI list's items are | `draw::item_height` |
| Whether the app may end now or must ask first, and whether closing again is an answer yet | `Driver::quit_or_ask`, for `q` and `Close` |
| Whether a held key's repeat does anything | `Driver::apply`, for what `Held` says; before it, in a window, `page::route`, with `Wires::pressed`: one that was pressed for another screen is dropped |
| Whether a key that may be a repeat is one, and when an answer by the key that asked acts | `Driver::is_repeat` and `Driver::again` |
| Whether hints are shown | `status::current_hints` |
| Which key answers that question, and how | `input::answers` |
| What a click on an answer does, and for which question | `Driver::on_answer` |
| What a yes and a no do | `Driver::answer` |
| What a question asks, and what its answers are called | `status::question` |
| What a stop signal does to the process | `stop::StopSignals`, for both apps |
| How the GUI's process ends, and with what status | `main`'s `Host`, from `shell::Exit` |
| Which row a click means, and whether it is still there | `App`, which makes each `RowRef` and resolves it |
| Which core event comes first | `Driver::poll_input` |
| Whether a text changed | `Applied`, from `LineBox::apply` and `act` |
| Whether a deadline is set, and when it has passed | `Timer` |
| What a line gives up to fit | `status::fitted`, over the app's `Fit` |

| Invariant | Enforced by |
| --- | --- |
| No app rule names a terminal or a GUI type | the compiler: neither is a dependency of `s3glob-core` |
| No other package's features bring a terminal crate under the core | `no_terminal_crate_is_under_the_core` |
| Neither app works out what a key means | type: `Input::Key` is the only way to a table row, and `KeyOutcome` is private to the core |
| A click never acts on a row other than the one clicked | type: `Target::Row` and `Mark` hold a `RowRef`, whose fields are private to `app::driver`; a test replaces the query and the marked list between taking one and clicking it |
| Production code uses no test support | `cargo clippy` without `--all-targets` |
| A pending `poll_input` wakes for whatever `apply` armed, and does not poll in a busy loop | `a_pending_poll_wakes_for_whatever_apply_set`, on an executor that is not tokio's: it arms the deadline and issues a query between two polls, and polls only when woken |
| The core's own inputs come in one order | `the_drivers_own_inputs_come_in_their_order`, with all of them ready at once |
| A stop needs no `Driver`, and cancels before it is awaited | type: the future borrows nothing; `a_stop_cancels_at_once_and_needs_no_driver` |
| The GUI's loop goes on when the runtime has something, with no key pressed | `a_poll_left_pending_is_woken` |
| The GUI's loop never keeps the main thread | `the_loop_gives_way_while_it_has_more_to_do` |
| The GUI enters the runtime wherever something needs it | `every_way_out_leaves_whole_files_and_the_log` |
| The system's chords reach the system, and no other key does | `the_systems_chords_go_through_and_no_other_key_does` |
| The close button and a Mac's Quit and Close do the same | `the_window_goes_to_the_screen_once_it_is_connected`, `a_macs_menu_has_what_its_apps_have` |
| What must be seen in the GUI stands out from its ground, in both themes | `everything_that_must_be_seen_stands_out_in_both_themes` |
| The core pages by the rows the GUI draws, at any size of the window | `the_viewport_is_what_the_panes_have_room_for` |
| A GUI list and the core agree on the first item; a second input moves nothing; the last row can be reached by scrolling and by End | `a_list_in_pixels_and_the_cores_items_agree`, for a pane of any height at several scales |
| Nothing but a person moves a list that agrees with the core | the same property |
| A row is on screen only when all of it is in view | the same property, and `scroll_follow_matches_the_brute_force_window`; `a_key_shows_a_cut_row_before_it_acts` and `a_key_shows_a_cut_entry_before_it_acts` |
| A GUI frame makes only the rows in view | `only_the_rows_in_view_are_drawn`, with 100,000 |
| Every way out of the GUI that the process outlives leaves no unfinished file, and the query log whole, unless a disk outlasts `STOP_WAIT` | `every_way_out_leaves_whole_files_and_the_log` |
| No question is answered by the act that asked it: a held key, a double click on the close button | `no_question_is_answered_by_the_act_that_asked_it`; from gpui's events `a_held_key_asks_and_never_answers` |
| Nor, where a repeat looks like a press, by a key that is held | `a_held_key_that_looks_like_presses_answers_nothing`, `an_answer_that_waits_goes_with_its_question` |
| Nor by a click that comes too soon, or that was meant for another question | `a_click_on_an_answer_is_for_the_question_it_was_drawn_for`, `a_press_that_came_too_soon_says_no_yes_however_late_its_release` |
| Each question can be declined and agreed to by the mouse alone, over the sheet too | `each_question_is_answered_by_its_buttons`; in the TUI `a_click_on_the_questions_words_answers_it` |
| While a question is up there are no hints, and the GUI's lists keep their room | `a_question_takes_the_hints_away`, `asking_brings_the_window_forward_and_moves_nothing` |
| A stop signal reaches the GUI, connected or not, and is the reason it gives | `a_stop_signal_ends_the_app_and_is_its_reason`; what `StopSignals` does to a process, `tests/tui_pty.rs` on the TUI |

### In the GUI

The window starts on a `StartScreen`: the core's `Start`, its list and its box (*The start
screen*). Given a bucket, it opens that at once. While a bucket is open the same window
holds a `Screen`: the `Driver`, the two lists, and the room each pane had in the last frame. Once the person goes back it holds a
new `StartScreen` (*Back from an open bucket*).

**What both do alike is `page`'s**: the loop, where a keystroke goes, what a press ends, the
clipboard's commands and closing. A `Page` says what its part of the core answers.

**It shows what the TUI shows, arranged the same, in the core's words.** Words are in
the system's proportional font, and keys, globs and paths in its fixed one. The
colours are those of the system's light or dark theme, and follow it while the
app runs; edges and the selected row's ground are stronger than the theme's own
(`draw::Colors`). A mark is a dot. `draw` reads `&App` only. The bucket is in the
window's title, in the status area, and before the glob, where a long name is cut
and keeps its `/`.

**Every key is the core's, but for the system's own chords, what types in a text
box and what a list of choices takes (*The lists in a window*).** gpui's keystroke interceptor stops each key before any widget's binding gets it.
A listener on the screen's element (`page::on_key_down`) still hears it, as the first
on the path to the focus, and does what `page::route` says: most keys go to `apply` as
a `Key`. It is the listener that acts because only there does gpui say whether a key is
held. What types is let through to the platform, which composes it and gives the text
back (*Typing and composing*). A chord that `keys::is_systems` names is let through, or
the platform would never hear of it, but for the chords that close the window or the app
(`keys::closes`): the screen takes Cmd-Q and Cmd-W itself, and stops the repeats of a
held Alt-F4 on Windows.

| System | Its chords |
| --- | --- |
| Linux | Alt-F4 |
| Windows | Alt-F4, Alt-Space, F10 |
| macOS | every chord with Cmd that is not a line edit (`line_edit::is_edit_key`) |

For the others:

- A chord goes by the key, whatever the layout, and typing by the character the
  layout gives.
- On macOS, Option types what the layout has for it (`[` on a German one), but
  for the chords that edit a line, which `line_edit::is_edit_key` knows.
- Ctrl-C never quits (*The clipboard*), and its hint, "Ctrl-C quit", is left out
  (`Hint::is_ctrl_c`).
- A held key's repeats act as presses, but do nothing while a question is up, nor
  after the press that answered it (*Focus, `d`, `x` and `q`*). Those of a key that was
  pressed for another screen do nothing either (`page::route`, by `Wires::pressed`).

**The loop** is a task on gpui's main thread. It polls and applies for at most
4 ms, asks for a frame, and yields by waking itself. Keys call `apply` from their
handler, on the same thread, between two polls.

**Sizes.** The window asks to be no smaller than 800 by 500. A tiling system can
make it smaller still: a result then drops its date and its size before its key
has less than 160 pixels, the limit's box gives up width to Back and Download, and
the sheet gives up its paths, then the height of its
fields and the directory under To, before its words. A pane tells how big it was drawn, and `draw::items_in`
is the one decider for how many items that holds. When that number changes the core
gets a `Viewport`, after the frame.

**Clicks.** Each control and each row is a gpui element that sends the `Target` it
is. A text box acts on the press, as *The mouse and the drawing* says, and the rest
on a release over the same element. A list's items are keyed by `RowRef`, so a press on one row
and a release on the one that took its place is no click (M12). The start screen's button does
the same by its action, and a page drops the rest of a double click that began on another page
(*The start screen § The button*). A row is as wide
as its pane, and its mark takes clicks from the pane's edge. The
left button sends `Press` first, wherever it goes down. While
`App::takes_mouse()` is false, a cover over the controls and the panes takes what the mouse
does there. The start screen has one while the help is open. It lies under the status area, where the answers are.

**A question is in the status area, with a button for each answer at its right**
(`draw::answers`): gpui-component's `Button`, two of them. The question is in the status
line's place and its keys in that of the hints, so nothing moves when it comes up. A
canvas under the buttons, and the gap between them, leaves its hitbox for
`Screen::on_press`, which asks it whether the press is there. The library's own ways to ask don't fit. A `Dialog` is open or not
by the window's `Root`, takes the focus, and closes itself at Esc or a press beside it, so
there would be a second answer to whether a question is up. A `Notification` closes itself
too, and an `Alert` has no place for an answer.

**Scrolling.** The core owns the scroll position in items, and a pane's `list::List`
owns only the pixels: it wraps the position of a gpui `uniform_list`, which makes
only the items in view. `Viewport` counts whole rows, and `count_line` is false:
the scrollbar says there is more. So End selects the same row in both apps, and
PageUp moves by the pane's rows less one. `list::Panes` is the one sequence that
keeps the lists and the core in step: `apply` for an input, `hear` before a frame
and `drew` after it.

- **"First" is the first item shown whole**, not the first one visible. In a pane
  of 10.5 rows over 100 items, End gives the core offset 90; the list then ends
  half a row into item 89, and 90 is its first whole one. Comparing with 89 would
  scroll again after every input, and would put the last row out of reach.
- gpui moves the list itself on a wheel, a trackpad or the scrollbar. `hear`
  notices before the next input and before the next frame, and sends
  `ScrolledTo { first, whole }`. While the core takes no mouse, the list goes
  back instead.
- **A selected row that is cut is off screen**, by `whole` (*Results and history
  scrolling*). So nothing pulls at a list that was left within that row, and a key
  that acts on the row only shows it. An edge less than a pixel out counts as in
  view.
- After an input, `Shape::following` moves the list as little as shows all of the
  core's window, unless it starts at the core's offset already, and no further than
  the list's end. Then it moves as little as shows the whole selected row, unless
  that row is off screen. So a click on a row that lacks two pixels at the foot
  moves the list by two pixels, and not by a row.
- gpui moves a list that is at its end when its pane grows. `drew` takes that as
  it is, and the core keeps its offset, so the old size gives the old view. Once
  items arrive below, that offset would be another view. Then the core is told
  where the list is, with `ScrolledTo`.
- The core is also told when it has the selected row off screen and the list shows
  all of it, as after a resize too small to change `Viewport`.
- An item's height is a whole number of device pixels (`draw::item_height`), which
  is what gpui would round it to. At a scale of 1.25, 22 pixels would be drawn as
  22.4, and the pane would hold fewer rows than the core was told.

**Ending.** To end is `Screen::end`: the bucket is closed, keys and clicks are
ignored, the driver isn't polled, the window stays, and once `Driver::close`'s future is ready the
app quits. That is within `STOP_WAIT`, with the unfinished files removed and the query
log's last line written. Before there is a `Screen` there is nothing to stop, and the app quits
at once, a `credential_process` that runs or not.

| Way out | The start screen | No download runs | One runs, and neither has asked | One runs, and `q` or closing has asked | Closing the bucket to go back | Already ending |
| --- | --- | --- | --- | --- | --- | --- |
| Closing: the window's button, Alt-F4, a Mac's Cmd-W and Cmd-Q | quits, 0 | ends, 0 | asks | ends, 0 | ends, 0 once it is closed | nothing more |
| `q`, where it is a command | quits, 0 | ends, 0 | asks | ends, 0 | nothing | nothing more |
| `y` | — | as ever | as ever | if closing asked: ends, 0. If `q` did: as ever | nothing | nothing more |
| A click on "Stop and quit" (*Questions, and what answers them*) | — | — | — | ends, 0 | nothing | nothing more |
| `n`, Esc, a click on "Keep going" | — | as ever | as ever | withdraws the question, and does nothing else | nothing | nothing more |
| The first SIGINT, SIGTERM or SIGHUP | exits 1 | ends, 1 | ends, 1 | ends, 1 | ends, 1 once it is closed | nothing more; the status is that of what ended it |
| A SIGINT or SIGTERM after it | the signal's default: ends now | the same | the same | the same | — | the same |
| A SIGHUP after it | nothing more | the same | the same | the same | — | the same |
| `END_WITHIN` after the first signal | SIGALRM's default: ends now | the same | the same | the same | — | the same |
| gpui's quit hook: Quit in a Mac's Dock, logging out of a Mac or Windows | 0 | stops within the hook, 0 | the same | the same | waits within the hook for the rest, 0 | waits within the hook for the rest, 0 |
| The hook on Linux, where the compositor has gone | 1 | stops within the hook, 1 | the same | the same | waits within the hook for the rest; 1 | waits within the hook for the rest; 1 |

- **Closing asks what `q` asks**, by the same decider (*Focus, `d`, `x` and `q`*),
  whatever has the keys and with the sheet open too. The close itself is always
  refused: ending is what takes the window away.
- **Asking brings the window forward**, since a minimised one can be closed from a
  dock or a task bar. A Wayland compositor decides: it may only mark the window,
  and those on wlroots, sway among them, refuse one that lacks the focus.
- **A held Cmd-Q, Cmd-W or, on Windows, Alt-F4 closes once.** `page::route` takes these
  chords itself (`keys::closes`), since a bound action doesn't say that its key is
  held. A Linux compositor takes Alt-F4 for itself: if it repeats it, and the first
  repeat comes after `DOUBLE_CLICK`, that closes the app.
- **A signal's status and words are the TUI's**: "Error: stopped by SIGTERM" on
  stderr, and 1. The app exits by `std::process::exit` then, since gpui's `quit`
  ends a Mac's process with 0. The signals are taken over before the window opens.
- **A lost compositor is what a closed terminal is to the TUI**: an error that says
  so, and 1. gpui's loop returns without having been told to quit. A Mac's Dock and
  the end of a session leave no choice of status: gpui or the system exits with 0.
- **The quit hook blocks.** gpui drops a hook's future after 200 ms
  (`SHUTDOWN_TIMEOUT`), but calls the hook itself on the main thread with no
  limit, so the hook waits for `Driver::close` before it returns its future. That
  is `STOP_WAIT` at most. The systems allow it:
  macOS calls the hook in `applicationWillTerminate:` and Windows in
  `WM_ENDSESSION`, each of which holds the process until it returns; Windows calls
  an app hung after 5 s. On Linux nobody waits for the process at all.
- The hook runs after the app's own quit too. Everything has stopped by then, so it
  returns at once.
- `main` never drops the runtime. gpui's threads outlive its loop, and one that
  still polls the connection would panic on a runtime that is shut down.
- **A Mac's menu** has Hide (Cmd-H) under the app's name, with Quit, "Open Another Bucket…"
  (Cmd-O) under File, and Minimize (Cmd-M) and Close (Cmd-W) under Window.

**The text boxes** are `text_box`'s, over the core's `LineBox`es: *The text box* and
what follows it.

### What the GUI adds

What the later parts of the GUI add to the core, each together with its caller.

```text
Input   += Text { text_box: BoxId, act: TextAct }   what an app's text box did to a text
Target  += To                                       the sheet's box
Flow    += Copy(String)                             put this on the clipboard
Config  += keymap: Keymap                           Terminal | Mac | Windows | Linux
BoxId    = Pattern | Limit | To
TextAct  = Paste(String)                            a paste, which `Input::Paste` makes of itself
         | Replace { range, text }                  put `text` in the place of a range
         | Select { anchor, head }                  the selection, or the cursor when they are equal
         | Undo | Redo                              from the menu; the keys are `Key`s
```

Positions count characters, as `LineBox::cursor` does. gpui counts bytes in some
calls and UTF-16 in others, and the box converts.

#### The text box

**The GUI's text box is our own, and the core's `LineBox` holds everything it
shows**: text, cursor, selection and undo. The box draws that and tells the core
what the person did. It has no copy of the text, so nothing has to be kept in step.
gpui-component's `Input` has its own text, cursor and undo, and can't hold a tab or
a line end, which a picked key can have.

The box keeps only what the core has no use for: the text an input method is
composing, how far the line is scrolled, the drag in progress and its open menu.

**It stands behind an interface that another box could fill**
(`s3glob-gui::text_box`):

```text
TextBox::new(read: Fn(&gpui::App) -> Option<Content>, tell: Fn(Out, ...)) -> TextBox
element(&Entity<TextBox>, Style, before: Option<AnyElement>, &FocusHandle) -> AnyElement
                                                     fills its frame; `before` is the bucket's name
TextBox::wants(&self) -> Wants                       which keys are to reach it by the platform
TextBox::settle(&mut self, &mut Window, &mut Context<TextBox>) -> Vec<Out>
                                                     what it holds that the core hasn't
TextBox::open_menu(&mut self, &mut Window, &mut Context<TextBox>)   for the menu's key

Content = { text, anchor, head, has_keys, types, can_undo, can_redo }
                                                     in, read at each use, never stored
Style   = { font, size, colours, the frame's padding, above, empty }
                                                     in; `above`: the mouse reaches it over a cover;
                                                     `empty`: the dim words of an empty box
Wants   = Every | Typing | Composing | Nothing       its menu is open | as usual | the same, and
                                                     it composes | after `settle`
Out     = Press                                      it was pressed, so it wants the keys
        | Replace { range, text } | Select { anchor, head }
        | Do(Copy | Cut | Paste | Undo | Redo | SelectAll)   its menu's
```

- `types` is false in the limit, whose digits are the core's keys because `q`
  is a command there. Then the box accepts no text from the platform.
- `page` turns `Out` into `Input::Text`, `Click(Target)` or a clipboard act. It is
  the only caller.
- **`page` settles before a key, before a press, and when the window loses the keys,
  and never while it handles an `Out`.** The box is being updated then, and gpui
  panics on a second update. `read` reads the `page`, so that isn't being updated
  either. The first two are plain callbacks: the listener for keys, and one of the
  window's for a press, before any element hears of it. (Not the root's own: under the
  sheet's cover that hears nothing.) The third, `observe_window_activation`, runs inside
  an update of the `page`, so it defers the call until after that. Closing the window
  settles too, or the answer to its question would go to the input method. `settle`
  returns what there is to tell, and `page` then applies it.
- No gpui input-method type, no `tui-input` type, no drag and no undo history shows
  outside. Out of the core come `LineBox::value`, `anchor`, `cursor` and `selection`.

**The checks.** What is in the module is private to it, so the compiler holds that.
What gpui and the toolkit offer everybody is held by clippy. Each allowed use has an
`#[expect]` with its reason: the box's, and those of the module `clipboard`.

| List | Names |
| --- | --- |
| `disallowed-methods`, input | `gpui::Window::handle_input`, `gpui::ElementInputHandler::new` |
| `disallowed-methods`, clipboard, all of `gpui::App` | `read_from_clipboard`, `read_from_clipboard_async`, `write_to_clipboard`, `read_from_primary`, `write_to_primary`, `read_from_find_pasteboard`, `write_to_find_pasteboard` |
| `disallowed-types` | `gpui::ElementInputHandler`, `gpui::UTF16Selection`; `gpui_component::input::{InputState, TextareaState, EditorState}`, `gpui_base::OtpState`; `gpui_component::clipboard::Clipboard`, a button that copies |

`TextareaState` has one user, the module `preview`, whose text is read-only.

The entries are `allow-invalid`, since most packages don't build gpui. clippy doesn't
see an `impl` of gpui's `EntityInputHandler`, but no such type takes input without
`handle_input`. `tui-input` is held by the lints of *Line editing*.

**What replacing it takes**, with the toolkit's `Input` as the example. `text_box`
is rewritten, and `clippy.toml`'s reasons with it. `page`, `draw`, the core and the
behaviour tests stay. The new box has a copy of the text, and all that keeps it in
step goes inside `text_box`:

| What it has to do | Where the interface has room for it |
| --- | --- |
| Give the core an edit and a selection before the key, press or click that follows them | `settle`, which `page` calls first each time, returns a list |
| Take the core's text, cursor and selection after each input | `read`, at each frame. It writes only what differs, and never while composing |
| Not report its own writes | compare with `read` before `tell` |
| Keep its focus where the core's is | `Content::has_keys`; it owns its focus handle and takes `element`'s as the way back |
| Leave every key but typing to the core | nothing to do: `page` stops them before its bindings |
| Leave undo and the clipboard to `page` | its menu tells `Do`. The toolkit's own Cut empties the clipboard with nothing selected |
| Show a text it can't hold (`\n`, `\r`, `\t`) | draw that text itself, read only. This is a loss no interface mends |

`settle` and a `Replace` with a range are there for our box too, so it pays nothing
for the table.

#### Typing and composing

**One function decides where a keystroke goes**, `page::route`. Both places of *In
the GUI* that hear of a key ask it: the interceptor, only to stop the key or let it
through, and then the listener, which does what the route says. Were both to act, each
key would count twice. The first row that fits is it:

| `Route` | When | Then |
| --- | --- | --- |
| `Close` | `keys::closes`: macOS, Cmd-Q and Cmd-W; Windows, Alt-F4 | the first two settle, then close; Alt-F4 is let through. A repeat is stopped |
| `Menu` | a box `wants` `Every` | let through: the menu's Up, Down, Enter and Esc are bindings |
| `Clip(Copy, Cut or Paste)` | `keys::clipboard` | *The clipboard* |
| `Palette` | macOS, Ctrl-Cmd-Space | `Window::show_character_palette` |
| `OpenMenu` | Windows and Linux, the Menu key or Shift-F10, and a box has the keys | settle, then `open_menu` |
| `Nothing` | macOS, Ctrl-C | nothing. It isn't copy's key there, and the core quits on it |
| `System` | `keys::is_systems` | let through |
| `Composing` | a box `wants` `Composing` and the core has no name for the key (`KeyCode::Other`), as for a dead key | stopped, and nothing done |
| `Typing` | `App::types_in_box(&Key)`, and the box `wants` `Typing` or `Composing` | let through: the platform composes it and gives the text back, as `Replace` |
| `Core` | any other | settle, then `Input::Key` |

**A key that is let through reaches the listener too**, unless a binding took it, as the
open menu's do. For `Menu`, `System` and `Typing` the listener does nothing.

**A repeat does nothing while a question is up, nor after the press that answered it**
(`Driver::drops_repeats`), whatever its route but the first two and `System`. The core
drops those that it gets. But the platform's text says of no key that it is held, so a
held `n` would answer and then be typed: the listener, which alone knows, stops the
repeat before the platform can type it.

**The keys stay inside the screen's element.** The menu has the window's focus while it
is open. It is drawn inside that element, no element around the screen's has a key
listener, and the focus goes back to the screen when the menu closes or a box loses the
keys. The box itself never has it: `handle_input` takes the screen's handle.

The clipboard, the palette and the menu come before `is_systems`, which on macOS is
every other chord with Cmd and on Windows is F10 with Shift too.

`types_in_box` says that the key's edit is `Insert` and the focus is on the pattern or
on To. A key that answers the question about quitting is not typing
(`input::answers`). If the app took a typed key itself, a dead key would be lost on
macOS and Windows, and so would macOS's accents on a held key.

| State | Event | Then |
| --- | --- | --- |
| Not composing | text from the platform | `Replace` the selection, or the range that the platform names |
| Not composing | empty text and no range, which Windows and Wayland send | nothing. It must not delete the selection |
| Not composing | text to compose | Composing. A range that the platform names is told as `Select` first |
| Composing | more text to compose | Composing, with the new text |
| Composing | empty text | Not composing. The core was told nothing, so the text and the selection are as before |
| Composing | text | Not composing; one `Replace` |
| Composing | the platform unmarks it, as gpui does at a press on macOS and Linux | Not composing; `Replace` with what there is |
| Composing | the route is `Core`, `Clip`, `Palette`, `OpenMenu` or `Close`; the window is closed; a press anywhere, with either button | Ending; `settle` gives `Replace` with what there is. Then the key or press acts |
| Composing | the window loses the keys | on Linux gpui cancels it first. Elsewhere `page` hears of it and settles, as above |
| Not composing | `settle` | nothing, and it stays so. Ending would keep the input method off for as long as an arrow is held |
| Composing | the box is no longer shown | dropped |
| Ending | text or a composition from the platform | nothing: it is the one that has just been settled |
| Ending | a typed key | the core's, as an `Input::Key` |
| Ending | the platform has asked and heard no | Not composing |

- **The core has nothing of a composition until it is done.** So it arms no
  debounce, cancelling needs no undo, and the whole is one undo step. The box draws
  it underlined in the selection's place, and answers the platform's questions as
  if it were in the text.
- A listing, a tick or a download can come between any two steps and changes
  nothing of it.
- **Ending is how the input method hears that the app ended its composition.** The
  box answers `accepts_text_input` with no until a whole frame of the platform's has
  gone by, since gpui asks at the end of one: two `on_next_frame`, and not a draw,
  which a key can also cause. Wayland then turns the input method off and on, and
  Windows has it finish. Without this the input method gives the same text again.
- The handler stays in place meanwhile. With none, Windows' finished text would go to
  the system's default, which sends it as characters that can come after the handler
  is back, and a key typed in that frame would be lost.
- **macOS and X11 don't ask**, so there Ending only drops what comes in it. Both end the
  composition themselves at a press. After a key that the input method didn't want,
  such as `C-k`, it may still give the text a second time later.
- **The menu opens on a settled text**, since a press or a key opened it. So its Undo
  takes back what was being composed, and Select all selects it too.
- **The box tells the platform when the caret has moved in the window**
  (`invalidate_character_coordinates`). gpui otherwise says so only when the box
  gets the keys, and the candidates' window stays there.
- Characters typed where no box has the keys, as over the results to start a glob,
  are the core's keys. Nothing composes them, so on Windows `^` then `e`
  types `^e` there.

#### Selection, undo and the kill buffer

These are `LineBox`'s, in the core, and every box has them. The TUI has no key
that selects or undoes, so nothing changes there.

| Event | Nothing selected | Something selected |
| --- | --- | --- |
| A move | moves | Left and Right go to the selection's start and end. The others go from the cursor. Nothing is selected then |
| Shift and a move | selects from the cursor | moves the head; the anchor stays |
| Text, typed or pasted | goes in at the cursor | takes the selection's place |
| A deletion of any kind | deletes what it says | deletes the selection and nothing more. The kill buffer stays |
| `Kill`, which is `C-k` in a window | deletes to the end. The text goes to the kill buffer, joined to a kill just before it, and to the clipboard, alone. At the end of the text it does nothing, and neither buffer nor clipboard changes | deletes the selection, which goes to the kill buffer and to the clipboard |
| `C-y` | inserts the kill buffer | takes the selection's place |
| Undo, redo | the text, cursor and selection of that step. Neither writes the clipboard or the kill buffer | the same |
| `replace`, `go_to_end` | puts another text in, and the cursor at its end; puts the cursor at the end | the same, and nothing is selected then |

**One undo step** is a stretch of typed characters, a stretch of Backspace, a
stretch of Delete, or any one other change: a word or line deletion, a cut, a paste,
a composition, a `C-y`, a picked key, a recalled glob. A move, a selection or any
other change ends a stretch. So does undo itself. A new change drops what could be
redone. `LineBox` keeps the last 100 steps. A single character that is pasted or
composed counts as typed, and joins a stretch of typing. Undo is an edit like any other: it arms
the debounce, and an emptied pattern clears.

**A box starts with its first text and no history**: `LineBox::new(text)`, for the
startup glob, the limit's number and To. Made empty and then filled, the first undo would
empty it.

**`C-k` reaches the clipboard through `Flow::Copy`.** `LineBox::apply` returns
`Applied::Killed(String)`, which is `Changed` with the text, and `LimitBox::apply` and
the sheet return what their box did in place of dropping it. `Driver::apply` gives the
text as `Flow::Copy` from any of the three boxes, after what a changed text does, and
`Screen::send` writes it with `clipboard::write`. `Kill` is not
`Delete(End)`, which Cmd-Delete is, and the terminal's `C-k`: neither writes a
clipboard. The TUI's match has the arm, and copies as its own `Flow::Copy` does; no
row of the terminal's makes one.

`Input::Text` goes to the box it names, wherever the focus is:

| Box | State | `Text` does |
| --- | --- | --- |
| Pattern | no sheet or preview open | acts; a changed text arms the debounce, or clears when it is empty |
| Pattern | a sheet open | nothing: the sheet is about the text in the box |
| Pattern, Limit | a preview open | nothing: no box has the keys |
| Limit | shown | keeps the digits of `Replace` and of `Paste`: `1,000` gives `1000` |
| Limit | hidden | nothing |
| To | the sheet open | acts |
| To | no sheet | nothing |
| any that acts | the text changed | a question and a refusal's words end, as for a key |
| any that acts | the text would be too long | nothing, and the hints' line says so |
| any | what it holds is a selection only | a question stays; the press that made it has ended one already |

A range past the end is cut at the end. `Input::Paste` does what `Text` with a `Paste`
does to the box that has the keys.

**To opens with its text selected** in the GUI, so typing replaces it and Left goes
to its start. In the TUI, which can't show a selection, it stays the untouched
text of *Downloading*, and Left moves one back from the end.

#### The keys

**There is one table, `EDITS`, and each row says which keymaps have it.** A row is a
key, its modifiers, an `Edit` and a set of keymaps. `Edit` is the core's own, over
`tui-input`'s requests:

```text
Edit = Move(To) | Delete(To) | Kill | Yank | SelectAll | Undo | Redo | Insert(char)
To   = PrevChar | NextChar | PrevWord | NextWord | Start | End
```

**Shift is a rule and not rows**: off the terminal, Shift with a key whose row is a
`Move` selects to there, unless that key with Shift has a row of its own. A letter
counts in lower case for it, so `C-S-e` selects to the end.

The clipboard's rows are `keys::clipboard`'s and not `EDITS`'s, since the core has no
clipboard.

macOS:

| Edit | Keys |
| --- | --- |
| Back, forward a character | Left, `C-b`; Right, `C-f` |
| Back a word | Alt-Left, `M-b`, `C-M-b` |
| Forward a word | Alt-Right, `M-f`, `C-M-f` |
| To the start | Home, Cmd-Left, `C-a`, Ctrl-Left, Cmd-Up, Alt-Up, Up, `C-p` |
| To the end | End, Cmd-Right, `C-e`, Ctrl-Right, Cmd-Down, Alt-Down, Down, `C-n` |
| Select to any of these | the same with Shift |
| Select all | Cmd-A |
| Delete a character back | Backspace, `C-h`, Shift-Backspace, Ctrl-Backspace |
| Delete a character forward | Delete, `C-d`, Shift-Delete |
| Delete a word back | Alt-Backspace, `C-w`, `C-M-Backspace` |
| Delete a word forward | Alt-Delete, Ctrl-Delete, `M-d` |
| Delete to the start | Cmd-Backspace, `C-u` |
| Delete to the end | Cmd-Delete |
| Kill to the end, and copy it | `C-k` |
| Put back what was killed | `C-y` |
| Undo; redo | Cmd-Z; Cmd-Shift-Z |
| Cut; copy; paste | Cmd-X; Cmd-C; Cmd-V |
| Emoji and symbols | Ctrl-Cmd-Space |

Windows:

| Edit | Keys |
| --- | --- |
| Back, forward a character | Left, `C-b`; Right, `C-f` |
| Back a word | Ctrl-Left, Alt-Left, `M-b` |
| Forward a word | Ctrl-Right, Alt-Right, `M-f` |
| To the start | Home, Ctrl-Home, Ctrl-Up, Up, `C-p` |
| To the end | End, `C-e`, Ctrl-End, Ctrl-Down, Down, `C-n` |
| Select to any of these | the same with Shift |
| Select all | Ctrl-A |
| Delete a character back | Backspace, `C-h`, Shift-Backspace |
| Delete a character forward | Delete, `C-d` |
| Delete a word back | Ctrl-Backspace, Alt-Backspace, `C-w` |
| Delete a word forward | Ctrl-Delete, Alt-Delete, `M-d` |
| Delete to the start | `C-u` |
| Kill to the end, and copy it | `C-k` |
| Undo; redo | Ctrl-Z; Ctrl-Y, Ctrl-Shift-Z |
| Cut; copy; paste | Ctrl-X, Shift-Delete; Ctrl-C, Ctrl-Insert; Ctrl-V, Shift-Insert |
| The box's menu | the Menu key, Shift-F10 |

Linux:

| Edit | Keys |
| --- | --- |
| Back, forward a character | Left, `C-b`; Right, `C-f` |
| Back a word | Ctrl-Left, Alt-Left, `M-b` |
| Forward a word | Ctrl-Right, Alt-Right, `M-f` |
| To the start | Home, `C-a`, Ctrl-Home, Ctrl-Up, Up, `C-p` |
| To the end | End, `C-e`, Ctrl-End, Ctrl-Down, Down, `C-n` |
| Select to any of these | the same with Shift |
| Select all | Ctrl-/ |
| Delete a character back | Backspace, `C-h`, Shift-Backspace |
| Delete a character forward | Delete, `C-d` |
| Delete a word back | Ctrl-Backspace, Alt-Backspace, `C-w` |
| Delete a word forward | Ctrl-Delete, Alt-Delete, `M-d` |
| Delete to the start | `C-u`, Ctrl-Shift-Backspace |
| Kill to the end, and copy it | `C-k` |
| Put back what was killed | `C-y` |
| Undo; redo | Ctrl-Z; Ctrl-Shift-Z |
| Cut; copy; paste | Ctrl-X, Shift-Delete, the Cut key; Ctrl-C, Ctrl-Insert, the Copy key; Ctrl-V, Shift-Insert, the Paste key |
| The box's menu | the Menu key, Shift-F10 |

- The whole line goes with `C-u` or Cmd-Backspace from its end, where the cursor
  is after typing, or with select all and Backspace from anywhere.
- **Windows has no key that puts back a kill**, since Ctrl-Y is redo there. Ctrl-V does
  it for `C-k`, and undo for the rest.
- On macOS Ctrl-Left and Ctrl-Right go to the line's ends and Ctrl-Backspace deletes
  one character, where the other keymaps have the word. The
  system often takes Ctrl-arrows itself, for its Spaces.
- **Down and `C-n` alone leave the box** (*The keys that are not the box's*), so their
  rows are for Shift: they select to the end. So do Up and `C-p` in To.
- Super-Left, Super-Right and Super-Backspace, which are Cmd's, become rows of macOS
  and the terminal only.
- On macOS, `M-b`, `M-f` and `M-d` keep Option-b, -f and -d from typing `∫`, `ƒ` and
  `∂`.
- **The terminal shares three of these rows**, which can only be meant one way:
  Shift-Backspace, Ctrl-Home and Ctrl-End. Terminals with the kitty protocol send
  Shift-Backspace apart from Backspace, so without its row a Backspace with Shift
  still held would be lost. The rest of the terminal's rows, its words, its `C-k` and
  its yank are its own.
- Left out: `C-t`; `C-o`, which goes back to the start screen; `C-l`, which lists the buckets there and previews a file from the results; `C-v`, which scrolls; PageUp and PageDown;
  Insert, which overwrites in GTK; Ctrl-Shift-A and `C-\`, with which GTK
  deselects. In one line they have no use, or nobody looks for them.
- **Left out for now**: on Linux, selecting text for the middle button to paste.

Where each system's keys are from:

| System | Source |
| --- | --- |
| macOS | [Apple's list](https://support.apple.com/en-us/102650); AppKit's own `StandardKeyBinding.dict`, from [two](https://gist.github.com/hym3242/8e8bc10a2fed8e55973c500f1798c234) [dumps](https://gist.github.com/firexcy/b5648c0740b679c5fe8fed8b7c767798) of macOS 13 that agree. Shift-Delete and Cmd-Delete are gpui-base's |
| Windows | [Microsoft's list](https://support.microsoft.com/en-us/accessibility/windows/keyboard-shortcuts-in-windows); its [edit control](https://learn.microsoft.com/en-us/windows/win32/controls/about-edit-controls); Shift-Delete, Ctrl-Shift-Z and Alt-Backspace from Qt's table |
| Linux | GTK 4's `gtktext.c`; the X11 rows of Qt's `qplatformtheme.cpp`. `C-a` is the user's choice, where GTK selects all |
| all | gpui-base 1.1.0's `input/base/state.rs`, which gave Up, Down and Shift-Backspace |

##### Words

**The core has one rule for what a word is, and a double click uses it too.** It is
`tui-input`'s: a Unicode word segment (UAX #29) with a character other than a space
or ASCII punctuation. In `logs/2024-*/a.gz` the words are `logs`, `2024` and `a.gz`: a
`.` between letters doesn't part a word.

`line_edit::word_at(text, character)` is the segment that a character is in, a word or
not: what a double press selects.

| The press is on | It selects |
| --- | --- |
| a word | the word |
| `/`, `*` or other punctuation | that one character |
| a space | the run of spaces |
| nothing, past the text's end | the last segment |
| the bucket's name before the text | the first segment |
| a box with no text | nothing |

Where a move forward stops is the system's:

| From the start of `logs/2024-*/a.gz` | Stops at | As in |
| --- | --- | --- |
| Terminal, Windows | `2024`, `a.gz`, the end: the next word's start | `tui-input`; Microsoft: "to the start of the next word" |
| macOS, Linux | after `logs`, after `2024`, the end: the word's end | Apple; GTK's `is_word_end` |

A move back stops at a word's start everywhere. **A deletion goes just as far as the
move does**, so on macOS and Linux `M-d` leaves the `/`. `tui-input` can't delete to a
word's end, so `LineBox` gives it the text up to there, has it delete to the end,
which fills its kill buffer as any kill does, and puts the rest back. `Kill` with a
selection does the same, from the selection's start to its end.

##### Where emacs and the system disagree

On macOS nothing clashes, since Cmd is the system's and Ctrl is emacs's. On Windows
and Linux Ctrl is both. **`C-a` and `C-y` are the user's choice for each system; the
others are emacs's.** Each is a row of `EDITS`, so another answer changes rows only.

| Key | Emacs's | The system's | Here | What that costs |
| --- | --- | --- | --- | --- |
| `C-a` | to the start | select all | Windows: select all. Linux: to the start | on Windows the start is Home; on Linux select all is Ctrl-/, a triple press or the menu, and Ctrl-A then typing doesn't replace the text |
| `C-y` | put back a kill | redo | Windows: redo. Linux: put back | on Windows no key puts back a kill that `C-k` didn't make; on Linux redo is Ctrl-Shift-Z |
| `C-k` | kill to the end | nothing common in a box | kill, and copy | what was on the clipboard is replaced |
| `C-w` | delete a word back | close the tab or window | emacs's | the app has one window and no tabs; Alt-F4 closes it |
| `C-f` | forward | find | emacs's | there is nothing to find with |
| `C-h`, `C-n`, `C-p`, `C-b`, `C-u` | back, down, up, and so on | replace, new, print, bold, underline | emacs's | the app has none of these |
| `C-d`, `C-e` | forward, the end | nothing common in a box; Qt has both on X11 | emacs's | none |
| `M-b`, `M-f`, `M-d` | words | the menu bar's letters | emacs's | there is no menu bar |
| Alt-Backspace | delete a word back | undo, in Windows' own edit control | emacs's | it deletes where a few expect undo; Ctrl-Z brings it back |
| Alt-Left, Alt-Right | words | back and forward in browsers and files | words, as GTK | none |
| `C-/` | undo | select all, in GTK | Linux: select all. Windows: nothing | none: `C-z` undoes |

##### The keys that are not the box's

| Key | Where | Does |
| --- | --- | --- |
| Tab, Shift-Tab | everywhere | go to the next and the previous control |
| Enter | pattern, limit, To | lists, raises the limit, starts the download |
| Esc | To | closes the sheet |
| Down, `C-n` | pattern, limit | go to the results, from anywhere in the text |
| Up, Down, `C-p`, `C-n` | To | go to the previous and the next field |
| Right | pattern and limit, at the end with nothing selected | goes to the next control |
| Left | limit, at the start with nothing selected | goes to the previous control |
| A digit | limit | goes in, as a key; no other character does, and `q` quits |

**Off the terminal these are for the keys with no modifiers** but Shift-Tab, and for
`C-n` and `C-p`. If they matched any, Cmd-Right pressed twice would leave the box for
the button, Cmd-Down would go to the results, and Shift-Right would leave a selection
behind. The TUI matches any, as its *Focus and keys* says.

#### The mouse and the drawing

- **The whole frame takes the press**, its padding and the bucket before the text
  included, not only the line of text. A press tells `Press`, then `Select`.
- **Two functions find the place**, and both use the one that draws the cursor:
  `gap_at`, the nearest place between two characters, for the cursor and the head;
  and `under`, the character that the mouse is on, for words. The nearest gap to the
  right half of a word's last character is after the word.
- A press puts the cursor at the gap; Shift-press moves the head; a double press
  selects the word under the mouse, and a triple one all.
- A drag selects from where it began. After a double press it goes by the words under
  the mouse, and the first word stays selected. Past an edge it goes on every 50 ms
  while the mouse rests there.
- **A drag ends** with the release, wherever that is; with any key; when the text
  changes by anything else; when the sheet opens or closes; when the window loses the
  keys; and with a move while no button is held, which is how a release that never
  came shows.
- The right button opens a menu, and so does Ctrl-click on macOS: Undo, Redo, Cut,
  Copy, Paste, Select all, each off when it can do nothing. Only Paste is always on:
  to know, the box would have to read the clipboard before anybody asked it to, for
  which macOS can ask the person, and another app may answer late. It tells `Press`,
  as the left one does, so its box has the keys, and moves the cursor there unless the
  press is on the selection. The menu's key opens it at the cursor. The box holds the toolkit's `PopupMenu` itself, so it knows
  when it is open; the keys are the menu's until it closes, and then the window's focus
  is the screen's again. It closes too when the window or its box loses the keys. A
  press that opens it calls `prevent_default`, since gpui
  gives the keys to what lies under a press, which is the screen. A press beside the
  menu closes it and reaches nothing under it. Like any press it also withdraws a
  question.
- **With the sheet open, To is the one thing that the mouse reaches.**
  `Click(Target::To)` is taken only then, and makes To the sheet's field; `takes_mouse`
  stays as it is for the rest. What catches To's presses is drawn over the cover
  (gpui's `deferred`), and all else under it. It is an element of its own, since one
  that is drawn later also leaves its place in the order that is read aloud.
- A right press opens the menu and leaves a question as it is, as in the TUI. Until the
  menu closes the keys are the menu's and not the question's.
- **Every character is drawn, by `fit::drawn`**, with a mark for one that isn't
  seen. Places are on the graphemes of that text, so the cursor stands on either
  side of a mark, a wide character or a letter with its accent, and never inside.
  gpui's own `closest_index_for_x` doesn't do for either function: it puts a press
  anywhere on the last character after it.
- The line scrolls as little as shows the caret, and leaves no gap at its end.
- In right-to-left text the caret is drawn at the run's left edge and not beside its
  character. Editing is right; only the place is wrong.

#### The clipboard

| Act | Where the keys are | Does |
| --- | --- | --- |
| Copy | a box with a selection | copies it |
| Copy | a box with nothing selected | nothing: the clipboard stays as it is |
| Copy | the results, their selected row on screen | copies that row's key, character for character |
| Copy | an open preview | copies what is selected of its text; with nothing selected, nothing |
| Copy | anywhere else | nothing |
| Cut | a box with a selection | copies it, then deletes it |
| Cut | anywhere else | nothing |
| Paste | anywhere | sends the clipboard's text as `Input::Paste` (*A paste, and how long a text is*) |
| `C-k` | a box | *Selection, undo and the kill buffer* |

`App::copied` decides what is copied, for the key and the menu, but for an open preview's text,
whose selection the window has (`Preview::selected`). Ctrl-C copies on
Windows and Linux and Cmd-C on macOS. Neither quits, and Ctrl-C on macOS does
nothing. All of it goes through the module `clipboard`, `write` and `read`, the only
code that reaches the clipboard. The clipboard's keys settle a composition first, as any other does.

#### What the trial showed

It ran the box in gpui's test window and in a real one under sway, with a Wayland
input method that spoke the protocol. It never lands.

- Composing, changing, committing and cancelling work, with a listing and a download
  sending updates between the steps, and with an actual input method.
- Dead keys work in the real window on Wayland: `´` `e` gives `é`, `´` `q` gives `´q`.
- With the key left to the platform, Windows' dead keys should work too, by gpui's
  source: it hands over `^` with `prefer_character_input` set, and Windows composes it
  once the app lets it by.
- After the app ended a composition of `ab`, the input method gave it again, and the
  box had `aabb`. With no handler for a frame it didn't, but the first of two letters
  typed at once was lost. With *Ending* neither happened.
- The candidates' place stayed where the caret had been until the box said that it
  moved. A press in the frame's padding did nothing.
- The core's selection and undo changed none of the TUI's tests.
- The toolkit's menu works by keys and by mouse, and To's box takes a press and the
  menu over the cover.

**Only a real machine can show**: on macOS, a composition when the window loses the
keys, accents on a held key, and the candidates' place; on Windows, dead keys and AltGr
end to end, Ending, and an input method when the window loses the keys; on macOS and
X11, whether a composition that a key ended is typed twice.

#### What holds it

| Rule | Decider |
| --- | --- |
| Which key is which edit, for which system | `line_edit::EDITS` and `request(&Key, Keymap)` |
| Where a keystroke goes | `page::route`, a closed enum |
| Whether a key is the platform's to type | `App::types_in_box` |
| What a word is, and where a move by word stops | `line_edit::word_at`, `line_edit::word_stop` |
| What of a paste goes in, and how long a text may get | `LineBox::act`, for `Paste`, and `LineBox::edit` |
| Which box a paste goes to | `App::box_with_keys` and `Start::box_with_keys` |
| What goes to the clipboard | `App::copied` for a copy or a cut, `Preview::selected` for a copy from a preview, `Applied::Killed` for `C-k` |
| What an act does to a text, its selection and its history | `LineBox::apply`, `act` and `replace` |
| Which box an act reaches | `Driver::apply`, by the table above |
| Which key leaves a box, or acts in place of editing it | `input::leaves_box`; what it then does, `handle_key` and `handle_sheet_key` |
| Which chords are the clipboard's | `keys::clipboard` |
| Where a character is drawn, the gap nearest the mouse and the character under it | `text_box`, by `fit::boundaries` and `fit::cursor_byte` |

| Invariant | Test | The fault it catches |
| --- | --- | --- |
| Every row of each system's tables does what it says, and with Shift where the table says so | `every_key_does_as_on_its_system`: native key events, for the three systems on any machine (gpui's `set_platform_info`), in the pattern, the limit and To. It runs over `EDITS`, and a second list, written by hand from the sources, must have the same rows. The other keys have tests of their own: `the_clipboards_keys_do_as_on_their_system`, `a_macs_palette_has_one_chord`, `the_menus_keys` and `the_keys_that_leave_a_box_do_so_alone`; and `the_connected_screen_has_its_systems_keys` has the keymap of a window that connected | a row that another route, a crossing key or `is_systems` swallows; a standard key that nobody entered |
| No character is lost, moved or changed but by an edit that names it | `a_box_is_its_model`, below | a wrong UTF-16 position; a selection that outlives its text |
| What is being composed never reaches the core before it is done, reaches it once, and cancelling leaves no trace | the same test asks the core after each step, with a listing's inputs between | a debounce that lists half a word; text given twice |
| The clipboard changes only by a copy, a cut or `C-k` that has something to copy | the same test compares it after each step | an empty cut; an undo that copies |
| Undo to the first step gives the oldest text kept, and redo the last | the same test, at its end | a change that `keep` didn't see |
| No text gets longer than 4,096 bytes by an edit, a refused edit changes nothing and is said, and a longer text of the program's can be shortened | `an_edit_past_the_limit_is_refused_whole`: a key, a paste, `C-y` and a `Replace`; `a_longer_text_of_the_programs_can_be_shortened`; `a_text_that_is_too_long_is_refused_with_words`, in the driver's boxes; `a_text_that_is_too_long_is_said_so`, on the start screen | an edit that goes past `LineBox::edit`; characters counted for bytes; an argument that is cut |
| A paste, as the app gets it, is only text: no line end, tab or letter of it is a key | type: it is an input of its own, and no `Key`. `a_paste_is_put_on_one_line`; `a_paste_is_text_for_the_box_with_the_keys`, with a question up too; `a_paste_in_the_sheet_is_tos`; `a_long_paste_is_read_to_its_end`, on a real terminal | an app that takes a paste apart into keys |
| A box that has just opened has nothing to undo | `a_new_box_has_no_history`: To, the limit and the startup pattern | a box made empty and then filled |
| The cursor is in view, and a press on a drawn character puts it beside that character; a double press on either half selects the word it is in | `the_cursor_is_where_it_is_drawn`, for every place in the texts below | gpui's rounding at the last character; a word taken from the nearest gap |
| The platform knows the caret's place, and that a composition was ended | `the_platform_hears_of_the_box`: the box asks gpui once for each move, and accepts no text from `settle` until two platform frames have begun | candidates at an old place; an Ending that a draw cuts short |
| The TUI's boxes edit as before, but for the three rows | `line_editing_keys_do_what_they_say`, whose only new rows are those | a row given to all keymaps by mistake |
| Nobody reaches past the interface | rustc and clippy, above | a second handler, or a second reader of the clipboard |

`a_box_is_its_model` compares a window with a string, two positions, a list of past
ones, a kill buffer and a clipboard, after each random step. The texts have a tab, line
ends, a zero-width space, U+202E, U+2028, and wide and combining characters. The steps
are keys, typed text, compositions, presses, double presses and drags in each box, To
included, pastes, undo, picks and `C-k`. With the sheet open a press on the pattern or
the limit changes nothing. These steps end something half done: the menu opening,
acting and closing; the sheet opening and closing; the focus moving; the app ending a
composition, with the platform giving it again; a release that never comes; and the
window losing the keys.

Closing is not a step, since little can follow it.
`a_held_key_types_nothing_into_a_question_or_its_answer` has a close that asks, and
`what_is_half_done_ends_with_the_app` a signal. A drag past an edge needs a clock and
has `a_drag_past_an_edge_goes_on_until_it_ends`.

The behaviour tests go by the window's native events and by what the core holds
after them, and never look into the box, so they would judge another one. gpui lets no
test reach the window's input handler, so `text_box::testing` has the one door for
compositions: compose, commit, cancel. A new box brings its own.
`Content` and `Out` are in it too, so what a frame shows can be read back.

#### Large results

Nothing is built for them. Measured in an optimised build over 1,000 and 1,000,000
rows: a frame, a key, the open sheet and 1,000 more matches take the same at both,
since only the rows in view are made. A row takes about 200 bytes. What grows, at
a million:

| What | How long the window stands still |
| --- | --- |
| Enter in the sheet, which copies and queues every object | a quarter of a second, before a download of many minutes |
| A million matches in one batch, as discovery can send | up to 300 ms, once, at the end of a listing of a thousand pages |
| A replaced query's million matches that nobody had read | a quarter of a second. The loop reads far faster than S3 lists, so they don't pile up |
| Dropping the rows, stopping the download | under 100 ms |

Splitting the batches, or dropping and queueing in tasks, would each add a
lifecycle to save a pause that few would see once.

#### Which program runs, and what holds the crates apart

| Rule | Decider |
| --- | --- |
| Which program `s3glob gui` runs | `gui::program`, in the root package |
| What To starts as | `launch::first_to`, in `s3glob-gui` (*Downloading § The sheet*) |

| Invariant | Enforced by |
| --- | --- |
| The command line's packages hold no gpui | `precise-builds`; `no_terminal_crate_is_under_the_core`, from `s3glob` |

#### What differs in the GUI

What someone who knows the TUI may trip over. It is no list to keep complete: a new difference
needs no row and no reason. The wheel is no difference: in both it leaves the selection.

| Where | TUI | GUI by default |
| --- | --- | --- |
| Ctrl-C | quits at once | the platform's own: it copies on Windows and Linux, as Cmd-C does on macOS, and never quits. *The clipboard* says what it copies |
| A letter with Cmd, on macOS | a terminal that sends it has `q`, `r`, `j` and `k` do as they do alone | the system's: Cmd-Q closes the window, and what is no menu's does nothing |
| The clipboard's keys while a question is up or a mark was refused | any key withdraws it, and Ctrl-C quits | they leave it there: they are no key of the core's |
| Keys in a text box | emacs's and a shell's, and what terminals send for each system's | each system's own too, by *The keys*: selecting, undo, the clipboard |
| To, when the sheet opens | its text is replaced by typing, Left moves back from its end, and Backspace deletes a character there | the same text is selected, so Left goes to its start and Backspace deletes it all |
| What To starts as | `.` | the same, or the Downloads folder's whole path in an app that was not started from a command line (*Downloading § The sheet*) |
| Down, Right and Left that leave a text box | with any modifiers | with none |
| A copied key with a character that isn't drawn | has `�` for it, as on the screen | has the character |
| A dead key, on Windows | the terminal composes it | composes in a text box. From the results `^` then `e` starts a glob with `^e` |
| `C-k` in a text box | fills the kill buffer | also copies what it took |
| Going back to the start screen | Ctrl-O, or a click on the status frame's border | a button beside the pattern box; its key is Ctrl-O, and on macOS Cmd-O, by a menu |
| Answering a question by the mouse | a click on the words that say so. "clear 3 marks?" has none for no: a press anywhere else keeps them | two buttons |
| Closing the window | no such thing; the terminal's end stops downloads | asks while a download runs, as `q` does |
| A held key while a question is up | does nothing. An answer by the key that asked takes 100 ms, since a terminal's repeat looks like a press (*Focus, `d`, `x` and `q`*) | does nothing, and a second press answers at once, but under X11 it is as in a terminal |
| A key held as the start screen becomes another | acts there, since a repeat is a press | does nothing until a key is pressed, but under X11 it acts, for the same reason |
| What the start screen says | "↓: recent"; a helper "may ask you for something" | in the box also "click: open one", but for a refusal that names a control; on an option with choices also "q quit"; a helper "may open a window or a browser page" |
| A row of the start screen under the mouse | nothing shows it | outlined |
| A click on the start screen's button | the press | the press and the release on the same word |
| The second press of a double click that opened a bucket | focuses what it is on | dropped |
| Selecting result text with the mouse | drag, copied on release | none at first; the copy key copies the selected row's key |
| A click in a text box | focuses it | also puts the cursor there; dragging, double and triple click select |
| Pasting, in a terminal without bracketed paste | arrives as keys, line ends included | is text, as in any other terminal |
| Keys only a terminal has (Meta apart from Alt) | bound | absent |
| More rows than fit | "… and N more" | a scrollbar |
| A key too long for its pane | cut at a column with `…` | cut at a pixel with `…` |
| The mouse under an open sheet | does nothing | reaches To's box and nothing else; clicking the other fields needs a `Target` for each |

**What later work asks of the core.** *The start screen* has its own part of it.
`progress`, the message level and `stderr_capture` are one per process: the GUI hides
progress and sends log lines to a file or its own view. That doesn't change `app`.

#### Its first commits

All are in. Each adds to the core only what it calls.

1. The `s3glob-gui` package and `s3glob gui`: a window, the loop, the results and
   the native key map; `precise-builds`, the package's `publish` and `release`
   settings, its CI job, and the gpui half of the `Cargo.lock` test.
2. The text boxes, in two: the core's `Keymap`, `Edit`, selection, undo,
   `Input::Text`, `Target::To` and `Flow::Copy`, with the terminal's three new rows;
   then `text_box`, `page::route`, the clipboard, the menu and the lints.
3. Scrolling and clicks: `ScrolledTo`, `count_line`, elements keyed by `RowRef`.
4. Ending: `Close`, the stop signals, the quit hook, a Mac's menu.

## TUI

`s3glob tui` is the interactive surface for humans: type a glob, watch
what matches, download the matched set.

```text
s3glob tui [<bucket>[/<glob>]] [global flags]
```

Without an argument it opens on *The start screen*, where a bucket is typed or picked.

The argument takes the forms `ls` and `dl` take (`bucket/glob`,
`s3://bucket/glob`) and also a bare bucket (`bucket`, `bucket/`,
`s3://bucket`, `s3://bucket/`). `options::split_pattern` is the one
function that splits it, for every command and the GUI; `ls` and `dl` refuse
a bare bucket without a `/` after it. A non-empty glob is the pattern
box's first text and is issued at once (row 38).

The global flags set the queries' `GlobOptions` and `ErrorPolicy`, as
they do for the daemon. The prefix limit is the one option that can
change while the TUI runs, and only upwards (*The limit control*).
`main` connects a bucket that is given (so a missing bucket or bad credentials are
reported on the normal screen, before the TUI opens), builds one `Cache`
over it with the wall clock, and awaits `tui::run` inside its
`block_on`. The TUI owns one `Session` over that cache with
`Supersession::CancelPrevious`. It downloads what a query matched
through the code `dl` runs on (*Downloading*).

### Layout

```text
┏ Pattern ━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━ Help: F1 ┓┌──────────┐
┃ s3://bucket/<glob>                                  ┃│ Download │
┗━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━┛└──────────┘
┌ Results: <glob> · 42 ────────────────┐┌ History ────────────────┐
│   date   size   key                  ││ logs/2026-*/*.gz        │
│ * date   size   key                  ││   42 matches · 3m ago   │
│ … and 17 more                        ││ logs/**                 │
│                                      ││   9 matches · incomplete│
└──────────────────────────────────────┘└─────────────────────────┘
┌ s3://bucket ────────────────────────────────────── ◂ Back: Ctrl-O ┐
│ query state                    cache 1.2 MB · listed 3m ago       │
│ key hints for the focused control                                 │
└───────────────────────────────────────────────────────────────────┘
```

- The Download button sits to the right of the pattern box at the same
  height, so it adds no row. It is always a Download button, and
  opens the download sheet, which takes the results pane's area while it
  is open (*Downloading*). A preview of a file takes both lists' area (*Previewing a file*).
- When the current query stopped at the prefix limit, the limit control
  sits between the two at the same height, `LIMIT_WIDTH` (22) columns
  wide (*The limit control*). The pattern box gives up the width: on 80
  columns it keeps 46, and shows what fits (*The pattern box*). So the
  control moves nothing but the pattern box's right edge: the button, the
  rows and the panes' heights stay as they were. `render::layout` takes
  the `LimitShown`; `LIMIT_WIDTH` fits both borders' words for a limit of
  nine digits.
- Results fill the middle, a marked file with `*` before it and the marks'
  count on the bottom border (*Marking files*); history is a fixed-width
  pane to their right, two lines per entry (*History § The pane*).
- The status block is one status line (query state left, cache size and
  listing age right) and one line of key hints, or of what was copied
  while copied text is highlighted (*The mouse § Copying*), or of why a
  row can't be marked (*Marking files*). A download's
  progress and result, and the questions `q`, Esc and Ctrl-O ask, are on the status
  line, so they show beside either; on the second line the copy notice wins.
- The status block's title is the bucket, and what was changed of how it is asked and
  what a glob matches there: "s3://bucket · region garage" (*The options*). At the right
  end of the same border is "◂ Back: Ctrl-O", which a click goes back by
  (*Back from an open bucket*). `render::layout` gives its cells as `Areas::back`.
  It isn't drawn under the open sheet or a preview, which Esc closes first.
- A key or glob too long for its pane ends in `…` (*The mouse § What is
  selectable*).

### Focus and keys

Keys go to the focused control, which draws a thick border; without
colour, focus is still visible. There are five controls, `Focus`'s
variants: the pattern box, the Download button, the limit control, the
results and the history. The limit control is there only while
`App::limit_box()` says so (*The limit control*).

**The focus order.** `Focus::next(LimitShown)` and
`Focus::prev(LimitShown)` are the Tab order, each an exhaustive `match`
with no `_` arm:

| Focus | `next()` | `prev()` (Shift-Tab) |
| --- | --- | --- |
| `Pattern` | `Download` | `History` |
| `Download` | `Limit` when shown, else `Results` | `Pattern` |
| `Limit` | `Results` | `Download` |
| `Results` | `History` | `Limit` when shown, else `Download` |
| `History` | `Pattern` | `Results` |

So the order reads the screen left to right, top to bottom, except that
the limit control comes after the Download button it is drawn to the left
of, and `prev` undoes `next`. The control appears by itself, when a
stop's event arrives. **Tab from the pattern box therefore always reaches
the Download button**: Tab, Enter there is the download gesture, and a
control slipping in between would turn it into a raise, which can't be
taken back. **Shift-Tab moves `prev()` from every control, so it
visits every one shown.** Tab moves `next()` from the pattern box, the
Download button, the limit control and the history. In the results Tab
picks the selected match (*Picking a match*), because drilling into a
tree with Down and Tab is the results' main use, and Tab is the key a
shell user expects to complete with. So Tab alone never leaves the
results; Shift-Tab, Right (to the history), Up on the first row and
Enter (both to the pattern box) do.

The arrow keys also cross controls, but only where they have no other
use. Down in the pattern box moves to the results with the first row
selected; Up on the first row of the results moves back, and the pattern
box keeps the cursor where it was, since leaving it changes nothing in
it. Left and Right between the controls of the top row follow the Tab
order, through the same `next()` and `prev()`: Right at the end of the
pattern's text moves to the Download button, and Left there moves back
(inside the text the arrows move the cursor). While the limit control
shows, Right on the button moves to it, Left at the start of its text
moves back to the button, and Right at the end moves on to the results.
Down from the limit control goes to the results too, as from the pattern
box.
Right in the results and Left in the history cross between those two,
which sit side by side (up and down move the selection there). Every
control is focusable whatever it shows: an empty results or history pane
takes focus, and its moves do nothing; Up in an empty results pane
returns to the pattern box, since its selection is the first row.

**The history is reached** by Shift-Tab from the pattern box (one
step, as before) or Right from the results. Tab alone no longer reaches
it, since the results come before it in the order and keep Tab; Tab,
Tab from the pattern box lands in the results (one more Tab while the
limit control shows), and Right finishes the trip.

**Keys.** `input::handle_key(focus, pattern, limit, panes, key)` is
the one decider for what a key does. It moves the focus and returns a
`KeyOutcome` for what the key asks of the driver. While the download sheet
is open, every key goes to `input::handle_sheet_key` instead
(*Downloading § Keys in the sheet*), while a preview is, to `input::handle_look_key`
(*Previewing a file*), and while the help is, to `help::handle_key`, which moves no focus
(*The help*). The first three and `input::handle_click`
(*The mouse*) are all that can move the focus. `pattern` is the pattern box's
`LineBox` (*Line editing*), and
`limit` the limit control as an `Option<&mut LimitBox>`, `None` while
hidden. `panes` is a `Panes { results_at, results, history }`, what the panes
hold as far as a key's meaning turns on it. `results_at` is a `ResultsAt`,
`FirstRow`, `Below` or `OffScreen`: `FirstRow` when the results' selection is
on the first row or there are no rows, and `OffScreen` when the wheel has left
the selected row outside the window, the first row included. `results` is a
`ResultsShow`, `Search` or `MarkedList`, and `history` a `HistoryAt`, `Query`
or `Marked`, for the selected entry (*Marking files § The marked list*), or
`OffScreen`, whichever that entry is. The driver makes it on
each call (`QueryView::panes`), since `handle_key` holds no query state; its
fields are enums rather than `bool`s, so a call site cannot pass
one the wrong way round unseen. `focus` is the `StoredFocus` (*The limit
control*).

| Key | Focus | Focus becomes | `KeyOutcome` |
| --- | --- | --- | --- |
| Ctrl-C | any | unchanged | `Quit(Now)` |
| Ctrl-O, with no other modifier, except with a Mac's keymap | any | unchanged | `Leave`: goes back to the start screen, or asks first (*Back from an open bucket*) |
| `n` or `N`, while `q`'s or Ctrl-O's question is asked | any | unchanged | none: the question goes, and `handle_key` isn't asked (*Downloading § Focus, `d`, `x` and `q`*) |
| `y` or `Y`, while Ctrl-O's question is asked | any | unchanged | none: `Driver::apply` goes back, and `handle_key` isn't asked |
| F1, with no modifier but Shift | any | unchanged | `OpenHelp(Patterns)` (*The help*) |
| `?`, with no modifier but Shift | `Download`, `Results`, `History` | unchanged | `OpenHelp(Keys)`. In the pattern box it is text |
| a key that acts on the selected row (below), that row off screen | `Results`, `History` | unchanged | `Show(pane)`, and nothing else: the rows below don't apply |
| Tab | `Results` | unchanged | `Pick(Then::Run)` |
| Tab | `Pattern`, `Limit`, `Download`, `History` | `next()` | `Nothing` |
| Shift-Tab (`BackTab`) | any | `prev()` | `Nothing` |
| Down, with any modifiers | `Pattern`, `Limit` | `Results` | `Move(Pane::Results, Home)`: the first row is selected |
| Right, with any modifiers, cursor at the end of the text | `Pattern`, `Limit` | `next()`: `Download`, `Results` | `Nothing` |
| Left, with any modifiers, cursor at the start of the text | `Limit` | `prev()`: `Download` | `Nothing` |
| Enter, `LimitBox::raised` is `Ok(n)` | `Limit` | `Pattern` | `Raise(n)` |
| Enter, `raised` is `Err` | `Limit` | unchanged | `Nothing`: the control already shows the reason |
| `q` | `Limit` | unchanged | `Quit(Ask)`: the box takes only digits |
| a digit, or another key the line-editing keymap binds that inserts no character | `Limit` | unchanged | `Nothing`: the box's text or cursor changes, and no debounce is armed, so a half-typed limit never runs |
| any other key | `Limit` | unchanged | `Nothing` |
| Enter | `Pattern` | unchanged | `RunNow` |
| a key the line-editing keymap binds (*Line editing*) | `Pattern` | unchanged | `Edited` when the text changed, `Nothing` when only the cursor moved or the edit had nothing to act on |
| any other key (Up, PgUp, PgDn, a function key but F1, an unbound Ctrl or Alt chord) | `Pattern` | unchanged | `Nothing` |
| Left | `Download` | `prev()`: `Pattern` | `Nothing` |
| Right, the limit control shown | `Download` | `next()`: `Limit` | `Nothing` |
| `q` | `Download`, `Results`, `History` | unchanged | `Quit(Ask)` |
| Enter, the pattern non-empty | `Download` | unchanged | `OpenSheet`, from `handle_click(Click::Download)`, as a click gives (*The mouse*) |
| Enter, the pattern empty | `Download` | `Pattern` | `Nothing`: a glob is what is missing |
| any other printable character, with no modifier but Shift | `Download` | `Pattern` | as in the results, so `Edited` |
| any other key | `Download` | unchanged | `Nothing` |
| Space, with no modifier but Shift | `Results` | unchanged | `Mark(ToggleAndDown)` (*Marking files*) |
| Down or Up with Shift and no other modifier, whatever `results_at` is | `Results` | unchanged | `Mark(RunDown)`, `Mark(RunUp)` |
| Esc | `Results` | unchanged | `Back` (*Marking files*, E1 to E5) |
| any other Up, or `k`, `results_at` is `FirstRow` | `Results` | `Pattern` | `Nothing` |
| any other Up, or `k`, with `results_at` `Below` or `OffScreen`, any other Down, `j`, PgUp, PgDn, Home, End | `Results` | unchanged | `Move(Pane::Results, m)` |
| Enter | `Results` | `Pattern` | `Pick(Then::Edit)` |
| Right | `Results` | `History` | `Nothing` |
| `p`, with no modifier | `Results` | unchanged | `Look`; `Nothing` with no row (*Previewing a file*) |
| `d`, `ResultsShow` is `MarkedList` | `Results` | unchanged | `OpenMarkedSheet` |
| `d`, `Search`, the pattern non-empty | `Results` | unchanged | `OpenSheet` |
| `d`, `Search`, the pattern empty | `Results` | `Pattern` | `Nothing` |
| any other printable character, with no modifier but Shift | `Results` | `Pattern` | the cursor goes to the end and the character is inserted there, so `Edited` |
| any other key | `Results` | unchanged | `Nothing` |
| Up or `k`, Down or `j`, PgUp, PgDn, Home, End | `History` | unchanged | `Move(Pane::History, m)` |
| Left | `History` | `Results` | `Nothing` |
| Enter, `HistoryAt` is `Marked` | `History` | `Results` | `ShowMarked` |
| Enter, `Query` | `History` | `Pattern` | `Recall` |
| `r`, `Marked` | `History` | unchanged | `Nothing`: it is no query |
| `r`, `Query` | `History` | unchanged | `Rerun` |
| `d`, `Marked` | `History` | unchanged | `OpenMarkedSheet` |
| `d`, `Query` | `History` | unchanged | `OpenSheetForEntry` |
| `x` | `History` | unchanged | `CancelDownloads` |
| any other printable character, with no modifier but Shift | `History` | `Pattern` | as in the results, so `Edited` |
| any other key | `History` | unchanged | `Nothing` |

**No key acts on a selected row that is off screen.** The wheel moves the
window and leaves the selection (*The mouse § The wheel*), so the row can be
anywhere. A key that acts on it then only brings it back into the window, and
the next press does what the key does. A key that moves the selection does so at
once, from the selected row and not from the window, and shows the row it lands
on: moving harms nothing. Any other key acts as ever.

| Key, the pane's selected row off screen | In the results, a search's or the marked list | In the history |
| --- | --- | --- |
| Up, Down, `k`, `j` | moves one from the selected row and shows the row it lands on. Up on the first row shows that row, and doesn't leave for the pattern box | the same, by entries |
| PgUp, PgDn | moves a page from the selected row, wherever the window is, and shows the row it lands on | the same |
| Home, End | selects the first or the last row and shows it | the same |
| Space | shows the row; marks nothing | text |
| Shift+Down, Shift+Up | shows the row; marks nothing and doesn't move, since a run marks the row it starts on | moves, as without Shift |
| Tab | shows the row; runs nothing | `next()` |
| `p` | shows the row; fetches nothing | text |
| Enter | shows the row; the focus stays | shows the entry; the focus stays |
| `r` | text | shows the entry |
| `x` | text | shows the entry; cancels nothing |
| `d` | as ever: it is about the search or the marks, and with an empty pattern it goes to the pattern box. The window stays. The sheet's "selected row" shows the key it means, whole or its end, before Enter takes it | shows the entry; opens nothing |
| Esc, `q`, Ctrl-C, Ctrl-O, Shift-Tab, Left, Right, text | as ever; the window stays | as ever; the window stays |

`handle_key` decides it in one place, after its `match`:
`KeyOutcome::needs_row(&self) -> Option<Pane>` is an exhaustive `match` that
says which pane's selected row an outcome acts on. When that pane
is `OffScreen`, `handle_key` puts the focus back and returns `Show(pane)`
instead. An outcome that needs a row has changed nothing but the focus by then:
the text is the driver's to change (rows 31, 33, 35, 36 and 41). The `match`
reads `HistoryAt::OffScreen` as `Query`, whichever the entry is, so Enter, `r`,
`d` and `x` give the four outcomes below, each of which needs the row.

| `KeyOutcome` | `needs_row` |
| --- | --- |
| `Pick`, `Look`, `Mark(ToggleAndDown)`, `Mark(RunDown)`, `Mark(RunUp)` | the results |
| `Recall`, `Rerun`, `OpenSheetForEntry`, `CancelDownloads` | the history |
| every other | none |

`ShowMarked` never comes from an entry off screen, and `OpenMarkedSheet` only
from `d` in the marked list, which is about all the marks: the history gives
them for `HistoryAt::Marked` alone. `Mark(Toggle)` needs no row, since only a
click gives it and a clicked row is on screen. Neither does a `Move`:
`Scroll::moved` counts from the selected row and shows the result. Up on the
first row needs no rule of its own: `results_at` is `OffScreen` and not
`FirstRow`, so it is a `Move`, which stops at the first row and shows it.

`m` is a `Move`: `Up`, `Down`, `PageUp`, `PageDown`, `Home` or `End`
(*Results and history scrolling*). `Then` is `Run` or `Edit`. An empty
history is `HistoryAt::Query`. Enter moves focus to the pattern even from an
empty history, and from results with nothing to pick; the recall and the pick themselves are the driver's (rows 31, 32 and
35–37 of the query table). Down from the pattern box always selects the
first row, wherever an earlier visit left the selection.

**Modifiers.** The text boxes' crossing keys, Down, Right at the end of
the text and, in the limit control, Left at the start, match whatever
modifiers come with them, as `handle_key` already matched Right before
028: no line edit binds Down with any modifier, and a modified Right at
the end of the text has nothing left to move over (Ctrl-, Alt- and
Super-Right at the end all cross to the next control). The line-editing keys
match their modifiers exactly (*Line editing*).

`Edited` means the pattern's text differs after the key from before it:
`LineBox::apply` compares the two, so a key that only moves the cursor,
or a delete with nothing to delete, never arms the debounce. In the
pattern box `q`, `j`, `k`, `r`, `d`, `p` and `x` are part of a glob. Outside
it the characters that the focused control's table rows name are commands
(Space is one in the results alone), and any other printable character moves
focus to the pattern box and is typed there: typing starts a new ls. The
limit control ignores it instead. On the Download button only `q` is a
command. A glob that begins with a command character needs Shift-Tab or Up
first. Ctrl and Alt chords in the results and the history do nothing: they
are line edits only where there is a line.

**Key hints.** The status block's second line, but for the notice of a
copy and a refused mark, is declared per focus as
data: `input::hints(Focus, LimitShown) -> &'static [Hint]`, joined with
" · " by `render`. A `Hint` is `{ keys: &'static [KeyClass], words:
&'static str, to: Option<Focus> }`: the key classes it names, its words
and, when the words name a control as where the key goes, that control.
`KeyClass` is in `app::input`, declared with its list by one macro, with
`KeyClass::example(self) -> Key`, a representative key. So a hint
names keys, and `key_table_is_exhaustive` checks every hint through
`handle_key`, under both `LimitShown` values and every value of `Panes`:

- with `to: Some(control)`, each example key leaves focus on that
  control;
- with `to: None`, each example key moves focus, returns an outcome other
  than `Nothing`, or, in the limit control, changes the box's text (Enter
  is tried with a text `raised` accepts).

A hint for a key the table drops, one shown in the wrong focus, or one
that names the wrong control for what is shown, fails. The words, with
`to` after an arrow:

| Focus | Hints |
| --- | --- |
| `Pattern` | "type a glob" (`Char`) · "Enter: list now" · "↓: matches" ⇒ `Results` · "Tab: Download" ⇒ `Download` · "Ctrl-C quit" |
| `Limit` | "Enter: raise, rerun (more requests)" · "type: edit" (`Digit`) · "Tab: results" ⇒ `Results` · "q quit" |
| `Download`, control hidden | "Enter: download" · "←: pattern" ⇒ `Pattern` · "Tab: results" ⇒ `Results` · "type: new glob" · "q quit" |
| `Download`, control shown | "Enter: download" · "←: pattern" ⇒ `Pattern` · "Tab or →: raise the limit" ⇒ `Limit` · "q quit" |
| `Results`, a search, no marks | "↑↓ j k: move" · "Space: mark" · "Tab: run" · "Enter: edit" · "d: download" · "q quit" |
| `Results`, a search, with marks | "Space: mark" · "Shift+↑↓: mark run" · "Esc: clear marks" · "d: download" · "q quit" |
| `Results`, the selected row off screen, whatever they show | "↑↓ j k: move" · "Space Tab Enter: show selected row" · "d: download" · "q quit" |
| `Results`, the marked list | "Space: unmark" · "Tab: run" · "Enter: edit" · "d: download" · "Esc: back" · "q quit" |
| `History`, on the Marked entry | "↑↓ j k: move" · "Enter: show marked" · "d: download", or "x: cancel download" while one is live · "q quit" |
| `History`, the selected entry off screen | "↑↓ j k: move" · "Enter r d x: show selected entry" · "←: results" ⇒ `Results` · "q quit" |
| `History`, no live download on the selected entry | "↑↓ j k: move" · "Enter: recall" · "r: rerun" · "d: download" · "←: results" ⇒ `Results` · "q quit" |
| `History`, a live one | "↑↓ j k: move" · "Enter: recall" · "r: rerun" · "x: cancel download" · "q quit" |
| a preview | "↑↓ PgUp PgDn: scroll", only over text or a list · "Esc: back", or "Esc: stop" while it fetches or does what was asked for (V21). What it offers is in the TUI's border, by key and size. What has no room there comes first here (`tui::look::hints`), without its size where that would leave no room for the rest: "Ctrl-R: list all" · "d: download". The window has all of it here, with the sizes. Both are `status::offer_hints` |
| the help | "Tab or ←→: the other tab" · "Esc: close" (`help::HINTS`), on the start screen too |
| the sheet, by field | "Enter: download", only when the plan is `Ok` · "↑↓: field" · "← →: change", except in To and in What with one choice · "type: new glob", except in To · "Esc: back" |

The history's words depend on the selected entry and whether it has a live
download, and the results' on what they show and whether there are marks, so
the function is `hints(Focus, LimitShown, Panes, LiveDownload, HasMarks)`. `sheet::hints`
takes the field, whether the plan is `Ok` and What's choices, and gives
`Hint`s too, and `look::hints` takes the preview's state.
`KeyClass` has a class each for `D`, `X`, `Esc`, `Space`, `ShiftUp` and
`ShiftDown`, and `SuperChar` for the letters that are commands with any modifier.

"↑" leaving the results at the first row is not hinted: Up also moves
the selection, so the hint would read as a move. "→" from the pattern box
to the Download button isn't either: it needs the cursor at the end. PgUp,
PgDn, Home and End move in both panes and aren't hinted. Nor, for want of
room, are "→: history" and typing a new glob in the results, moving, Tab and
Enter there with marks, Ctrl-C on the button, Ctrl-O, `p` and the help's keys, which the borders name, and `d` and
"←: results" beside a live download; the keys work all the same. Every
control's hints fit an 80-column terminal, which
`every_controls_hints_fit_80_columns` checks, over every value of those enums
every field of the sheet and every state of a preview.

#### Picking a match

In the results, Tab and Enter put the selected match into the pattern
box: `KeyOutcome::Pick(Then::Run)` and `Pick(Then::Edit)`, rows 35–37 of
the query table.

- **Tab** replaces the pattern with the match's text, cursor at the end,
  and issues it at once, as Enter in the pattern box does (row 10).
  Focus stays in the results. The new query's rows replace the old ones
  at its first match and start with the first row selected (row 12), so
  Down, Tab, Down, Tab drills into a tree one level at a time; the
  listing of `foo/bar/*` has no row for `foo/bar/` itself (*Glob
  semantics*). Until that first match the previous rows stay on screen, dimmed (*Rows*), and
  Tab picks from them as from any rows shown.
- **Enter** replaces the pattern the same way and moves focus to the
  pattern box (`handle_key`'s row), and issues nothing: it clears the
  debounce deadline, so a deadline armed by typing just before cannot
  issue the picked text either. The query runs when the person edits it
  (row 1) or presses Enter there (row 10). Until then the results title
  still names the rows' own pattern, so the status line's state and the
  rows are of the earlier query, as they are for a recalled glob before
  its deadline.

**`glob_matcher::pattern_for_match(key: &str, delimiter:
char) -> String` is the one function from a match to pattern text.** It
lives with the glob parser, since what it writes is glob syntax:

1. The text is the match's key (`S3Object::key` for an object, the
   prefix string for a common prefix) with every glob character escaped
   by `glob_matcher::escape_literal`.
2. A key that ends with the delimiter gets `*` appended. A common prefix
   `foo/bar/` becomes `foo/bar/*`, its children one level down. An
   object whose key ends with the delimiter (a "folder" marker) goes in
   the same way: the glob language has no pattern for exactly such a key,
   since a pattern ending in the delimiter parses with a `SyntheticAny`
   after it and means the level below, and drilling in is what a picked
   folder asks for.
3. Any other key goes in as is, escaped. Its pattern matches that key,
   and, by the matcher's own rule that a literal pattern also accepts the
   key plus a trailing delimiter (*Glob semantics § A match may be a
   folder, once*), the common prefix of the same name, which an
   `ls` of that key shows today too.

**The escape.** The parser has no escape character: it splits a pattern
at the first of `GLOB_CHARS` (`*`, `?`, `[`, `{`), and everything else,
`]`, `}`, `,`, `!` and `-` included, is literal outside a bracket or a
brace. A one-character class is the escape the parser already accepts:
`escape_literal` writes each character of `GLOB_CHARS` as `[c]`, so `*`
becomes `[*]`, `?` becomes `[?]`, `{` becomes `[{]` and `[` becomes
`[[]`, each of which parses to a `Choice` whose one alternative is that
character (`[[]` parses because `[` in a class's first position is an
ordinary member, and the `]` that follows closes it). The parser does
not change. `escape_literal` iterates `GLOB_CHARS` itself, so a glob
character added there is escaped too, and the property test below fails
if `[c]` is not a literal for it (a `!` would not be).
It asks nothing of the delimiter: with `--delimiter '*'` the picked folder
`foo*` becomes `foo[*]*`, whose `[*]` is the delimiter (*Glob semantics §
The delimiter is any one character*) and whose appended `*` is a whole
component.

`pattern_for_match_matches_exactly_its_key` proves it, beside the
parser's property tests. Over generated keys drawn from an alphabet of
letters, the delimiter and every character the parser treats specially
anywhere (`* ? [ ] { } , ! -`), each key holding at least one of
`GLOB_CHARS` (the generator inserts one and the test asserts it, so the
population is never only plain keys), for a delimiter drawn from `/`,
`GLOB_CHARS`, and the other characters special in a class (`]`, `!`, `^`,
`-`), and for both values of `cross_delim`, the pattern parses
through `GlobOptions::matcher`, and
`S3GlobMatcher::matches_key` is checked against a set of near keys: the
key itself, the key with each glob character replaced by a letter, the
key one character shorter and one longer, and the key followed by the
delimiter, the delimiter and a letter, and the delimiter, a letter, the
delimiter and a letter. `near_keys` and `picked_should_match` take the
delimiter. For a key not ending in the delimiter, a near
key matches exactly when it is the key or the key plus the delimiter.
For a key ending in it, a near key matches exactly when it is the key
followed by one or more non-delimiter characters, then at most one
delimiter (*Glob semantics*: the appended `*` is a whole component, so
it matches neither the folder itself nor an empty component under it).
The same test asserts the parsed parts (`S3GlobMatcher`'s `parts`, which
the test can read beside the parser): exactly one literal part,
`Choice { allowed: [key] }`, followed by one `Any` (`*`) when `*` was
appended, and nothing else. Those two shapes are the engine's simplest
plans: list the one literal prefix, or list it one level down for the
`*`. So every generated key, whatever glob characters it holds, reaches
the engine as the same plan the TUI test runs through the real engine,
and the escaped characters can no longer change the plan, only the
literal text.
`matches_key` asks `EntityMatcher`, and is the oracle that `prop_session_matches_uncached`
holds the listing engine to, and the TUI test of the pick runs the real
engine over a fake keyspace holding `a*b.txt` beside `aXb.txt`.

#### Line editing

**Every text box edits through `tui-input`, with one key table of the
app's own.** The library is chosen, not written: `tui-input` owns the
buffer, the cursor, the edit operations and the kill buffer. Which key
asks for which edit is the app's table, over its own `Key`, and it reaches
the library through `Input::handle(InputRequest)`. So the library is
built without its default features, which are a terminal backend and a
key map over that backend's events.

**Why `tui-input`.** The candidates, compared on the 028 bindings
(emacs keys, Home/End, Ctrl/Alt word moves and deletes, Cmd as `SUPER`),
on fit for a one-line box, on ratatui 0.30, on licence (all are
permissive) and on what the TUI would still add. Each was checked at the
version the table names, the latest on crates.io when it was compared.

| Crate | Fit | What its default map does | What that map lacks |
| --- | --- | --- | --- |
| `tui-input` 0.15.6 (MIT; already a dependency) | one-line input by design; `Input` holds no widget, so the pattern box keeps its own render (*The pattern box*) | characters (none, Shift, Ctrl+Alt for AltGr), Backspace, `C-h`, Delete, Left/`C-b`, Right/`C-f`, Ctrl-Left/Right, Home/`C-a`, End/`C-e`, `C-w`, Alt-Backspace, Ctrl-Delete, `C-k`, `C-y` (`backend::crossterm::to_input_request`) | `C-d`; `M-b`/`M-f`/`M-d` as crossterm reports them; Alt-Left/Right; Ctrl-Backspace; Alt-Delete; Super-Left/Right/Backspace; `C-u` to the start |
| `ratatui-textarea` 0.9.5 (MIT; the ratatui org's fork of `tui-textarea`, on `ratatui-core` 0.1) | a multi-line editor: Enter inserts a newline, Up/Down/`C-n`/`C-p`/PgUp/PgDn/`M-<`/`M->` move between lines, Tab inserts a tab, and its widget does the rendering | the emacs set including `M-b`/`M-f`/`M-d` on Alt, `C-d`, Home/End, Ctrl-Left/Right, Alt-Backspace and Alt-Delete, plus undo/redo and Shift selection | Super keys are impossible through its map, since its `Input` keeps only ctrl, alt and shift; Alt-Left/Right; Ctrl-Backspace; Ctrl-Delete; `C-u`, which it binds to undo; blocking every multi-line key above; a new pattern-box render |
| `rat-text` 4.0.1 (MIT/Apache-2.0; part of the rat-salsa framework) | a one-line `TextInput`, but inside rat-salsa's focus and event model, with `ropey` and several `rat-*` crates | CUA keys: `C-a` selects all, `C-c`/`C-x`/`C-v` copy, cut and paste, `C-z` undoes; Home/End, Ctrl-Left/Right, Alt-Left/Right, Ctrl/Alt-Backspace, Ctrl-Delete | the whole emacs set, overriding its CUA meanings of `C-a`, `C-d` and others |
| `edtui` 0.11 (MIT) | a vim-modal editor | vim modes | out: the boxes are not modal |

Every binding of the terminal's is a single `InputRequest` that `tui-input` already
implements, and it cost no new dependency and no render change. Selection, undo and a
deletion to a word's end, which the windows' keys need, are `LineBox`'s own over it, with
`unicode-segmentation` for what one character is. `ratatui-textarea` covers more emacs
keys but would need as many overrides, plus suppressing a multi-line
editor's keys, and still could not see Cmd.

**The map and the box.** `app::line_edit` holds both:

```text
line_edit::EDITS: &[(KeyCode, Modifiers, Edit, &[Keymap])]    every key that edits, but those that type
line_edit::request(&Key, Keymap) -> Option<Edit>              EDITS, else Shift with a move, else the character typed

LineBox                                                       a text box's text; owns a tui_input::Input, private
  LineBox::new(text), selected(text)                          cursor at the end, or all selected; nothing to undo
  LineBox::apply(&mut self, &Key, Keymap) -> Applied          Changed | Killed(String) | Unchanged | Unbound | TooLong
  LineBox::act(&mut self, TextAct) -> Applied                 what an app's own box did, and a paste
  LineBox::replace(&mut self, text: String)                   the whole text; cursor at the end; kill buffer kept
  LineBox::go_to_end(&mut self)                               cursor to the end; text unchanged
  LineBox::value(&self) -> &str, cursor(&self) -> usize
  LineBox::anchor(&self) -> usize, selection(&self) -> Range  the cursor's place while nothing is selected
```

**Every text box is a `LineBox`**: `App::pattern` is one, and so are the
limit control's number and the download sheet's To. Its `Input` is
private to `line_edit`, so outside that module there are exactly four
ways to change a box's text or cursor: a key through `apply`, a paste and what
an app's own text box did through `act` (the GUI's, *What the GUI adds*), a
whole new text through `replace`, and `go_to_end`.

This section has the terminal's keys, `Keymap::Terminal`. The table has the
other systems' too, in *What the GUI adds § The keys*, and with them the
selection and undo that no key of the terminal's reaches.

- `apply` does what `request` says, over `Input::handle`, and decides
  `Applied`: `Changed` when the text differs after the edit, `Killed` when
  it does by a `C-k` that also gives the clipboard what went, `Unchanged`
  when the key is bound but the text is the same (a cursor move, or a
  delete with nothing to delete), and `Unbound` when the key is no line
  edit. It compares the text before and after rather than trust
  `StateChanged::value`, which `DeleteTillEnd` reports as true with the
  cursor already at the end (`tui-input` 0.15's `Input::handle`).
  `handle_key` turns `Changed` into `Edited`, `Killed` into its own
  `Killed`, which is an edit with a text to copy, and the other two into
  `Nothing`.
- `replace` is how the core puts **a whole new text in a box that is
  there**: query rows 31 (Recall), 33 (Rerun), 35 and 36 (the picks) and
  41 (`d` in the history), and the sheet's To box when typing in a terminal
  replaces the text it opened with, call it. A box that is made starts with
  its text, by `new` or `selected`, and `act` puts in what an app's own box
  did. It takes the `Input` out, sets the text with
  `Input::with_value`, which puts the cursor at the end and keeps the
  kill buffer (`Input::new` would empty it, so a `C-y` after a recall
  could not bring back what `C-k` took), then runs `GoToEnd` through
  `Input::handle`, which ends any run of kills, so the next kill starts
  the buffer afresh instead of joining text that no longer sits beside
  it.
- `go_to_end` is `type_into_pattern`'s first step, so a key typed from
  the results or the history extends the glob.

`request` is the one decider for which key is which edit: a key in
`EDITS` takes that row's request, and any other character with no
modifier, with Shift, or with Ctrl+Alt, with or without Shift (how Windows reports AltGr; not on
macOS or Linux, whose windows tell the two apart) is
inserted. `Edit` is the table's own word for what a key does, over the
library's requests, which can't select or undo.

**The mechanical check.** clippy's `disallowed-methods` lists every way
to change an `Input` directly: `tui_input::Input::handle`, `Input::new`, `Input::with_value`,
`Input::with_cursor`, `Input::reset` and `Input::value_and_reset`. Each
use inside `line_edit` carries an `#[expect(clippy::disallowed_methods,
reason = ...)]`, and there are no others: a box that matched keys
itself and called `Input::handle`, or rebuilt its `Input` to set a text
(dropping the kill buffer, as `Input::new` does), fails the lint. Tests
build a box through a `#[cfg(test)] LineBox::with_cursor(text, cursor)`
inside `line_edit`, for the same reason.

**`EDITS`, the terminal's rows.** Emacs's keys, readline's, and each
platform's own:

| Key | The library's request | Note |
| --- | --- | --- |
| Left, `C-b`; Right, `C-f` | `GoToPrevChar`; `GoToNextChar` | |
| Backspace, Shift-Backspace, `C-h`; Delete, `C-d` | `DeletePrevChar`; `DeleteNextChar` | the kitty protocol tells Shift-Backspace, a Backspace with Shift still held, from Backspace |
| Ctrl-Left, Alt-Left, `M-b`; Ctrl-Right, Alt-Right, `M-f` | `GoToPrevWord`; `GoToNextWord` | macOS Option-arrows arrive as Alt-arrows from terminals that send xterm modifiers (`CSI 1;3D`) |
| `C-w`, Alt-, Meta- and Ctrl-Backspace | `DeletePrevWord` | Ctrl-Backspace is Windows and Linux's word delete |
| `M-d`, Ctrl-Delete, Alt-Delete | `DeleteNextWord` | |
| Home, Ctrl-Home, `C-a`, Super-Left; End, Ctrl-End, `C-e`, Super-Right | `GoToStart`; `GoToEnd` | Cmd-arrows under the kitty protocol |
| `C-u`, Super-Backspace | `DeleteFromStart` | as in readline and on macOS (Cmd-Backspace arrives as `C-u` from terminals that translate it), and not the whole line |
| `C-k`; `C-y` | `DeleteTillEnd`; `Yank` | |

`M-` is both `ALT` and `META`: crossterm reports an Esc-prefixed key as
`ALT` (`crossterm` 0.29 `event/sys/unix/parse.rs`, whose `ESC` arm adds
`KeyModifiers::ALT`), and reports `META` only under the kitty protocol, for
a terminal with a real Meta key.

Modifiers match exactly, so Shift with an arrow or Home does nothing (a
terminal's box shows none but the start screen's delimiter). In the pattern box `handle_key`'s own rows come first: Tab,
Shift-Tab, Enter, Down, Ctrl-C, and Right at the end of the text keep
their table meaning, and `C-f` at the end of the text does nothing (only
the arrow crosses to the button). `C-d` deletes, as in readline
with text on the line; an empty pattern does not quit on it.

A *word* is the library's: a Unicode word segment (UAX #29) holding a
character other than whitespace or ASCII punctuation. So in a glob `/`,
`*`, `?`, brackets, braces and `,` separate words, and `logs/2026-*/`
has the words `logs` and `2026`. `C-w` is the library's
`DeletePrevWord`, the same rule as Alt-Backspace; readline's `C-w`
deletes back to whitespace, which in a glob would usually be the whole
pattern.

**Known library behaviour, accepted.** The kill buffer is `tui-input`'s.
A kill joins the buffer (appended for a kill forward, prepended for a
kill back) when the request before it was `DeleteLine`,
`DeletePrevWord`, `DeleteNextWord` or `DeleteTillEnd`, and otherwise
replaces it. Two consequences differ from readline. `DeleteFromStart`
(`C-u`) joins onto a kill before it but does not count as one itself, so
`C-k` then `C-u` yanks back the whole text, while `C-u` then `C-k` keeps
only the second kill. And `C-k` with the cursor at the end kills the
empty text: after a kill that joins and changes nothing, but after any
other request it replaces the buffer with the empty text, so a following
`C-y` inserts nothing. Neither loses text from the box, only from the
buffer, and an override would have to track kill state outside the
library, so the TUI keeps the library's behaviour, and
`the_kill_buffer_is_the_librarys_and_replace_keeps_it` pins it (and that
`C-k` at the end leaves the text alone, so `apply` says `Unchanged`).

**What terminals send.** Bindings are for what arrives, not for the
physical key, so each native gesture is bound in every form a common
terminal delivers it:

| Gesture | What arrives | Source |
| --- | --- | --- |
| Ctrl-Left/Right, Ctrl-Delete (Windows, Linux) | `CSI 1;5D` / `CSI 1;5C` / `CSI 3;5~` from xterm-style terminals, parsed as the key with `CONTROL`; on Windows crossterm reads console key records and reports the modifiers directly | crossterm 0.29 `event/sys/unix/parse.rs` (`parse_csi_modifier_key_code` for the arrows, `parse_csi_special_key_code` for Delete), `event/sys/windows/parse.rs` (`parse_key_event_record`) |
| Ctrl-Backspace (Linux) | most Linux terminals send `0x08`, which crossterm parses as `C-h` (the `0x01..=0x1A` arm), so it deletes one character unless the kitty protocol is on, when it is Backspace with `CONTROL`. Windows reports Backspace with `CONTROL` | crossterm 0.29 `event/sys/unix/parse.rs` |
| Option-Left/Right (macOS) | `ESC b` / `ESC f` (Ghostty's macOS defaults; iTerm2's "Natural Text Editing" key preset) or `CSI 1;3D` / `CSI 1;3C` (xterm modifiers), both bound | [Ghostty commit "config: revert cmd/alt+left/right to legacy encoding on macOS by default"](https://github.com/ghostty-org/ghostty/commit/5bb2c62fbab8aeeb1c0648ead1da8123adcffbdd) |
| Option-b, -f, -d, -Backspace (macOS) | `ESC` + the key only when Option is set to send Esc (iTerm2 "Esc+", Terminal.app "Use Option as Meta key", Ghostty `macos-option-as-alt`); otherwise macOS types a character (`∫`, `ƒ`, `∂`), which is inserted | [iTerm2 profile keys](https://iterm2.com/documentation-preferences-profiles-keys.html) |
| Cmd-Left/Right (macOS) | Ghostty sends `0x01` / `0x05` (`C-a` / `C-e`) by default; iTerm2 does with the "Natural Text Editing" preset; Cmd-Backspace is commonly mapped to `0x15` (`C-u`). Terminals that pass Cmd through report it only under the kitty protocol, as `SUPER`. Elsewhere (Terminal.app, iTerm2's default profile) Cmd-arrows never reach the app, and Home/End and `C-a`/`C-e` remain | Ghostty commit above; [kitty keyboard protocol](https://sw.kovidgoyal.net/kitty/keyboard-protocol/): modifier bit 8 is super, and "`SUPER`, `HYPER`, and `META` can only be read if `DISAMBIGUATE_ESCAPE_CODES` has been enabled" (crossterm's `KeyModifiers` doc) |
| Home/End | `CSI H` / `CSI F`, `ESC O H`, or `CSI 1~` / `CSI 4~`, all parsed as Home and End | crossterm 0.29 `event/sys/unix/parse.rs` |

**The kitty keyboard protocol is turned on where the terminal has it.**
`TerminalGuard::enter`, after entering the alternate screen and while no
`Reader` runs, which would take the reply, asks
`crossterm::terminal::supports_keyboard_enhancement()`. That sends the
protocol's query, `CSI ? u`, and a primary device attributes query, and
reads until the device attributes reply, so a terminal without the
protocol answers at once. When it says yes, the guard pushes
`KeyboardEnhancementFlags::DISAMBIGUATE_ESCAPE_CODES` and nothing else,
marking the push in the state it shares with the panic hook just before
writing it, so a push that fails partway is still popped (popping an
empty stack does nothing); `restore_once` pops it before leaving the
alternate screen, on every way out, the panic hook's included. The
protocol keeps a separate flag stack for each screen, so leaving the
alternate screen drops the flags even if the pop were lost. What the
flag changes: Alt, Ctrl and Super chords arrive as `CSI u` sequences with
every modifier, so Super-Left and Ctrl-Backspace become distinct keys
(Alt-Backspace already is, as `ESC DEL`); unmodified Enter, Tab and
Backspace keep their legacy bytes (the spec's exception), and Ctrl-C
still arrives as a key, as it does in raw mode without the protocol. `REPORT_EVENT_TYPES` and the other flags stay off:
`handle_key` acts only on presses, and plain characters should arrive as
text.

Without the protocol, or when the query fails or times out (crossterm
waits up to 2 s for a terminal that answers neither query), nothing is
pushed and the TUI runs on legacy bytes: every binding above still works
in the form the terminal sends, Super keys never arrive, and on Linux
Ctrl-Backspace deletes one character. On Windows crossterm's
`supports_keyboard_enhancement` is always false and the console reports
modifiers itself, so Windows needs nothing. The query is not
unit-tested (it needs a real terminal); the bindings it makes reachable
are, through synthetic `KeyEvent`s.

### Queries

The person types; the TUI waits for a pause, then asks the session. The
state machine lives in `app::driver`: `Driver` holds the `Session`, the
debounce deadline, the current query and the queries still finishing,
and `Driver::apply(input)` is **the one decider** for what every input
does. It names no terminal type and counts in items: `tui::screen::Screen`
holds the `Driver`, the terminal's size and the text selection, and turns the
terminal's events into the driver's inputs (*The event loop*). The query view
(`Phase`, `Rows` with their scroll, the history snapshot with its scroll, the
panes' heights in items, the deadline and whether the cache size is stale) is
`QueryView`, a struct defined in `app::driver`
whose fields are private to that module; `App` holds one, and render
reads it through read-only accessors (`phase()`, `rows()`, `history()`,
`typing()`). So module privacy enforces that only `apply` writes them.

**The debounce.** An `Edited` key that leaves the pattern non-empty sets
the deadline to now + `DEBOUNCE` (200 ms), replacing any deadline
already set, so the deadline is always the last edit plus `DEBOUNCE`.
When it passes, the pattern is issued, unless it equals the last issued
pattern, in a phase other than `Idle` (in `Idle` the rows are empty, so
the pattern is issued even if an earlier query had it). Enter issues at once, even the same pattern again. 200 ms is
about the pause between words for a quick typist, long enough not to
issue every keystroke, short enough to feel live; the choice would be
the same at 150 or 300 ms, since a needless query costs a cancel and a
cache-served replan, never a wrong answer.

**Issuing** is `Session::query_glob(pattern, &glob_options)`, with the
driver's `GlobOptions`, whose prefix limit row 33a can raise. The
session cancels the query in flight (`CancelPrevious`) and parses the
glob; a glob that fails to parse still comes back as a handle, which
ends `Failed(InvalidGlob)`. The TUI never parses a glob itself: the
session's parser is the one judge of a valid pattern. Each issued query
gets a `QueryId` from a counter in `Driver`.

**Phases.** `Phase` is a closed enum:

| Phase | Holds | Meaning |
| --- | --- | --- |
| `Idle` | nothing | The pattern is empty, or nothing has been issued. |
| `Running` | the current query's id, pattern, `QueryHandle` (which has the literal lead) and `Progress`: match count, listing failures and, once it stopped at the limit, the limit control's `LimitBox` | The current query's events are read. |
| `Ending` | the id, pattern and `Progress`, moved from `Running`, and the literal lead, copied from its handle | The current query's stream has ended; its `finish` is in the finishing set. |
| `Ended` | the id, pattern, counts, its `Outcome`, and the `LimitBox` if it has one, moved from `Ending` | The current query has its terminal status. |

**A rejected query has no literal lead and never builds `Rows`.** The
lead is `QueryHandle::literal_lead`, an `Option<&LiteralLead>` that is
`None` exactly for a glob that failed to parse (`RejectedAtStart`).
`Running` reads it from its handle, the stream's end copies it from there
into `Ending`, and `Finished` needs none, since the current query's finish finds
it in `Ending`. `Rows` holds an `Arc<Source>`, the glob and its lead
(*Marking files § What a mark is*), which each mark made on them shares. It
is built where `Rows` are, from the phase's pattern and lead: at the first
`Matches` (row 12) and at a finish with no match (rows 17, 18 and 20). A
`Source` holds a `LiteralLead`, not an option, so each needs one. A rejected
query sends no event, and its finish (row 19) finds no lead, which is what
leaves the rows alone. `Ended` drops the lead: rows built by then hold their
own.

`Outcome` is `Complete`, `Incomplete { messages, lost }`, `Cancelled`,
or `ParseError { message }`, mapped from `TerminalStatus` field by
field. The status's `limit` is not mapped: for the current query its
`LimitReached` event has already put the `LimitBox` in its phase, the
one place the view keeps it. The debounce deadline is a second,
independent part of the state: a `Timer`, set by an edit and
cleared by issuing, by Enter and by an edit that empties the pattern.

**Finishing.** Every handle is finished: a superseded or emptied query's
handle moves, with its id, into `finishing`, a `FuturesUnordered` of
`finish()` futures that the loop polls; so does the current query's once
its stream ends. `finish` reads and drops what is left of a superseded
query's stream, so **only the current query's events reach the
results**: the handle whose `next()` is polled is the one inside
`Phase::Running`, and no other. Each resolved finish is `Finished(id,
status)`; it is *the current one* when `id` is the `Ending` phase's id,
and *another* otherwise.

**Rows.** The results pane shows `Rows`: the matches of one query, its
owner, with the owner's `Source` (its pattern and literal lead), its state
(`Live`, `Complete`, `Incomplete`, `Cancelled`) and its `listed_at`, which is
`CoverageReport::oldest_listed_at` of the report in its terminal status.
The rows change hands when the current query sends its first `Matches`,
or ends (other than by a parse error) having sent none, which leaves
them empty and owned by it; an edit that empties the pattern clears
them. So a parse error never touches them, and between issuing a query
and its first match the previous rows stay, dimmed and titled
"previous results: <their pattern>", while the status line says the new
query is listing. When the rows' owner finishes, current or not, its outcome and
report set their state and `listed_at`. Rows that change hands start
with their selection at the top (*Results and history scrolling*); rows
that keep their owner only grow at the end.

**History.** The driver keeps no record of past queries: the session does
(*History*), and the query log between runs. After every input, whatever it
was, `apply` replaces the history snapshot with `Session::history()` and
re-follows the history's scroll; render draws that snapshot and nothing else.

Transitions. "Issue" is the issuing step above; "deadline" is the
debounce deadline passing; "edit" is a key whose outcome is `Edited`.
Every row's test is named; the exhaustiveness guard is under *Tests*.

| # | Phase | Input | Guard | Does | To | Test |
| --- | --- | --- | --- | --- | --- | --- |
| 1 | any | edit | pattern non-empty | deadline = now + `DEBOUNCE` | unchanged | `an_edit_arms_the_debounce_and_the_next_edit_resets_it` |
| 2 | `Idle`, `Ended` | edit | pattern empty | clears the deadline and the rows | `Idle` | `an_edit_that_empties_the_pattern_clears_the_results` |
| 3 | `Running` | edit | pattern empty | clears the deadline and the rows; cancels the query through its `QueryCanceller` and moves its handle to `finishing` | `Idle` | `an_edit_that_empties_the_pattern_clears_the_results` |
| 4 | `Ending` | edit | pattern empty | clears the deadline and the rows; its finish becomes another's | `Idle` | `an_edit_that_empties_the_pattern_clears_the_results` |
| 5 | any | a key whose outcome is `Nothing`, an edit of the limit control and a refused Enter there included | — | no query effect | unchanged | `keys_that_leave_the_text_alone_change_no_query`, `a_refused_limit_runs_nothing_and_says_why` |
| 6 | `Idle` | deadline | (the pattern is non-empty: row 2 cleared the deadline otherwise) | issue | `Running` | `typing_a_glob_issues_one_query_after_the_debounce_and_lists_its_keys` |
| 7 | `Running`, `Ending`, `Ended` | deadline | pattern equals the last issued | clears the deadline | unchanged | `a_deadline_on_the_issued_pattern_issues_nothing` |
| 8 | `Running`, `Ending` | deadline | pattern differs | issue; the old handle (`Running`) moves to `finishing`, or the old finish (`Ending`) becomes another's | `Running` | `a_refining_key_cancels_the_running_query_and_issues_the_next` |
| 9 | `Ended` | deadline | pattern differs | issue | `Running` | `a_cache_hit_shows_its_listing_age` |
| 10 | any | Enter | pattern non-empty | clears the deadline; issue, even when it equals the last issued; as in row 8, a `Running` query's handle moves to `finishing`, and an `Ending` query's finish, already in `finishing`, becomes another's | `Running` | `enter_issues_at_once_even_for_the_same_pattern` |
| 11 | any | Enter | pattern empty | nothing | unchanged | `enter_issues_at_once_even_for_the_same_pattern` |
| 12 | `Running` | `Matches` | another query owns the rows | the rows become this query's, `Live`, holding the batch, with the selection at the top; count += batch | `Running` | `the_first_matches_replace_the_rows_and_later_ones_append` |
| 13 | `Running` | `Matches` | this query owns the rows | appends the batch, then follows the rows' scroll and stores it; count += batch | `Running` | `the_first_matches_replace_the_rows_and_later_ones_append` |
| 14 | `Running` | `ListingFailed` | — | records the message | `Running` | `listing_failures_and_the_limit_show_while_listing` |
| 15 | `Running` | `LimitReached` | — | sets `Progress::limit` to `LimitBox::new`, which shows the control (*The limit control*); focus stays | `Running` | `listing_failures_and_the_limit_show_while_listing`, `the_limit_control_shows_only_for_the_stopped_query_in_the_box` |
| 16 | `Running` | stream end (`next()` is `None`) | — | moves the handle to `finishing` | `Ending` | `typing_a_glob_issues_one_query_after_the_debounce_and_lists_its_keys` |
| 17 | `Ending` | the current `Finished` | `Completed` | outcome `Complete`; if it sent no match, the rows become its, empty; marks the cache size stale | `Ended` | `typing_a_glob_issues_one_query_after_the_debounce_and_lists_its_keys`, and `a_query_with_no_matches_empties_the_results` |
| 18 | `Ending` | the current `Finished` | `Failed(Incomplete)` | as row 17, outcome `Incomplete` | `Ended` | `an_incomplete_query_says_why` |
| 19 | `Ending` | the current `Finished` | `Failed(InvalidGlob)` | outcome `ParseError`; the rows are untouched | `Ended` | `a_parse_error_shows_in_the_status_line_and_keeps_the_results` |
| 20 | `Ending` | the current `Finished` | `Cancelled` | as row 17, outcome `Cancelled` | `Ended` | none: unreachable, since nothing cancels the current query without replacing it (row 3 moves it out first) and the TUI never drops a current handle; mapped anyway, its words pinned by `every_status_has_words` |
| 21 | any | another's `Finished` | — | if it owns the rows, sets their state and `listed_at`; marks the cache size stale | unchanged | `another_querys_finish_changes_neither_the_phase_nor_the_rows`; through real inputs, `a_refining_key_cancels_the_running_query_and_issues_the_next` |
| 22 | `Idle`, `Ending`, `Ended` | `Matches`, `ListingFailed`, `LimitReached`, stream end | — | unreachable by type: only `Phase::Running` holds a handle, and the loop reads events only from it | — | — |
| 23 | `Idle`, `Running`, `Ended` | the current `Finished` | — | unreachable: only `Ending` has a current finish; a finish that resolves after its query was replaced is another's | — | — |
| 24 | any | tick | — | if the cache size is stale, reads `Cache::stats()` and clears the mark; redraw | unchanged | `a_tick_refreshes_a_stale_cache_size_and_nothing_else` |
| 25 | any | terminal resize | — | `Screen` records the size, drops the text selection when it changed (*The mouse § The selection's states*) and sends the pane heights as `Viewport`, which re-follows both scrolls; redraw | unchanged | `a_resize_keeps_the_selection_in_view`, `a_selection_lasts_while_its_lines_stay_put` |
| 26 | any | any other terminal event (`FocusGained`, `FocusLost`), the sheet or a preview open or not | — | nothing; redraw | unchanged | `other_terminal_events_change_nothing` |
| 26a | any | a mouse event | — | *The mouse*'s table decides. No query effect, but for a press on the Download button: its outcome `OpenSheet` is row 39 or 40. A click in the mark column is row 45 | unchanged, or as row 39 | `mouse_table_is_exhaustive` and the tests it names |
| 26b | any | a paste | — | as an edit of the box that has the keys, rows 1 to 4; with none, nothing (*The shared app core § A paste, and how long a text is*). In the TUI it drops the text selected with the mouse when a box has the keys, as a key does | as for the edit | `a_paste_is_text_for_the_box_with_the_keys`, `a_paste_is_an_input_and_ends_the_notice_of_a_copy` |
| 27 | any | `Quit(Now)`, or `Quit(Ask)` | no download is live, or `Quit(Now)`, or the question is already asked | returns; `Driver::close` then stops the live downloads (D11) and every query | — | `ctrl_c_quits_from_the_download_button`, `quitting_cancels_the_running_query`, and 011's `q_is_text_in_the_pattern_and_quits_elsewhere_and_ctrl_c_always_quits` |
| 28 | any | the terminal's event stream ends | — | returns, as Quit | — | `the_input_ending_quits` |
| 29 | any | the terminal's event stream errors | — | ends the loop with the error; the bucket is closed (D11), and `tui::run` restores the terminal, waits for that, then returns it | — | `an_input_error_ends_the_loop_with_it`, `an_input_or_draw_error_stops_downloads_and_leaves_no_partial_file` |
| 29a | any | a `Stop`: SIGHUP, SIGINT, SIGTERM, or the terminal's input ended (*The terminal § Ending without a key*), the sheet open or not | — | ends the loop with an error that names it; then as row 29 | — | `a_stop_ends_the_loop_with_its_reason`, `a_stop_during_a_download_leaves_no_partial_file` |
| 30 | any | `Move(pane, m)` | — | moves that pane's scroll by `m` (*Results and history scrolling*); no query effect | unchanged | results: `the_results_scroll_and_the_more_line_counts_only_rows_below`; history: `the_history_lists_queries_newest_first_and_enter_recalls_one` |
| 30a | any | `Show(pane)` | (the wheel left that pane's selected row off screen) | brings it into the window with `Scroll::show`; no query effect | unchanged | `a_key_shows_an_off_screen_row_before_it_acts` |
| 31 | any | `Recall` | the history is non-empty | stores the selected entry's id as the history's selection; `LineBox::replace` sets the pattern's text to its glob, cursor at the end; deadline = now + `DEBOUNCE`, as for an edit, so row 7 issues nothing when it equals the last issued pattern | unchanged | `the_history_lists_queries_newest_first_and_enter_recalls_one` |
| 32 | any | `Recall` | the history is empty | nothing (`handle_key` has already moved focus to the pattern) | unchanged | `recall_and_rerun_on_an_empty_history_do_nothing` |
| 33 | any | `Rerun` | the history is non-empty | `LineBox::replace` sets the pattern's text to the selected entry's glob, cursor at the end; issue, as for Enter (row 10). It stores the entry's id as the history's selection. The session moves that entry to the top as its new run starts, and the selection follows it by id | `Running` | `an_incomplete_entry_is_marked_and_r_resumes_it_from_the_cache` |
| 33a | `Running`, `Ending`, `Ended` | `Raise(n)` | (the control is shown, so the pattern box holds the current query's glob, and `n` is above its limit: `LimitBox::raised`) | sets the driver's `GlobOptions::max_prefixes` to `n`; issue, as for Enter (row 10), which ends an "all, with later matches" set that is still growing (D15) | `Running` | `raising_the_limit_reruns_the_glob_and_requests_only_the_rest` |
| 33b | `Idle` | `Raise(n)` | — | unreachable: `Idle` has no query, so the control is hidden | — | — |
| 34 | any | `Rerun` | the history is empty | nothing | unchanged | `recall_and_rerun_on_an_empty_history_do_nothing` |
| 35 | any | `Pick(Run)` | the results hold rows | `LineBox::replace` sets the pattern's text to `pattern_for_match` of the selected row (the rows' `Scroll::selected`, clamped as `follow` clamps it) and the TUI's delimiter, cursor at the end; issue, as for Enter (row 10) | `Running` | `tab_in_the_results_runs_the_match_and_drills_down` |
| 36 | any | `Pick(Edit)` | the results hold rows | `LineBox::replace` sets the pattern's text to the same, cursor at the end; clears the deadline; issues nothing | unchanged | `enter_in_the_results_puts_the_match_in_the_pattern_to_edit` |
| 37 | any | `Pick(Run)`, `Pick(Edit)` | no rows, or rows with no items | nothing (for Enter, `handle_key` has already moved focus to the pattern) | unchanged | `picking_from_empty_results_does_nothing` |
| 38 | startup | `Config::glob` | non-empty | `Driver::new` makes the pattern with `LineBox::new` (cursor at the end, nothing to undo, focus in the pattern box) and issues it, as for Enter (row 10): there is no input to apply, so the one row that needs no key is here; the history snapshot is refreshed so the first frame shows the entry. An invalid glob ends row 19's way, with its text in the box | `Running` | `a_startup_glob_is_issued_at_once`, `an_invalid_startup_glob_shows_its_parse_error` |
| 39 | any | `OpenSheet` | `sheet::offer` says the sheet is about the search, and the pattern differs from the last issued, or `Idle` | issue, as for Enter (row 10); opens the sheet | `Running` | `opening_the_sheet_issues_the_pattern_in_the_box` |
| 40 | `Running`, `Ending`, `Ended` | `OpenSheet` | the sheet is about the search, and the pattern equals the last issued | clears the deadline; opens the sheet | unchanged | `download_from_the_matches_writes_the_files_and_shows_them_on_the_entry` |
| 41 | any | `OpenSheetForEntry` | the history is non-empty | `LineBox::replace` with the selected entry's glob, storing its id as the selection as in row 33; then row 39 or 40 | as there | `d_in_the_history_downloads_that_entry` |
| 42 | any | `OpenSheetForEntry` | the history is empty | nothing | unchanged | `recall_and_rerun_on_an_empty_history_do_nothing` |
| 43 | any | `StartDownload`, `CancelDownloads`, progress frame | — | D1, D6 or D8, and D3 to D7 (*Downloading § A download's lifecycle*); no query effect | unchanged | those rows' |
| 44 | any | `Quit(Ask)` | a download is live and the question is not asked | asks it; the next key press of any other outcome, a press of the left button anywhere but on its answers, or the last live download ending, withdraws it. `n` only withdraws it | unchanged | `q_asks_before_stopping_a_download_and_ctrl_c_does_not`; `n_and_esc_stay_and_change_nothing` |
| 44a | any | the same, by `q` again, where a repeat looks like a press | the question is asked by `q` | waits for `REPEAT_GAP`, then as row 27 (*Downloading § Focus, `d`, `x` and `q`*) | unchanged | `a_held_key_that_looks_like_presses_answers_nothing` |
| 45 | any | `Mark(m)` | — | K1 to K4 (*Marking files*); no query effect | unchanged | `mark_table_is_exhaustive` and the tests named there; `marks_and_esc_change_no_query` |
| 46 | any | `ShowMarked` | (the Marked entry is selected) | shows the marked list; no query effect | unchanged | `the_marked_list_shows_unmarked_files_until_it_is_left`; `marks_and_esc_change_no_query` |
| 47 | any | `Back` | — | what `QueryView::esc_does` answered, E1 to E5 (*Marking files*); no query effect | unchanged | `esc_table_is_exhaustive`; `marks_and_esc_change_no_query` |
| 48 | any | `OpenMarkedSheet`, and `OpenSheet` when `sheet::offer` says the sheet is about the marks | — | clears the deadline; opens the sheet on the marks. Issues nothing and leaves the box alone, so a glob typed just before waits there for Enter | unchanged | `the_sheet_offers_what_the_person_is_working_on`; `marks_and_esc_change_no_query` |
| 49 | any | `Past(queries)`, at most once | — | `History::adopt` (H12); no query effect | unchanged | `past_queries_show_below_this_runs_and_run_again` |
| 50 | any | `Leave`, or a click on Back | no download is live and nothing is marked | `Flow::Back` with the box's text; the app then calls `Driver::close`, which stops every query (B1) | — | `going_back_asks_about_what_it_loses`, `going_back_leaves_nothing_running` |
| 51 | any | the same | a download is live or something is marked | asks `Question::Leave`, which `y` or a click on Yes answers as row 50. Any other key, a press that is not on an answer, a click on No, or the end of the last thing at stake withdraws it; no query effect (B2 to B6) | unchanged | `going_back_asks_about_what_it_loses` |
| 52 | any | `Look`, a click on Preview, `Looked`, and every key while a preview is open | — | V1 to V10, V18 to V28, and V13 to V17 with a question (*Previewing a file*); no query effect. The deadline stays set, and what it issues runs under the preview | unchanged | `look_table_is_exhaustive`, `new_rows_leave_the_preview_alone` |

Every row that issues a query or empties the pattern goes through
`Driver::retire_current`, which leaves the marked list and keeps the marks.
Rows 31, 33 and 41 leave the list too. "The results" in rows 30 and 35 to 37
are what the pane shows, so on the marked list they act on its files.

A growing download follows the current query: rows 12 and 13 also queue
their objects (D13), rows 17 and 18 fix its set (D14), and every row that
issues a query or empties the pattern fixes it first (D15).

"The results hold rows" means `Rows` exist with at least one item,
whoever owns them: the dim rows of an earlier query, shown while a new
one has sent nothing, can be picked from like any others. The delimiter
is the session's `GlobOptions::delimiter`, which the driver holds.

Quitting and going back both wait for the queries' drains, within `STOP_WAIT`: a
query's requests are dropped at their next await, so that takes no time to notice.

### The limit control

When discovery stops at the prefix limit (*Discovery limits*), a number
box appears between the pattern box and the Download button. Enter in it
raises the limit and runs the same glob again at once; the cache serves
what the stopped run received.

```text
┏ Pattern ━━━━━━━━━━━━━━━━━━━━━━━━━ Help: F1 ┓┌ Raise 100000 to ───┐┌──────────┐
┃ s3://bucket/logs/*/x/*                     ┃│1000000             ││ Download │
┗━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━┛└ 100437+ found ─────┘└──────────┘
```

The top border names the limit in force and the bottom one how many
prefixes the stopped step had. Going on costs one or more requests for
each prefix discovery goes on to search: a check may be followed by a
head, and a listing takes a request a page (*Discovery limits*, the table
of what consuming a frontier costs). There is no upper bound to state. It
isn't every prefix found, though: in `*foo/*` the `foo/` drops most of
what the first `*` found before anything is requested, and the limit
counts them all. The box starts
out holding a limit that lets that step pass, so from the pattern box the
whole raise is Tab, Tab, Enter.

**The box.** `app::limit` holds it:

```text
LimitBox { hit: PrefixLimit, text: LineBox }      fields private
  LimitBox::new(hit) -> LimitBox                  text = suggested(&hit), cursor at the end
  LimitBox::raised(&self) -> Result<NonZeroUsize, NotALimit>
  LimitBox::apply(&mut self, &Key)                a line edit; a character other than a digit is ignored
NotALimit = Empty | TooLarge | NotAbove(NonZeroUsize)
```

- `suggested` multiplies the limit in force by ten until it is at least
  `PrefixLimit::found()`, saturating, and always at least once. A plain
  "ten times" would stop at the same step again when that step found
  more than that.
- `raised` is the one decider for which text is a limit. It is the only
  source of the number in `KeyOutcome::Raise`, so an unusable limit can't
  reach the driver. The text is digits only (`LimitBox::apply` asks
  `line_edit::request` whether the key inserts a character, and ignores
  one that isn't an ASCII digit, and `LimitBox::act` keeps a paste's digits), so
  "not a number" can only be the empty text. `0` and anything up to the
  limit in force are `NotAbove`: such a run would stop at the same place
  or sooner. Text that doesn't fit a `usize` is `TooLarge`.
- **There is no other maximum.** A very large limit is what
  `--max-prefixes` accepts too. The box shows the size of the step it
  knows of, and a run that turns out too big is stopped like any other, by refining the
  pattern.
- `status::limit_words(&LimitBox) -> LimitWords` words both
  borders, an exhaustive `match` over `NotALimit`: "Raise 100000 to", and
  below it "100437+ found" or, while `raised` refuses the text, "type a
  number", "too large" or "not over 100000". So the reason shows before
  Enter, and Enter on a refused text does nothing.

**`PrefixLimit::found()`** is how many prefixes the refused set would
have held: `Frontier::checked_extend` has the count in hand when it
refuses. It is a lower bound. At an `Any` whose other scans were aborted
they might have added more, and a later step can expand further; hence
the "+". It says how big the step is, not what it costs: a prefix the
pattern goes on to search takes one or more requests, and one a filter
drops, or the cache answers for, takes none. **The number accepted in the box, not
`found`, is what guards every later step.** `PrefixLimit`'s `Display` and the daemon's
`Limit` don't carry it. At an `Any` with several roots it depends on the
order the scans arrive in, so the session oracle compares a stop's glob
and limit, not the whole `PrefixLimit`.

**When it shows.** The current query stopped at the limit, and the
pattern box still holds that query's glob. `QueryView` decides it, given
the pattern box's text:

```text
QueryView::limit_box(&self, pattern: &str) -> Option<&LimitBox>
QueryView::limit_box_mut(&mut self, pattern: &str) -> Option<&mut LimitBox>
QueryView::issued_is(&self, pattern: &str) -> bool        private: the phase's glob is `pattern`
```

Both ask `issued_is`, the one place the condition is written, and return
the phase's box when it holds. They take the text rather than sit on
`App`, so that the driver can hold the box, the focus and the pattern box
mutably at once: `limit_box_mut` borrows only `App::view`, and
`handle_key` gets the three fields apart. `App::limit_box()` passes its
own pattern, for `render`.

| Situation | Shown |
| --- | --- |
| nothing issued; the query hasn't hit the limit; it completed, failed otherwise, or didn't parse | no |
| the query's `LimitReached` has arrived, in `Running`, `Ending` or `Ended` | yes |
| the pattern box is edited, or a pick or a recall put another glob in it | no; again if the text goes back to the query's glob |
| the raised re-run is listing | no |
| the re-run ends without hitting the limit | no |
| the re-run hits the raised limit | yes, a new box: that limit in force, that step's count |

The box lives in the current query's phase: `Progress::limit` in
`Running` and `Ending`, moved into `Ended` with the outcome. So replacing
the phase drops it, and neither issuing nor clearing the pattern has to
remember to. `Progress` is moved, never cloned (a `LineBox` can't be):
the stream's end moves it into `Ending` and gives the finishing future a
copy of the counts alone. It is the one place the current query's limit
is kept, and the status line reads it through `QueryView::limit_hit()`,
which ignores what the pattern box holds. Tying the control to the glob
in the pattern box means Enter in it always runs what the box shows, and
that typing a new glob gives the pattern its width back at once.

**A hidden control can't have focus or act.** `Focus::next`, `prev` and
the arrows take a `LimitShown` (`Yes` or `No`) and skip it when hidden.
`handle_key` takes the box as `Option<&mut LimitBox>`, `Some` only from
`limit_box_mut`, so `Raise` needs a shown box.

`App::focus` is a `StoredFocus`, a newtype in `app::input` whose `Focus`
is private. `StoredFocus::get(LimitShown) -> Focus` is the only way to
read it, and reads a stored `Limit` as `Pattern` when the control is
hidden. `set` is the only way to write it and is private to `app::input`,
where `handle_key`, `handle_sheet_key` and `handle_click` are its callers; `new` takes no
argument and starts at the pattern box. `render` reads it through
`App::focus()`, and `handle_key` with whether it was given a box, after
the `Press` filter. `handle_key` stores the focus it read, so a control
that went while it had the focus doesn't get it back when it comes again.
The newtype, not a private field of `App`, holds the rule, because the
driver must lend the focus to `handle_key` beside the pattern box and the
limit box.

Nothing hides the control under focus today: a successful Enter moves
focus to the pattern box itself, no other key there changes the
pattern or issues, and the download sheet never opens over it (no key
in the control opens the sheet, and a click on the Download button takes
the focus first). A later input that does leaves the person in the pattern
box, not on a control that isn't there, where no key would act.

Enter leaves focus in the pattern box because no letter there is a
command, and because a second Enter pressed by habit then only issues the
same glob at the same limit. Kept in the control, it would raise the
limit again whenever the re-run had already stopped a second time.
Appearing never moves focus either.

**Whose limit it is: the TUI's.** `Raise(n)` sets
`Driver::glob_options.max_prefixes`, which starts as `--max-prefixes` and
is what every later query is issued with: a refined or new glob, a
recall, `r`, a pick. It is what restarting with a higher `--max-prefixes`
gives, without losing the cache and the history. Row 33a is its only
writer and `raised` only returns a higher number, so **within one TUI the
limit never goes down**. The next stop shows the limit in force.

The alternative was a limit per glob. Refining `logs/*/x/*` to
`logs/*/x/*.gz` would then stop again at the old limit, the main path
through the TUI, and a history entry would need to store its limit and
show it for `r` to make sense. What the chosen rule gives up is the old,
lower guard for an unrelated broad glob typed later; that listing is
stopped by typing on, as any is.

**What the re-run requests.** A limit is not part of any cached answer:
the cache is asked about listings, first pages, existence checks and
heads, none of which carries one. So the re-run is an ordinary re-issue
(*History*, *What re-issuing does*). It plans the glob from the start,
asks the same questions in the same steps, and the cache answers what the
stopped run received. By stop site (*Discovery limits*):

| Where discovery stopped | What the stopped run left | The re-run |
| --- | --- | --- |
| An `Any` whose output is spent: a finished scan took the set over the limit | every scan that finished, the one that went over included, is `Exhausted`: a scan is never cut at the limit. The scans aborted then are `Open` at their last received page, or Absent if none had arrived. | Hits the finished ones, Resumes the `Open` ones, lists the Absent ones; then the next step's requests |
| A simple append | nothing: it stops before its first request | makes every check |
| Appends, after an `Any` | the `Any`'s scans `Exhausted`; no candidate checked | Hits the scans; checks the candidates |
| A scanning `Any` or a `**`, before its first request (an unchecked set, or carried prefixes, over the limit) | the earlier scans `Exhausted`, and the checks made | Hits those; then this step's requests |

So what the limit cut short is mostly listings that never started, and
the re-run starts them. **No page the stopped run received is requested
again.** Exceptions, all of them the cache's own rules and the same for
`r`:

- a page still in flight when its scan was aborted was never received, so
  it is asked for again: at most one for each scan in flight, which
  `--max-parallelism` bounds;
- an `Open` delimited listing whose token S3 has expired fails its
  resume, which the run reports, and starts over on the run after (rows
  16 and 5 of *How a listing ends*);
- a directory bucket, and a cache that saw an order violation, store
  nothing, so everything is requested again.

These are accepted: each is rare or small, and none gives a wrong answer.
Listings that failed in the stopped run are tried again too.
The re-run sends every match again, from the cache or not. The old rows
stay, dimmed, until its first match (row 12), and its history entry is
the same entry with a new run (H2). As with any cache hit, cached parts
have their listing's age, which the status line shows.

A raise while the stopped query is still `Running` or `Ending`
supersedes it, and the new query waits for its tasks to drop before it
plans (*Draining a stopped query*), so it meets no held lease in normal
running. `**` expansion's cap is not a stop and loses nothing, so it
never brings up the control.

### The status line

`status::line(&App, now: ListedAt) -> StatusLine` is **the one decider**
for what the status line says; `status::words(&StatusLine, &dyn Fit, width) -> StatusWords`
is the one wording map, an exhaustive `match` with no `_` arm. Render calls both
and nothing else words a query's state.

```text
StatusLine = { state: QueryState, news: Option<News>, cache_bytes: usize, age: Age }
QueryState = Asked(Asks)                              a question is up
           | Download(EntryDownload)                  history focused, on an entry with one
           | Prompt                                   empty pattern
           | Typing                                   the deadline is set
           | Listing    { matched, failures, limit,   Running or Ending; what it waits for is
                          waits_for }                 *What a run waits for*'s
           | Complete   { matched }
           | Incomplete { matched, why }
           | Cancelled  { matched }
           | ParseError { message }
Asks       = Quit { downloads, by }                   q pressed, or the window closed, with downloads live
           | Clear { marks }                          Esc pressed in the results with marks
           | Leave(AtStake { downloads, marks })      Ctrl-O or Back, with either to lose
Age        = NotListed | Listing | Listed(Duration)
Matched    = { objects, prefixes: usize, bytes: u64 }  the query's matches so far
News       = Live     { files, total, growing }        the downloads, while the line is about
           | Saved    { files }                        something else (*Downloading § Progress*)
           | NotSaved { missing, total }
StatusWords = { left: Said, right: Vec<Said> }         the right's drawn one after the other
```

The left side, decided in this order:

1. The question asked, if any, gives `Asked`
   (*Downloading § Questions, and what answers them*); then history focus on an entry
   with a download gives `Download` (*Downloading § Progress*).
   `App::followed` says which entry that is.
2. `Ended` with `ParseError` gives `ParseError`, even while the deadline
   is set: the error stays until the next query replaces it.
3. A set deadline gives `Typing`.
4. Otherwise the phase: `Idle` gives `Prompt`, `Running` and `Ending`
   give `Listing`, `Ended` gives its outcome's state.

`Incomplete`'s `why` is worded from the query: an answer that never came is first, and names what
is missing (*What a run waits for § What is missing in the end*); a limit
(`QueryView::limit_hit`) reads "incomplete · prefix limit", and
`Listing`'s adds "prefix limit" the same way. The status line names no
flag: the control beside the pattern box says what the limit is and
raises it. The words are short because the line's right side takes about
30 columns; "2 matches · 1.50 MB · incomplete · prefix limit" fits an
80-column terminal. Listing failures give their count and the first message;
losses give `Lost`'s `Display`. A message is cut to the line's width,
first line only.

**Matched size.** The driver's `Progress` adds each batch to a `Matched`
as it arrives (`Matched::add`), so the count and the size always cover
the same matches, and both grow while the query lists. A common prefix
has no size, so `bytes` is the objects' alone, and the words say so:
"27 matches · 142.80 MB" when every match is an object, "5 matches ·
1.20 MB in 3 objects" when some are prefixes, and the count alone when
none is an object. `count_and_size` is the one wording. The size is in
the status line because the Download button is only as wide as its label.

The right side is the news of the downloads, if there is any, then the cache's
size, then the age. **What the left side says comes first**: when the two don't
fit, the cache's size goes, and then the age. The left side loses its end to the news, marked `…`,
and the news is left out only for what a search waits for, or for what it lacks in the end.

The age describes **the search's rows**, so it always belongs to
the search on screen, or behind the marked list. `cache_bytes` is
`App::cache_bytes`. `Age` comes from `status::age(live, listed_at, now)`,
the one function from a listing's state and time to an `Age`, which the
history calls too: `Listing` while `live`; otherwise `NotListed` when
`listed_at` is `None`, else `Listed(listed_at.age_at(now))`. For the status
line, `live` is the rows' owner being `Live` and `listed_at` is the rows';
with no rows the age is `NotListed`. Words: "not listed yet", "listing",
"listed just now" under 10 s, then "listed 42s ago", "7m ago", "5h ago", "3d
ago". `ListedAt::age_at` is a new named function beside `oldest` and
`newest` (it saturates at zero when `now` is earlier), keeping listing times
uncomparable elsewhere.

The results pane's title comes from the same module:
`status::results_title(&App)` gives "Marked files" over the marked list;
otherwise, when the rows belong to the
query of the current phase, "Results: <pattern> · <count>" and, for a
state other than `Complete`, "· listing", "· incomplete" or
"· cancelled"; when they belong to an earlier query (a new query has
sent no match yet, or ended in a parse error) and there are any, the dim "previous results:
<their pattern>". Its state words and the status line's share one map.

**Cache size.** `CacheStats` has no size. It gains `stored_bytes`,
computed in `Records::stats` with the other counts: over every stored
page's entries and every head record, the entry's inline size plus the
bytes of the strings it owns (key, etag, storage class, checksum
algorithms, restore expiry). It omits allocator, `Arc` and map overhead,
so it is a lower bound on the heap the cache holds. The daemon's `stats`
reply gains `bytes` from it (*Daemon § Stats*). The TUI reads
`Cache::stats()` at start; after that, each `Finished` only marks the
size stale, and the next one-second tick reads it. The cache changes only
while a query lists, and `stats()` walks the whole cache under the
records lock, so it runs at most once a second however fast queries end,
and never on a typing pause.

**Matches.** A row shows the date, size and key as `ls`'s text output
does; a common prefix shows `PRE` and the key. Both surfaces read the
columns from one function, `columns::match_columns`, and `ls` keeps its line
layout exactly. The pane reads them through
`render::shown`, which replaces control characters in the key. Rows are
in arrival order, as `ls`
prints them. The pane shows the rows of its window, and when rows lie
below it, its last line says how many (*Results and history
scrolling*).

### History

The history lists past queries, newest first: this app's own, then those of
earlier runs (*History across runs*). **Everything it shows comes
from the session**: the session records each query as it runs and ends, is
given the earlier ones once, and the TUI draws a snapshot of that record. The
TUI computes no field of
an entry; it derives the age's words, from the entry's `listed_at` and
the clock, as the status line does for the rows, and draws the entry's
downloads, which the driver owns, beside it (*Downloading § Progress*).

**The session's record.** The history is a submodule, `session::history`,
and `Session` holds one `History` behind its own `parking_lot::Mutex`. The
module's types have fields private to it. Its only mutators are
`History::begin(glob, report) -> Recorder`, called by the session when a
run starts, `History::keep(glob)` (H11), `History::adopt(past)` (H12), and the
`Recorder`'s `add`, `end` and `Drop`, each of which does the `RunId` check
below. `History::log_to(writer)` and `History::close()` (H14) set and drop the
query log's writer, and change no entry. Nothing else in `session` can write an
entry. There is one read:

```text
Session::history(&self) -> Vec<HistoryEntry>      newest first; a copy, built field by field

HistoryEntry   (fields private to `session::history`; read through accessors)
  id:         EntryId                stable for the entry's life; never reused
  glob:       String                 the glob as given to `query_glob`
  state:      RunState               of its latest run
  matches:    usize                  of its latest run
  listed_at:  Option<ListedAt>       of its latest run here, once it has ended
  annotation: Option<Annotation>     task 007's slot; always None here

RunState  = Listing | Complete | Incomplete(Partial)
          | Past { ended, ran_at }   an earlier app's run; ended = Complete | Incomplete(Partial)
Partial   = Cancelled | Failed
Annotation                           an enum with no variants (task 007)
```

`HistoryEntry` has no non-test constructor: outside `session::history`
the only way to hold one is `Session::history()`.
`HistoryEntry::for_test(glob, state, matches, listed_at)` lets the
wording tests build each `RunState` without running a query. It is the
only other constructor, and it is part of `test-support`, which only
tests turn on.

`HistoryEntry` is the history's boundary type: the TUI reads it now and
task 009's `list_history` will. It holds plain values, and no
`CoverageReport` or other shared handle crosses into either.

- **An entry is a glob, not a query.** Issuing a glob that already has an
  entry starts a new *run* of that entry and moves it to the top; the
  entry shows its latest run. So "an entry whose last run was partial"
  is an entry whose `state` is `Incomplete`, and re-issuing it updates the
  same entry. The key is the glob text alone. Within a session every
  option that decides what a glob matches (the delimiter, `cross_delim`)
  is fixed: the TUI's come from its config, and the daemon's from its
  flags, one session per connection. The one option that can change is
  the TUI's prefix limit (row 33a), and it decides how far a run may go,
  not what the glob means: runs that complete under different limits
  match the same things. So within a session the same glob always means
  the same query, and an entry stores no limit. An entry that an earlier
  limit cut short reads "incomplete", and `r` or a recall runs it with the
  limit now in force. Because the limit only goes up, no re-run stops
  where an earlier run of the glob got past.
- **Newest first** means by the start of the latest run, ordered by a
  sequence number `History::begin` takes, not by wall time. Past entries have
  no number and come after all that do.
- **`matches`** counts the matches the run's `QueryHandle::next` returned,
  to the client or inside `finish` (which reads and drops a superseded
  query's remaining stream). For the current query that equals the count
  the driver's `Progress` keeps, which the status line still uses (an
  invariant below, asserted after each step). For a superseded run it
  also counts what `finish` drained.
- **`listed_at`** is computed once, when the run ends (H5, H6): the run's
  `CoverageReport::oldest_listed_at` at that moment. The recorder holds a
  clone of the report for this and nothing else. While the run is
  `Listing` it is `None`, and the pane shows "listing" for it anyway. So
  `history()` copies stored values and walks no report. For H6, a drop,
  the age is that of what the run had read when it was dropped.
- **Only parsed queries are recorded.** A glob that fails to parse
  supersedes like any query but creates no entry and changes none: it ran
  nothing, its error is the status line's (*The status line*), and an
  entry for it would have no matches, no age and nothing to resume.
  `Session::query(matcher)` has no glob text and records nothing. Only
  tests call it, and the session oracle's step loop uses `query_glob`
  (*Tests*).
- **No bound, no eviction for size.** An entry is a glob and a few values; the
  cache it describes is itself unbounded until task 015. The past entries are
  at most `PAST_SHOWN`.
- **Every debounced query is recorded, and empty ones are folded
  away.** The session cannot tell a pause from a choice, so each
  debounced pattern starts a run and an entry, and the history then
  removes the empty ones a later run has settled past (*Folding empty
  entries*, below). A pattern typed through is therefore not left behind.
- **Lock order: `queries`, then `history`.** `History::begin` (H1, H2)
  runs inside `Session::launch`, which holds the `queries` lock. No code
  takes `queries` while holding `history`: the recorder's writes take
  only `history`, and `history()` takes only `history`.

**The entry lifecycle.** A run is tied to its entry by a `RunId`, taken
from a history-wide counter in `begin`, and the entry remembers its
latest run's id. The query's `RunningQuery` carries the `Recorder`, which
holds the history, the entry id, its run id and the run's report. Every
write goes through it and is dropped when the entry's latest run is
another. That check is the one rule that keeps a superseded run, whose
`finish` resolves after a newer run of the same glob started (Enter on
the same pattern, or `r`), from overwriting the newer run.

| # | Event | Guard | Does | Test |
| --- | --- | --- | --- | --- |
| H1 | `query_glob(g)` parses; `launch` calls `History::begin(g)` for run `r` | no entry has glob `g` | a new entry: a fresh `EntryId`, glob `g`, run `r` `Listing` with 0 matches and no `listed_at`; it is the newest | `the_history_records_runs_newest_first_and_a_rerun_moves_to_the_top` |
| H2 | as H1 | an entry has glob `g` | a run it replaces while `Listing` is logged first (H13); that entry keeps its id; its run becomes `r`: `Listing`, 0 matches, no `listed_at`; it becomes the newest | `the_history_records_runs_newest_first_and_a_rerun_moves_to_the_top` |
| H3 | `query_glob(g)` fails to parse | — | no entry is created or changed | `an_invalid_glob_leaves_the_history_alone` |
| H4 | run `r`'s `next()` returns `Matches(batch)`: `Recorder::add` | the entry's run is `r` | `matches += batch.len()` | `the_history_records_runs_newest_first_and_a_rerun_moves_to_the_top` |
| H5 | run `r`'s `finish` computes its `RunOutcome`: `Recorder::end` | the entry's run is `r` | `state = RunState::of(&outcome)`; `listed_at = report.oldest_listed_at()` | `the_history_records_runs_newest_first_and_a_rerun_moves_to_the_top`, and `run_state_of_every_outcome` |
| H6 | run `r`'s handle is dropped before its `finish` returns: the `Recorder`'s `Drop` | the entry's run is `r` and it is `Listing` | `state = RunState::of(&RunOutcome::Cancelled)`, since the drop cancelled it; `listed_at` as H5 | `dropping_a_handle_marks_its_run_cancelled` |
| H7 | H4, H5 or H6 | the entry's run is newer than `r` | nothing | `a_superseded_run_never_overwrites_the_newer_one`, and the session oracle's `Overlap` step |
| H8 | H6 | the entry's run is `r` and it has ended | nothing (`end` consumes the recorder's drop as it records the end) | `dropping_a_handle_marks_its_run_cancelled` |
| H9 | any `record_end` (H5, H6, and the H7 and H10 writes it drops) | — | `History::fold` removes every empty entry that some entry started after it and settled; see below. `fold` is idempotent, so a dropped write's call changes nothing unless another run's end left work | `typing_through_non_matches_leaves_only_the_match`, `a_streak_of_non_matches_keeps_the_newest`, `an_unsettled_newer_run_keeps_the_non_match`, `an_empty_run_ending_after_a_newer_settled_run_removes_itself`, `a_cancelled_run_that_never_matched_folds_away`, `a_cancelled_rerun_of_an_entry_that_matched_stays`, `a_failed_empty_run_folds_older_ones_and_stays`, `a_folded_glob_issued_again_gets_a_fresh_id`, and the session oracle |
| H10 | H4, H5 or H6 | run `r`'s entry was removed by `fold` | nothing: `latest` finds no entry | `an_empty_run_ending_after_a_newer_settled_run_removes_itself` |
| H11 | `Session::keep_entry(g)` | — | an entry with glob `g` is *kept*, and its `EntryId` returned: no `fold` removes it, whatever its later runs do. It is never undone. With no such entry, `None` and nothing changes. It takes the `history` lock alone and does not fold: it settles nothing, and marking an entry can't make another removable | `a_kept_entry_never_folds` |

**Folding empty entries** (task 030, the maintainer's rule). Two
predicates on an entry, both private to `session::history`. The stored
`Entry` has `ever_matched: bool`, set by H4 when a write that passed
the `RunId` check adds at least one match and by H12, and `kept: bool`, set by
H11; neither is part of `HistoryEntry`. An entry is kept because it has a
download to show; the session only knows that it was asked to.

```text
settled(e) = e.state is not Listing or Past           the latest run, one of this app's, has ended
empty(e)   = settled(e) && !e.kept && e.matches == 0 && match e.state {
               Complete               => true          it matches nothing now
               Incomplete(Cancelled)  => !e.ever_matched
               Incomplete(Failed)     => false
               Listing, Past          => unreachable by settled(e)
             }
```

The `match` is exhaustive with no `_` arm, so a new `RunState` or
`Partial` fails to compile until it is classified.

**Invariant F: no empty entry has a settled entry whose latest run
started after its own** (by `RunId`, the history's order). So a streak
of non-matches shows only its newest, and a run that settles, matching
or not, removes every empty entry before it back to the previous
non-empty settled entry, whatever their text: typing `logs/2025`,
backspacing to `logs/202`, then `logs/2024*` leaves only `logs/2024*`.
An empty entry newer than every settled one stays, so the last thing
you ran shows even when it matched nothing.

- **Why cancelled counts as empty, once.** A pattern superseded while
  still listing ends `Incomplete(Cancelled)` (H6, or `finish` on a
  dropped stream), and with 0 matches it is as much typing noise as a
  `Complete` non-match. A run cancelled after matching has
  `matches > 0` and is never empty. An entry that has ever matched is
  never empty by a cancel either: `r` or a recall resets it to 0
  matches (H2), and typing over it before its first page must not
  delete an entry that has shown results. A deliberate broad glob
  cancelled before its first match and then refined away from does fold
  away; one cancelled after its first batch has matches and stays.
- **Why failed does not.** `Incomplete(Failed)` with 0 matches is an
  error the user may want to re-issue with `r`; it is settled (it folds
  older empties) but never removed.
- **`History::fold(&mut self)` is the one decider and the only remover.**
  It is called at the end of every `record_end` under the same `history`
  lock that wrote the state, so the invariant holds at every lock
  release and `history()` never sees a violating snapshot. It computes
  the newest settled `RunId` over all entries and keeps an entry unless
  it is empty and its run is older than that. **The entry that just
  ended is folded like any other**: superseded handles finish
  concurrently (the driver's `finishing` set), so an older empty run can
  end after a newer run has settled from a cache hit, and must then
  remove itself. "Remove empties older than the run that ended" is the
  wrong rule this names. `begin` never needs to fold: it makes one entry
  unsettled and settles nothing. Enforcement: `entries` is a private
  field of `History`, so only `session::history` can touch it, and in
  that module `fold`'s `retain` is the one removal; the oracle catches a
  removal anywhere else as a missing entry.
- **Every session folds.** `fold` is in the session, so the daemon and
  task 009's `list_history` see folded history too. An agent has already
  read a superseded 0-match answer when the next query settles; task 009
  may add a session option if `list_history` needs every run.
- **A removed entry is gone, its id with it.** `EntryId`s are never
  reused, so a re-issued glob of a removed entry gets a fresh entry (H1).
  An older run of a removed entry still finishing finds no entry in
  `latest`, and its writes are dropped, as in H7.
- **The selection.** An `EntryId` that names a removed entry is
  unlisted, so the selection falls to the newest entry (*Selection*);
  pinned by the TUI test `a_selected_entry_that_folds_away_selects_the_newest`.

**Testing it.** The session oracle's `HistoryModel` applies the fold
itself, from the model's own run order and states, never by calling
`fold`. **The model is stateful**: it removes globs at each run's end,
in the order the session's runs end, and never filters at check time.
F is necessary but not sufficient: once `y` settles and removes `x`,
re-issuing `y` makes it `Listing` again, and a from-scratch evaluation
of F would wrongly keep `x`. The model also tracks `ever_matched` and
`kept` per glob, reset when a glob is removed; a `Keep` step marks
one. The oracle already compares the
whole snapshot after each step, so a fold that removes too much or too
little fails it. To reach an older empty run ending after a newer one
settled, the `Overlap` step becomes `Overlap { older, newer }` with
independent glob indexes: run A of `older` starts, run B of `newer`
starts, A is cancelled, B finishes, then A finishes. `older == newer`
is the old step and still covers H7. The negative control is
`oracle_catches_a_fold_that_never_runs` (*Tests*), as `skip_run_check`
is for H7.

**`RunState::of(&RunOutcome)` is the one decider for "incomplete", and
the only producer of a `RunState`** other than `begin`'s `Listing` and
`adopt`'s `Past`. It
maps `RunOutcome`, the session's own outcome of a run that ran (from
`terminal_status`), exhaustively: `Completed` → `Complete`, `Cancelled` →
`Incomplete(Cancelled)`, `Incomplete { .. }` → `Incomplete(Failed)`.
`RunOutcome` has no invalid-glob variant, so a parse error cannot reach
an entry by type. H6 also goes through it, with `RunOutcome::Cancelled`.
A handle dropped unfinished has no terminal status, and if its run had in
fact completed, re-issuing it is a cache hit, so the cautious mark costs
nothing. The TUI finishes every handle except at quit.

**What re-issuing does.** Nothing history-specific: `r` issues the
entry's glob as a new query, and the cache decides what it can reuse. A
run that failed or was cancelled partway left each listing it had begun
`Open` at the last page it received (*How a listing ends, and what it
records*: a failure keeps or adjusts the position, rows 12, 16 and 17; a
cancel is a drop, which applies nothing), so the new run **Resumes** from
there and replays what was listed (*Draining a stopped query*: cancel,
`finish`, re-issue, and the re-issued query Resumes); what it had
finished listing is a Hit. A delimited record whose token failed is
`Stopped` (row 16) and is listed again from the start. The new run's coverage
report says so, and its entry shows the new run.

**The pane.** Two lines per entry, in the pane's width; a glob that is cut
ends in `…`:

```text
logs/2026-*/*.gz
  42 matches · 3m ago
```

`status::history_state(&HistoryEntry, Option<&EntryDownload>, now, &dyn Fit,
width) -> String` is the one decider
for the words of an entry's second line, and is an exhaustive `match` over
`RunState`, `Partial` and `Annotation` with no `_` arm. Line 1 is the
glob, from `render::shown` (*The mouse § What is selectable*). Line 2 is the match count (the status line's count words) then,
by state:

| `RunState` | Line 2 after the count |
| --- | --- |
| `Listing` | "· listing" |
| `Complete` | "· <age>" |
| `Incomplete(Cancelled)`, `Incomplete(Failed)` | "· incomplete · <age>" |
| `Past`, `ended` complete | "· ran <time>" |
| `Past`, `ended` incomplete | "· incomplete · ran <time>" |

`<time>` is `ago` of the time since `ran_at`: "ran just now", "ran 3d ago". It is
the query's age, where `<age>` is a listing's. "ran" says so, since nothing is
cached for a past entry and running it lists S3 again. `ran_at` is a `RanAt`,
a type of its own, so it can't be given to `status::age`.

`<age>` is `status::age(state == Listing, listed_at, now)`, worded by
`status::age_words`, the one wording of an `Age`, which the status line
uses too. The pane passes no "listed" to go before a time: "listing",
"not listed yet",
"just now" under 10 s, then "42s ago", "7m ago", "5h ago", "3d ago",
from the same `ago`. The pane is narrower than the status line, and
"listed" is implied there. "incomplete" is a word, so the mark shows without colour;
cancelled and failed runs read alike, since both resume the same way.

**Task 007's slot.** `HistoryEntry::annotation()` returns
`Option<Annotation>`, and `Annotation` has no variants, so it is always
`None` and the `match` on it in `history_state` is empty. When task 007
decides what an annotation means, its variants fail to compile in that
match until each is worded, and their words go at the end of line 2.
Nothing here decides what an annotation is computed from; task 007's
rule that it comes from data the cache holds stands.

**The Marked entry** comes before the newest query while
`QueryView::marked_entry()` says so (*Marking files § The marked list*). It is
an item of the pane's list like the others, for the scroll, the wheel and a
click, and it is no entry of the session's: everything said here of an entry's
fields, runs and folding is of the others.

**Selection.** The history's selected entry is kept as a
`HistorySelected`, `Newest`, `Entry(EntryId)` or `Marked`, not a position,
so it stays on its entry as new entries arrive above it, and follows an
entry that `r` moves to the top. It is written only by a `Move` (row 30), a
`Recall` (row 31), a `Rerun` (row 33), a `d` in the history (row 41), a
download's start (D1) and a click on its row (*The mouse*), each storing the
entry it acted on. The wheel never writes it, and `Show` doesn't either. Until
one of those happens it is `Newest`, the newest query's entry, below the Marked
one, worked out again at every refresh: a new query's entry, arriving on
top, becomes the selection. An id that is no longer listed, because `fold`
removed its entry, and `Marked` once that entry has gone, also select the
newest query's. The selected entry is drawn reversed while the history has
focus. Enter recalls the selected glob into the pattern box (row 31); `r`
issues it at once (row 33). Starting a download selects its glob's entry, or
the Marked one, moves focus there and shows the entry, wherever the wheel had
left the window (D1).

**The wheel doesn't choose an entry.** So a `Newest` selection stays `Newest`
while the window is elsewhere. A new query's entry becomes the selection, as it
does without the wheel, and the window stays where it was turned to. The next
key that acts on the entry shows the new one, and a move starts from it. No
other refresh moves that window either, be it a re-run that moves an entry to
the top, a fold, or the Marked entry coming or going, until the selected entry
comes back into the window by itself, after which it is followed. What stays is the window's place in the list, not its
entries, so one more entry above it moves the lines down by one.

With no entries the pane says "No queries yet".

#### History across runs

The TUI and the GUI append the queries they run to one file, the **query log**,
and at their start show what earlier runs left there. It holds the globs, and one
picked from a result is that result's key; no other key, and no size or listing. `ls`,
`dl` and the daemon neither read nor write it.

```text
{"at":"2026-12-22T16:02:12Z","bucket":"logs","endpoint":"http://minio:9000","glob":"2026-*/*.gz","matches":42,"end":"complete","sign_in":"usual","region":"us-east-1","path_style":true,"delimiter":"/","cross_delim":true}
```

**A stored query is an entry of `session::history` that no run has touched.**
Its state is `RunState::Past { ended, ran_at }`, where `ended` is `Complete` or
`Incomplete(Partial)`. So the one list, its one key (the glob), `EntryId`, the
selection, `RowRef`, Enter, `r` and `d` work on it with no rule of their own, and
running it is H2: the same entry, now with a run. A list kept in the driver would
need a second id and a second rule for duplicates. Only the driver calls `adopt`
and `log_to`, so a daemon's session has neither past entries nor a writer.

| Part of the history | A past entry |
| --- | --- |
| `EntryId` | a fresh one from the same counter |
| `RunId` | none (`Option<RunId>`), and none sorts below every run |
| order | below every entry that has run in this app, however late the log is read; among themselves, the newest line first |
| `fold` | never removes one, and one never counts as the newest settled run |
| `HistorySelected::Newest` | the first query in the list, so the newest past one until something has run |
| "No queries yet" | shown only when there are no past ones either |

These rows continue the entry lifecycle's table:

| # | Event | Guard | Does |
| --- | --- | --- | --- |
| H12 | `History::adopt(past)`, once, when the log has been read | no entry has the glob | a new entry, `Past`, with the line's matches and `ever_matched` set |
| | | an entry has the glob | sets its `ever_matched`, nothing else: this app's run is the later one |
| H13 | H2, H5 or H6 | there is a writer, and the run has matches. For H2 it is the run being replaced, if that is still `Listing`; for H5 and H6 the write passed the `RunId` check | the run goes to the writer's queue, under the same lock; H2's as cancelled, before its matches are reset |
| H14 | `History::close()`, when the app ends | there is a writer | each run still `Listing` that has matches goes to the queue as cancelled, in the order they started; then the writer is dropped. No entry changes. A second call finds no writer and does nothing |

**A run is written if it has matches, however it ended.** One with none is most
often a pattern typed through; with expired credentials each of those fails. A
failed query, and the last one even if it matched nothing, are on screen until the
app ends and not after a restart. A line is never taken back, so a past entry that
is run again and matches nothing folds away once a later run settles, and is back
at the next start with its old count.

If `g` has run here with no matches before the log is read, H12 finds its entry
and sets `ever_matched`: a completed `g` still folds, and one cancelled before its
first page now stays. Once `g` has folded away, H12 adds it as a past entry.

**How the app ends.** Each run is written when it ends or is replaced, so only
the query still listing depends on the way out:

| End | The query still listing |
| --- | --- |
| `q`, the first SIGINT, SIGTERM or SIGHUP; in the TUI Ctrl-C, the input ending, an error; in the GUI closing the window, Quit in a Mac's Dock, the session ending | H14 writes it |
| a second signal, the stop signal's clock, SIGKILL, a panic, a power cut | lost, with whatever the queue or the system had not yet written |

**The file.** `query_log::LogLine` is the boundary: a type of its own with
exactly the fields above, built field by field. The core gains `serde_json` and
`url` for it, both already in the build and permissive.

- **There is no version number.** A field's meaning never changes; a new meaning
  gets a new name. A reader ignores fields it doesn't know, and skips a line it
  can't read, one with an empty glob and one whose `end` it doesn't know.
- `sign_in` is what was chosen to sign the requests with: `"usual"`, the SDK's own chain
  with no profile chosen; `"none"`, no credentials; or `{"profile":"work"}`, that profile,
  picked on the start screen or named by `AWS_PROFILE`. A run under `AWS_PROFILE` still
  signs with the SDK's own chain; only its line names the profile. It never says which
  credentials the chain found.
  **A line without it, or with a value that the reader doesn't know, doesn't say, and is
  shown all the same** if it is good JSON, as every line has to be: `None`, which isn't `"usual"`. It is no part of the `Place`, so
  an app shows its bucket's lines however they were signed in to.
- `region`, `path_style`, `delimiter` and `cross_delim` are the settings that the bucket was
  opened with (*The options*); the region is the name that was asked first, whatever said it.
  Each is read as `sign_in` is, by itself: one that is missing or
  isn't known doesn't say, and the line and the others stand. Nor does a region of more than
  63 bytes, the most that a label of a host's name has: each frame measures what it cuts.
- `at` is when the run ended or was replaced, by the session's clock, in whole
  seconds. It only gives the words their age; one in the future reads "just now".
  **Which line is newer is its place in the log**, so a clock that steps back
  reorders nothing. The screen orders this app's runs by their start, so two that
  overlapped can change places after a restart.
- **Where**: `s3glob/queries.jsonl` in the first of these that is set and
  absolute. It is state, neither configuration nor a cache.

  | System | Directory |
  | --- | --- |
  | Linux, macOS and other Unix | `$XDG_STATE_HOME` |
  | macOS | `$HOME/Library/Application Support` |
  | other Unix | `$HOME/.local/state` |
  | Windows | `%LOCALAPPDATA%` |

  With none there is no history across runs. `query_log::path` is these few
  lines and no crate: `dirs` brings in an MPL-2.0 crate. It doesn't use
  `std::env::home_dir`, which falls back to the password file, so a test that
  cleared its environment would find the person's own log.
- The directories it makes are 0700 and its files 0600, since a glob can hold a
  key's text. On Windows they inherit the profile's access list. What exists
  already keeps its mode.

**Several apps at once.**

- **An append takes no lock.** It opens the log in append mode and makes one
  write call, of a newline and then the line. The system places each such write
  at the end, whole. The newline comes first so that a line cut short by a full
  disk spoils only itself, with no need to read the last byte.
- **Rotation** keeps the log small. An app that has read the log at its start and
  found it above `LOG_LIMIT`, 1 MiB, takes `queries.lock` with `try_lock`, reads
  the size again, and renames `queries.jsonl` over `queries.old.jsonl`. If the
  lock is taken, the size is now small or anything fails, it leaves the log for a
  later start. A lock that is taken is no failure; one that can't be asked for, on a
  file system without locks, is. Two apps that start together need both checks: a second rename
  would put the new, small log over the full one.
- **A reader takes no lock.** It reads `queries.jsonl` first and
  `queries.old.jsonl` second. A rename between the two gives it the same file
  twice, which is harmless; the other way round it would miss that file.
  `query_log::newest` then puts the old file's lines before the current one's,
  drops other places' lines, keeps the last line of each glob, and of those the
  newest `PAST_SHOWN`. In any other order another bucket's lines would hide this
  one's, or use up the 1,000. If another app also appends between the two reads, a
  glob can show its previous line until the next start.
- An append that opened the log just before a rename lands in the old file, and is
  read from there.

What another app adds shows at the next start.

**The bound** is the last 1 to 2 MiB of lines, over all buckets: several thousand
runs. It counts lines, not queries, so a query run once drops out sooner when
others are run again and again. A read takes at most the last 8 MiB of each file,
through `Read::take`, and drops the first line when it starts partway. Only a
rotation that keeps failing, or a file that isn't ours, is larger. An app
takes at most the newest `PAST_SHOWN`, 1,000, queries, because `apply` copies the
whole snapshot after every input.

**Which bucket.** An app shows the lines of its `Place`: the bucket's name, and
the endpoint's scheme, host and port, absent for AWS's own.
The only one ever written comes from `Place::of(&BucketIdentity)`; one read back
is only compared with it, or, once the person agrees, put in the start screen's field.
So a user name, a password, or a token in the endpoint's path or query string reaches neither
the file nor a log line. The cost: two stores behind one host that differ only by path share
the history of a bucket name they both have. With an endpoint that doesn't parse there is no
history across runs. Of the credentials only `sign_in` is stored.
**The region, the path style, the delimiter and `cross_delim` are in the line but no part of the
`Place`**, though the last two change what a glob matches. The start screen puts them back with
the row (*The options*). In an open bucket a past entry says what its run found, which stays
true, and running it is like typing it, under the options now in force. As part of the key they
would hide a whole history on the day a default changes.

**Turning it off.** `--no-history`, or `S3GLOB_HISTORY=false` (`0`, `no` and `off`
too). Off, the log is neither opened nor created. They are in `GlobalOpts`; the
help says that only `tui` and `gui` use them. A flag wins over the variable, and
the later of `--no-history` and `--history` (hidden) over the earlier: the two
override each other, as `--cross-delim`'s pair does, and the variable is in a
hidden option of its own, since clap takes a variable's value for a typed flag.
`GlobalOpts::history` decides, and
`the_later_history_flag_wins_and_any_wins_over_the_variable` checks each value of
the variable against each flag and both orders.

**No disk call is on the app's thread.** `Driver::new` starts one task, through
`crate::spawn` and on a `RunControl` of its own. It reads the log, rotates it if
it is too big, then writes what is queued, one call at a time, each in
`run_blocking`. H13 only sends on an unbounded channel.

- The first frame doesn't wait: the entries arrive as `Input::Past` (row 49). On a
  home directory that hangs they never do, and one pool thread is stuck.
- `Driver::close` also calls `History::close`, before it cancels the searches, so
  that the one still listing gets its line. Its future waits for the queue as
  well, for at most `LOG_WAIT` (500 ms), at the same time as for the downloads and
  the searches, and so within `STOP_WAIT`. The futures of a second call wait for
  the same queue, since each waits for the task's `RunControl` to drain.
- **A failure shows nowhere in the app.** The first one is a `debug!` line that
  names the file, never a glob; `s3glob -v tui` prints it when it ends. A missing
  log is no failure. A warning would greet each quit on a read-only home.

**What changes for an app.** `driver::Config` gains `log: Option<PathBuf>`,
`None` for off, which each program gives `connect` from
`query_log::path(&opts)`. `Input` gains `Past`, which only `poll_input` makes.
`Driver`'s functions keep their signatures.

| Rule | Decider |
| --- | --- |
| Whether there is a log, and where | `query_log::path`, from `GlobalOpts::history` and the environment |
| Whose lines an app shows | `Place::of`, and equality |
| What the log says | `query_log::last_lines`, for `newest` and `saved` |
| What a line says of its sign-in | `SignIn::of`, with `credential_process::usual_profile` |
| Whether a run is written | `session::history`'s one function that sends to the queue, which H2, H5, H6 and H14 call |

| Invariant | Enforced by |
| --- | --- |
| Once closed, a glob has a line from this app exactly when some run of it here added a match to its entry (H4) before the close, the bound and a failed write aside | H13 and H14; `prop_a_restart_shows_what_was_logged` |
| A glob has one entry, and a past one is below all that have run | `adopt` and `begin` look the glob up under the lock; `None < Some`; the same property |
| The log holds no key, size, listing or credential, beyond a glob's own text and a profile's name | type: `LogLine`'s fields, `SignIn`, `SavedSettings`, and `Place`, whose fields are private; `a_line_holds_only_its_fields`, on an endpoint with a user name, a password, a path and a query string |
| No app loses another's line but to the bound | one write call for each append, and rotation's two checks; `appends_and_a_rotation_lose_nothing`, `a_log_is_rotated_once` |
| No call on the log is made by the app's thread or an async worker | `query_log`'s file functions are private to it, and its task calls them in `run_blocking`; `a_log_that_hangs_delays_nothing` |
| No test or tape reaches the person's log | below |

**Tests**, each at the lowest layer that sees its rule:

- In `query_log`: `a_line_holds_only_its_fields`, which compares the line's text;
  `a_line_names_the_profile_that_was_chosen`, each access in each environment;
  `a_line_of_either_age_reads`, lines without `sign_in` and the settings and with values of
  each that it doesn't know, and new lines through a copy of the `LogLine` without them; and
  `the_log_is_where_the_system_keeps_state`, a table over each system, whose name is an
  argument.
- `prop_the_log_is_the_newest_line_of_each_query`: steps of an append, a torn
  tail, an unreadable line, a rotation, and a read with a rotation between its two
  files, for two `Place`s, on real files with a small limit, against an oracle that
  keeps both files' lines in memory. Mutations: an append leaves out the newline;
  the reader reads the old file first; `newest` drops other places' lines last.
- `appends_and_a_rotation_lose_nothing`: threads append while one rotates.
  Mutation: an append in two write calls.
- `a_log_is_rotated_once`: two apps find the log too big; one rotates it and
  appends, then the other tries. While the lock is held, a big log stays where it
  is, and so it does when locking fails, which is reported. Mutations: no second size check, which puts the small log over the full one;
  no lock.
- `prop_a_restart_shows_what_was_logged`, on `History` alone: runs that start,
  match, end and overlap, of one glob too, an `adopt` at any point, a close, then a
  second `History` that adopts the lines, each compared with a model after every
  step. Mutation: H2 logs nothing. The session oracle keeps its steps, so its saved
  seeds still replay their cases.
- Through the driver: `past_queries_show_below_this_runs_and_run_again`;
  `ending_logs_the_query_still_listing`, which stops twice; and, under
  `cfg(unix)`, `a_log_that_hangs_delays_nothing`, where the log is a FIFO, whose
  `open` blocks: a query runs, and the stop takes `LOG_WAIT`. It opens the other
  end before it returns, since a runtime waits for its blocking threads.
- In `tests/tui_pty.rs`, `a_killed_tui_leaves_its_history_to_the_next`: a query
  completes, SIGKILL once its line is in the file, and the next start shows it.
  `a_run_under_aws_profile_names_it`: the built program's line has the profile, and
  the start screen's row says it.

**What keeps tests off the person's log:**

- **In a test's process**, clippy's `disallowed-methods` lists `query_log::path`,
  the only way to the real one, with an `expect` in each program's start alone.
- **For the built program**, `tests/tui_pty.rs`, the one test that starts the TUI,
  clears its environment and sets `HOME` to a temporary directory, which decides
  the log's place on Linux and macOS. It is `cfg(unix)`; on Windows a cleared
  environment has no `LOCALAPPDATA`, and so no log.
- **Each tape** in `demo/` that starts the TUI has the line
  `Env S3GLOB_HISTORY "false"`, which `every_tape_turns_the_history_off` checks.

**What Linux can't show.** That an append in append mode is whole on macOS and
Windows, and that Windows lets the log be renamed, and the old one replaced, while
another app has it open, as Rust opens files for shared deletion. CI's Windows job
runs `cargo nextest run -p s3glob-core -E 'test(query_log)'` for that, beside
clippy; the macOS run is by hand.
On a network file system two appends at once can overwrite each other, which costs
a line.

### Marking files

A person can mark files in the results of any number of searches, and
download exactly those. **A mark is on a file, not on a row**: it is found by
the file's key, holds what a download needs from the listing, and outlives
the rows, the query and the history entry it was made in.

On an 80-column terminal, with `logs/a.gz` marked in an earlier search and
the second row selected after Space marked it:

```text
┏ Results: logs/* · 4 ━━━━━━━━━━━━━━━━━┓┌ History ─────────────────────────────┐
┃* 2026-01-02T03:04:05Z   1.2MB logs/a…┃│Marked: 2 files · 12.40 MB            │
┃* 2026-01-02T03:04:06Z  11.2MB logs/b…┃│  Enter: show them                    │
┃                           PRE logs/2…┃│logs/*                                │
┃  2026-01-02T03:04:07Z   980kB logs/c…┃│  4 matches · just now                │
┃                                      ┃│logs/a*                               │
┃                                      ┃│  1 match · 3m ago                    │
┗ 2 marked · 12.40 MB ━━━━━━━━━━━━━━━━━┛└──────────────────────────────────────┘
┌ s3://bucket ─────────────────────────────────────────────────────────────────┐
│4 matches · 13.38 MB in 3 objects            cache 1.20 MB · listed just now  │
│Space: mark · Shift+↑↓: mark run · Esc: clear marks · d: download · q quit    │
└──────────────────────────────────────────────────────────────────────────────┘
```

#### What a mark is

```text
Mark    = { object: S3Object, source: Arc<Source> }
Source  = { glob: String, lead: LiteralLead }               the search it was marked in
Marks   = { files: BTreeMap<key, Mark>, total: Matched, sources: BTreeMap<glob, (Arc<Source>, usize)> }
Marking = ToggleAndDown | Toggle | RunDown | RunUp
MarkRefusal = Prefix
```

`Marks` is a field of `QueryView`, its fields are private to `app::marks`,
and only `Driver::apply` changes it. One TUI has one bucket, so a key names
one file. `sources` counts the marks made for each glob. A search is its glob
here: a re-run, a raised limit, and the same glob typed or recalled again are
new queries with the marks of the first.

**What removes a mark**: Space, a click in the mark column, and the clear
that Esc asks about. Nothing else does: no search, `r`, raised limit,
emptied pattern, folded entry, resize or download.

**`marks::can_mark(&PrefixResult) -> Result<&S3Object, MarkRefusal>` is the
one decider for whether a row can be marked**: an object can, and a common
prefix can't (`Prefix`). `Marks::add` takes the object it returns, so a prefix
can't be marked by mistake. The rows of an earlier search, still on screen
and dim, can be marked like any others: `Rows` hold their search's
`Arc<Source>`, so the mark belongs to the glob that found it.

A refusal is `QueryView::refused`, worded by
`status::refused_words` on the status block's second line in place of
the key hints: "only files can be marked · Tab: list what is under this
prefix". The next key press or press of the left button takes it away, and so
does the wheel when it leaves the refused row off screen: the words are about
the selected row, and Tab would then only show it. The notice of a copy wants the same line, and the two never meet: each press
that can end in a refusal drops the copied text first.

**A mark keeps the size and date from when it was made**, whatever a later
search lists for the key. So the size shown for a mark, and every total with
it, may be old, and may differ from the row's. The download gets the file as
it is then, as every download does. Unmarking the key and marking it again on
a search's row takes that row's. A marked file that has since been deleted is
found out only by the download, as a failed file.

#### The mark column and the count

**The first two columns inside the results' border are the mark column**,
`render::MARK_WIDTH`: `*` on a row whose key is marked and a space on any
other, then a space. It is always there, so the first mark moves nothing.
The date, size and key are one space apart, so what is before the key takes
31 columns, and the key has 7 on 80 columns.

`*` is a character, so a marked row shows without colour. The selected row
is reversed whole, its `*` included, so marked, selected, both and neither
are four different looks. The mark is in `Shown::lead`, which is never
selected or copied (*The mouse § What is selectable*), so **copied text never
holds the marker**.

**The count and size are on the bottom border of the results' place**,
"3 marked · 12.40 MB", while there are any marks. The download sheet and a preview, which
are drawn in that place, have them on their own border. So they show from every
focus, and beside every use of the status line: the question of `q` and a
download's progress take the whole of that line, and would hide them there.
`status::marks_words(Matched)` words them, for the border and for the history's
Marked entry.

#### Keys and clicks

`QueryView::mark(Marking)` applies one, from `KeyOutcome::Mark` (query row
45). "The row" is the selected one, or the clicked one, of what the results
show: a search's rows or the marked list. "Moves" is `Scroll::moved`, so the
last row has nothing below it and the view follows. A key gets here only with
the selected row on screen (*Focus and keys*).

| # | `Marking` | An unmarked file | A marked file | A prefix (never in the marked list) | No row |
| --- | --- | --- | --- | --- | --- |
| K1 | `ToggleAndDown`: Space | marks it, moves down; on the last row it stays | unmarks it, wherever it was marked, and moves down; on the last row it stays | refused; doesn't move, so the words are about the selected row | nothing |
| K2 | `Toggle`: a click in the mark column | marks it | unmarks it | refused | unreachable: a click is on a row |
| K3 | `RunDown`: Shift+Down | marks it, moves down, marks the row it lands on; on the last row it marks and stays | it stays marked; moves down and marks the row it lands on | moves down and marks the row it lands on | nothing |
| K4 | `RunUp`: Shift+Up | as K3, upwards; on the first row it marks and stays, and doesn't go to the pattern box as Up does | as K3, upwards | as K3, upwards | nothing |

- **A run only ever marks.** Going back over it leaves it marked. A run past
  the last file wanted is corrected with Space, which unmarks the row the run
  ended on. So no anchor is kept, and what a key does never depends on the
  keys before it. A run is never refused: over prefixes, two in a row
  included, it moves and says nothing.
- **Space is a command in the results.** Everywhere else it is text: from the
  button, the history and the sheet it goes to the pattern box. A glob that
  begins with a space needs Shift-Tab first. No letter changes its meaning.
- Some terminals keep Shift with an arrow for themselves, or send the arrow
  alone, which only moves. Space does the same work a row at a time. Shift
  with PgUp, PgDn, Home or End moves, as without Shift.
- **A click in the mark column also selects the row and focuses the
  results.** A click anywhere else on the row only selects. A drag that
  begins in the mark column selects the key's text from its first character,
  as one from the date does, and marks nothing.

**Esc in the results takes away one thing**, the first of these that there is
when it is pressed. `QueryView::esc_does() -> EscDoes` is the one decider, a
closed enum with a variant for each row, `Clear`, `TakeAway`, `LeaveList`,
`Ask` and `Nothing`:

| # | What there is | Esc does |
| --- | --- | --- |
| E1 | the question "clear 3 marks?" | clears all the marks |
| E2 | `q`'s or Ctrl-O's question, selected text (a press or a drag in progress included), or a mark's refusal | takes away all of these there are, and asks nothing |
| E3 | the marked list | goes back to the search's results |
| E4 | marks | asks: "clear 3 marks? · Esc again: clear" |
| E5 | none of these | nothing |

Every key press drops the question, the selection and the refusal before it
acts, so `Driver::apply` calls `esc_does` before that, and query row 47 acts
on the answer. Esc in the middle of a drag drops the selection as any key
does: the rest of the drag and its release copy and mark nothing.

The question takes the status line whole, as `q`'s does:

```text
┗ 3 marked · 12.40 MB ━━━━━━━━━━━━━━━━━┛└──────────────────────────────────────┘
┌ s3://bucket ─────────────────────────────────────────────────────────────────┐
│clear 3 marks? · Esc again: clear                                             │
```

**One question at a time, by type**: `QueryView::asked: Option<Question>`, where
`Question = Quit | ClearMarks | Leave`. `apply` takes it out before it acts on
any key press, or press of the left button that is not on an answer. Only the
question's own key or a click on an answer puts the answer in force: Esc
answers `ClearMarks`, `q` answers `Quit` and `y` answers `Leave`
(*Downloading § Questions, and what answers them*). Any other key withdraws it and does its own work, but for `n`
under `Quit` and `Leave` (*Downloading § Focus, `d`, `x` and `q`*), so `q` under
"clear 3 marks?" is a first `q`, which quits when no download is running, and
the question promises nothing about other keys. The last live download ending
withdraws `Quit`, and `Leave` when nothing is marked, never `ClearMarks`.
`ClearMarks` is asked only by a key in the results, and the focus can't leave
them without a press, so the second Esc is always there too. The Esc that closes
the sheet goes to the sheet and never comes here. Outside the results Esc clears
nothing.

Only Esc, Esc, or Esc and a click on Yes, clears the marks, and no printable
character is an Esc, so typed text can't.

#### The marked list

**While there are marks, the first entry in the history is "Marked"**, above
the newest query. Its first line is "Marked: 3 files · 12.40 MB" and its
second how its downloads are doing (*Downloading § Progress*), or
"  Enter: show them". It is the TUI's, not the session's, and stays without
marks while the list is shown or a download of marked files has been started,
since it is where that is followed. Its first line is then "Marked: no
files". `QueryView::marked_entry()` is the one
decider for whether it is there. The words of its first line are the item's
`lead`, so it can't be taken for a glob when text is selected.

Enter on it shows the marked files in the results pane, in the order of
their keys, and moves the focus there:

```text
┏ Marked files ━━━━━━━━━━━━━━━━━━━━━━━━┓┌ History ─────────────────────────────┐
┃* 2026-01-02T03:04:05Z   1.2MB logs/a…┃│Marked: 2 files · 12.40 MB            │
┃* 2026-01-02T03:04:06Z  11.2MB logs/b…┃│  Enter: show them                    │
┃  2026-01-02T03:04:07Z   980kB logs/c…┃│logs/*                                │
┃                                      ┃│  4 matches · just now                │
┗ 2 marked · 12.40 MB ━━━━━━━━━━━━━━━━━┛└──────────────────────────────────────┘
┌ s3://bucket ─────────────────────────────────────────────────────────────────┐
│4 matches · 13.38 MB in 3 objects            cache 1.20 MB · listed just now  │
│Space: unmark · Tab: run · Enter: edit · d: download · Esc: back · q quit     │
└──────────────────────────────────────────────────────────────────────────────┘
```

Here Space has just unmarked `logs/c.gz`, whose row stays until the list is
left, so a slip can be undone with Space again. The list is
`QueryView::marked_list: Option<MarkedList>`, a copy of the marks made when it
is shown, `{ files: Vec<Mark>, scroll: Scroll }`. A `*` still means that the
key is in `Marks`, and marking again puts back the list's `Mark`, `source`
included. Nothing can be marked from elsewhere while it is shown, so it holds
every mark. The search's `Rows` stay behind it with their scroll, and go on
taking matches; the status line goes on describing that search.

| Event | The list isn't shown | It is shown |
| --- | --- | --- |
| Enter on the Marked entry (`ShowMarked`, query row 46) | shows it, from the top; with no marks it is empty and says "no marked files" | made again from the marks, from the top: files unmarked in it are gone |
| Space, Shift+Up, Shift+Down, a click in the mark column | on the search's rows | on its files, K1 to K4 |
| moves, the wheel, a resize, a click, a drag | on the search's rows | on its own scroll and rows |
| Tab, Enter (a pick) | picks the search's row | picks its file. Tab runs it, which leaves the list; Enter only fills the box |
| Esc | E1, E2, E4 or E5 | E2 or E3 |
| `d` | the sheet, about the search | the sheet, about the marks |
| a query is issued, or the pattern is emptied (`retire_current`) | — | left |
| a history entry's glob is put in the box (`Recall`, `Rerun`, `d`) | — | left, even when that glob is the current query's and nothing is issued |
| matches, a listing's end, a finished download, a tick | — | stays |

#### Downloading marked files

**The sheet says what it is about, and opens on marks only when the person
is plainly working on them.** `sheet::offer(Opener, ResultsShow, in_box: &str,
BoxHolds, &Marks) -> Offer { about, first }` is the one decider. `Opener` is
`Box` for the button and for `d` over a search's rows, `Entry` for `d` on a
query's entry, and `Marks` for `d` in the marked list or on the Marked entry:
the three outcomes a key or click has for opening it. `in_box` is the box's
glob, and `BoxHolds`, `Issued` or `Other`, is whether that is the current
query's. `QueryView::box_holds` makes it from
`QueryView::issued_is`, which rows 39 and 40 and the deadline ask too, so the
sheet and the query it issues can't disagree. For `d` on a query's entry, that
entry's glob is in the box by then. `about` is `Search` or `Marked`:

| Opened by | Shown in the results | `about` | What opens on | Other choices |
| --- | --- | --- | --- | --- |
| `d` in the results, or the button | a search, with at least one mark made in a search for the box's glob | `Search` | "N marked" | the matches; with later ones while listing; the selected row |
| the same | a search, with no such mark | `Search` | the matches | with later ones while listing; the selected row; "N marked" when there are marks |
| `d` in the results, whatever the box holds, an empty box included | the marked list | `Marked` | "N marked" | none |
| the button, when the box holds the current query's glob | the marked list | `Marked` | "N marked" | none |
| the button, when the box holds anything else | the marked list | `Search` | as for a search shown | as for a search shown |
| `d` on a query's entry in the history | either | `Search` | the matches, since it names that entry | as in the second row |
| `d` on the Marked entry | either | `Marked` | "N marked" | none |

A sheet about a search is about the box's glob, which is run first when it
isn't the current query's (query row 39). "Made in a search for the box's
glob" is that glob in `Marks::sources`. So marks made only for other globs
never become what `d`, Enter takes, though What offers them one press of Left
away, and the sheet's border counts them. Marks from several searches are one
choice: when some were made for other globs, the set line says so, "5 objects
· 12.40 MB · 3 of them marked in other searches".

**The open sheet remembers `about`**, a field of `Sheet` that nothing changes
until it closes. `first` is used once, as What's value at opening. What's
other values are `sheet::choices(About, Listing, &Marks)`, asked for by its
Left and Right, its drawing and the hints. That needs no opener and no box,
since neither can change under an open sheet, and it is asked again rather
than kept because the listing can end. A sheet about the
marks has one choice, so there What has no `‹ ›` and its hints don't name the
arrows.

```text
┏ Download ━━━━━━━━━━━━━━━━━━━━━━━━━━━━┓
┃What    ‹ 2 marked ›                  ┃
┃To      .                             ┃
┃Paths   from first glob               ┃
┃Flatten no                            ┃
┃                                      ┃
┃2 objects · 12.40 MB · 1 of them      ┃
┃marked in other searches              ┃
┃Overwrites files already there.       ┃
┃→ a.gz                                ┃
┃→ b.gz                                ┃
┗ 2 marked · 12.40 MB ━━━━━━━━━━━━━━━━━┛
```

A plan of marked files reads `Marks` alone. It needs no query and issues
none, so a glob in the box that doesn't parse, or that matches nothing,
doesn't stop it. With no marks it is `StartRefusal::NoMarks`, "no
marked files: Esc, then Space marks one in the results". A listing may go
on: the set is what is marked at Enter.

**One strip for the whole set.** Two marked files never differ in what is
taken off their paths, so `logs/a/x` and `logs/b/x` never both become `x`:

| Paths | Strips from every marked file | `logs/a/x` from `logs/a/*` and `logs/b/x` from `logs/b/*` |
| --- | --- | --- |
| from first glob | the directories that the literal leads of all their searches share | `a/x`, `b/x` |
| absolute | nothing | `logs/a/x`, `logs/b/x` |
| shortest | the directories that all their keys share | `a/x`, `b/x` |

Marks from one search share one lead, so there from first glob is what it is
for the search itself. A mark from another search can only make the strip
shorter, for all of them, and the sheet's preview shows it. Each lead starts
every match of its search, so what they share starts every marked key.
`LiteralLead` needs one operation for this, in its own module, since its
field is private: `LiteralLead::shared_with(&self, &LiteralLead) ->
LiteralLead`, the longest text both start with, cut between characters.
`Marks::lead()` folds it over `sources`, and `prefix_to_strip` cuts the
result after its last `/` as it cuts any lead. `Marks::common()` is the
`CommonDir` of the first and the last key alone: in sorted keys, what those
two share, all between them share.

**A shared strip can make a key refused** that its own search would download.
`a/y` from `a/*` and `a//b/x` from `a//b/*` share `a/`, which leaves `/b/x`
of the second. `download::local_path` refuses that as absolute, so the
preview shows the refusal and the download counts a failed file. Nothing is
written outside the destination or over another file. Absolute paths download
it.

**A download of marked files belongs to the Marked entry.** `Download` holds
`of: DownloadOf`, `Glob(String)` or `Marked`, and `downloads::of_entry` and `x`
match an entry by it. So its progress, its result and its cancel are on one
entry that no search moves or folds. D1 selects that entry, and calls
`Session::keep_entry` only for a `Glob`. The set is `SetOf::Marked`; its result
reads "saved 3 marked files" and never "all".

**A download, however it ends, leaves the marks as they are.** They are wanted
again when the destination was wrong or a file failed, and marks that went by
themselves, seconds later, would do so while the person was marking more.
Esc, Esc clears them.

**Quitting doesn't ask about marks.** `q` already asks about the one thing
that leaves work half done, a running download. Marks stay after they are
downloaded, so a question about them would come at nearly every quit of a
person who uses them, and be answered without reading.

#### Cost

Nothing walks a listing, which can have 500,000 rows. A mark, an unmark and
drawing one row are a lookup by key, and an arriving batch costs the marks
nothing. `total` and `sources` are kept as marks come and go. The sheet reads
those, two keys, one lead for each search that has marks, and the first files
for its preview. The marks are walked in two places, each at one key press:
Enter on the Marked entry, which copies them, and Enter in the sheet.

A mark takes its key twice, an `S3Object` and a pointer, some hundreds of
bytes, and the marked list doubles that while it is shown. Marks are made by
hand, at most two for a key press, so thousands of them stay in the low
megabytes and need no limit. All the matches of a search are What's first
choice, not a mark each.

`prop_marks_match_a_from_scratch_count` holds `Marks` to an oracle: over generated
marks and unmarks of a few keys, from rows with different sizes, globs and
leads and from the list, and clears, after every step `total`, `sources`,
`lead()` and `common()` equal those counted afresh over a plain list of the
marks. `the_marks_cost_a_draw_a_lookup_a_row` counts what a draw, the sheet
and an arriving batch look at, with few marks and with many.

#### Tests for marking

`mark_table_is_exhaustive` enumerates `Marking` × the row's kind × what the
results show, `esc_table_is_exhaustive` what there is to take away × whether
there are marks, and `the_sheet_offers_what_the_person_is_working_on` the
opener × what is shown × the box (the current glob, another, empty) × the
marks (none, some made for the box's glob, only for others) × `Listing`; each
through exhaustive `match`es, and each fails until a new case is classified.
The rest:

- `the_sheet_offers_what_the_person_is_working_on` also goes through the
  driver: mark a file, then `r`, or a raised limit, or a stray letter that is
  issued and the glob recalled; `d` opens on "N marked" after each. Mutation:
  key `sources` by query. And two more: a glob with marks is recalled, and `d`,
  Enter pressed before its first match saves the marked files; and a file is
  marked on rows left under a glob that doesn't parse, where `d` shows
  `BadGlob`, since the mark is the earlier glob's, and Left reaches "N
  marked", which can start.
- `space_marks_the_selected_file_and_moves_down`: again unmarks; the last
  row; the border's count and size after each; and Space elsewhere is text.
- `shift_arrows_mark_a_run_and_never_unmark`: down, back up, both ends (the
  focus stays in the results), over a prefix, over files already marked.
- `a_prefix_cannot_be_marked_and_says_so`, by Space and by a click; the next
  key brings the hints back. A run over two prefixes moves and says nothing.
- `a_click_in_the_mark_column_marks_the_row`: both its columns and not the
  third, from every focus but the limit control; and a drag from it copies the key alone.
- `a_mark_outlives_its_search`: one case for each way of replacing a query, a
  glob that doesn't parse and an emptied pattern included, and one for a
  folded entry. The count stays, and a later search that finds the key draws
  its `*`, where Space unmarks it. Mutation: `retire_current` empties `Marks`.
- `a_mark_keeps_its_size_until_it_is_made_again`: a re-run lists the key with
  another size: the mark and the total stay; Space twice on the row takes the
  row's; Space twice in the marked list puts back the mark's own.
- `esc_asks_before_it_clears_the_marks`: the words; the second Esc clears;
  any other key and a left press elsewhere keep them and withdraw the question; under
  `q`'s question, a press, a drag, copied text and a refusal the first Esc
  only takes that away; the last download ending leaves the question; and Esc
  in the sheet, then one Esc, only asks.
- `no_typed_text_clears_the_marks_or_takes_old_ones`: with marks made for
  another glob, the strings of `only_the_listed_strings_start_a_download`
  from every focus but the limit control: the marks that no Space unmarked are all there, and
  nothing marked is downloaded unless a Space in the string marked a file for
  this glob, or the string began in the marked list, or it began on, or its
  moves reached, the Marked entry.
- `a_resize_keeps_the_marked_lists_selection_in_view`, and
  `the_newest_query_is_selected_once_the_marked_entry_is_gone`.
- `the_marked_list_shows_unmarked_files_until_it_is_left`: unmark, mark
  again with the same lead, and each way of leaving; the search's rows and
  selection are as they were, with matches that arrived meanwhile.
- `marked_files_from_two_searches_keep_apart`: `logs/a/x` and `logs/b/x`,
  each path mode, with and without flatten: the preview and the files on
  disk. Also `a/y` and `a//b/x`: refused by from first glob and shortest,
  saved by absolute. Mutation: strip each by its own lead.
- `marks_from_one_search_strip_as_the_search_does`, for each pattern of
  `test_prefix_to_strip`'s table.
- `prop_shared_with_is_a_lead_of_both`, a property beside `LiteralLead`: it starts
  both, no longer text does, and the order doesn't matter.
- `a_marked_download_lives_on_the_marked_entry`: progress, `x`, "saved 3
  marked files", with the searches it came from replaced; the entry stays
  after the marks are cleared, reading "Marked: no files"; and the marks are
  there after each outcome.
- `the_marks_show_from_every_focus`: also under both questions, a download's
  progress, a copy's notice and the sheet; with six-digit counts at 80
  columns; and the four looks of a row, from the buffer's symbols and its
  reversed cells.
- `quitting_with_marks_does_not_ask`.
- `marks_and_esc_change_no_query`: query rows 45 to 48, in every phase.

### Downloading

The Download button turns the matches on screen, or the marked files, into
files on disk. The
whole path from the pattern box is Tab, Enter, Enter: the first Enter
opens the *sheet*, already filled in, and the second starts the download
and moves focus to the query's history entry. From the results or the
history it is `d`, Enter.

There is one downloader. The TUI chooses objects and settings, and
`download` (the module `dl` runs on) maps keys to paths, fetches, writes
and counts.

#### The sheet

On an 80-column terminal, while the query lists:

```text
┏ Download ━━━━━━━━━━━━━━━━━━━━━━━━━━━━┓
┃ What    ‹ matches so far ›           ┃
┃ To      .                            ┃
┃         /home/me/work                ┃
┃ Paths   from first glob              ┃
┃ Flatten no                           ┃
┃                                      ┃
┃ 42 objects · 142.80 MB · still       ┃
┃ listing · 3 prefixes left out        ┃
┃ Overwrites files already there.      ┃
┃ → 2026-01/a.gz                       ┃
┃ → 2026-01/b.gz                       ┃
┃ … and 40 more                        ┃
┗━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━┛
```

The sheet is drawn in the results pane's area, so the history, where the
download will appear, stays in view. It is `Over::Sheet`, one of the things that
can cover the lists (*Previewing a file*), and while it is open every key goes to it and the mouse does nothing. It
has the thick border, and the control it was opened from, which keeps the
stored focus, is drawn plain.

| Field | Values | First value |
| --- | --- | --- |
| What | while the query lists: matches so far; all, with later matches; the selected row. Once it has ended: all matches, or "matches found" when the listing was not whole; the selected row. Last, "N marked" when there are marks | the matches, or "N marked" as `sheet::offer` decides (*Marking files § Downloading marked files*) |
| To | a `LineBox`: a directory; a relative one is relative to where the app was started | *Where To starts* |
| Paths | from first glob, absolute, shortest: `dl`'s `--path-mode` | from first glob, `dl`'s default |
| Flatten | no, yes: `dl`'s `--flatten` | no |

A sheet that a preview opened is about its one file (*Previewing a file § Past the limits, when asked*): What has one value, the key.

What is stored as `Matched`, `WithLater`, `Row`, `Marked` or `File`. The marks can't
be added to or removed while the sheet is open, since keys go to it and the
mouse does nothing. `WithLater` is offered
only while the query lists, and once the listing has ended it reads as
`Matched`, which is then the same set. So a listing that ends under an
open sheet changes the words and never what the person asked for.

The set line gives the count and size, then what they cover, then the
prefixes left out. One exhaustive `match` over `PlannedSet` words the
middle part, and names the `Matched` value to go with it:

| `PlannedSet` | The set line says | What's value |
| --- | --- | --- |
| `Fixed(Whole)` | nothing more | "all matches" |
| `Fixed(SoFar)` | "still listing" | "matches so far" |
| `Fixed(Incomplete)` | "listing incomplete" | "matches found" |
| `Fixed(ListingStopped)` | "listing stopped early" | "matches found" |
| `Fixed(Row)` | nothing more | the row's key |
| `Fixed(Marked)` | nothing more; in a sheet about a search, "3 of them marked in other searches" when some were | "N marked", N being `Marks::total`'s objects |
| `Growing` | "later matches join until you run another glob" | "all, with later matches" |

To, Paths and Flatten keep their values from the last download started in
this TUI, so a second download to the same place is `d`, Enter again. What
starts where `sheet::offer` says and never at the last download's: a kept
"selected row" would silently download one file of many.

**Where To starts** goes by how the app was started. From a command line it is
`.`, the directory the person is in. An app that was opened otherwise is in a
directory that nobody chose (`/` on macOS, the program's folder on Windows,
usually the home on Linux), so there To is a whole path:

| The app | To starts as |
| --- | --- |
| `s3glob tui`, `s3glob gui`, or `s3glob-gui` with a controlling terminal | `.` |
| otherwise | the system's Downloads folder: `~/Downloads` on macOS, the Known Folder `Downloads` on Windows, `XDG_DOWNLOAD_DIR` of `user-dirs.dirs` on Linux |
| and the system names none | the home |
| and there is no home | `.` |

A folder whose path is relative, or isn't UTF-8, counts as not named, since To
holds text. One that isn't there is made as files arrive, but Windows doesn't
name a Downloads folder that is missing or can't be reached, so there To is the
home. Downloading there overwrites as anywhere, and the sheet says so.

A controlling terminal is one that `/dev/tty` opens. A desktop that passes its
own on to what it launches therefore makes a clicked app start at `.`.

`launch::first_to`, in `s3glob-gui`, decides, from a `Launch` of those facts.
The window gives the answer to the driver with `Config::saving_to`; the TUI
keeps the default. `s3glob gui` says that it started the program with the
hidden flag `--started-by-s3glob`, because on Windows no console tells: there
`s3glob-gui` typed by itself starts in Downloads too. A flag is inherited by
nothing that the app starts. Elsewhere the program also asks whether `/dev/tty`
opens, before it leaves the terminal (`launch::ask_then_leave`).

**Typing in To replaces the text it opened with**, which is drawn reversed
until then: with the cursor after `.`, typing `out` would otherwise name
`.out`. The sheet keeps a mark, set when it opens; the first key that
inserts a character clears the box through `LineBox::replace` and is then
applied, and any line-editing key clears the mark and edits the text.
To is drawn by `LineView` with no bucket, as the limit control's number
is, so a long path is marked `…` where it is hidden, and the cursor shows
while To has the keys.

**Under To the sheet says which directory it names**, in full, when that isn't
what the box says: `.` is where `s3glob` was started, which nobody can see from
here. `Sheet::directory` gives it, from `destination`, through
`std::path::absolute`, which reads no disk. It is only shown: the box keeps its
text, and what starts and what the next sheet opens with are made from that
text. It takes two lines at most, and a longer one loses its start, marked `…`
(`status::last_lines`).

`sheet::destination(&str) -> Option<PathBuf>` reads the To box. It expands
a leading `~` or `~/` with `std::env::home_dir`, which a shell does for
`dl` and nothing else would do here, and is `None` for a blank box. The
directory is created as files arrive, as `dl` creates it.

**The sheet is about the pattern box's glob, or about the marks** (*Marking
files*). For the glob, opening it issues the
pattern when that differs from the last issued one, or in `Idle`, by the
comparison row 7 makes, and otherwise only clears the deadline. So
pressing the button within the debounce, or after Enter picked a match to
edit, downloads the glob in the box and never the earlier rows still on
screen. In the history, `d` first puts the selected entry's glob in the
box, so it downloads that entry's query, from the cache when it is held.
Unless that is already the current query, `d` issues it, so the sheet
opens on a query that is listing and What says "matches so far". A quick
Enter then takes only those, even when the cache answers everything,
since matches reach the rows a batch at a time.

While the sheet is open nothing can issue a query: keys go to the sheet and
the deadline is clear, whichever the sheet is about. So for a search the
current query is the sheet's query from opening to closing, and the sheet
follows it live: the count, the size and the preview grow as matches arrive.
A sheet about the marks issues nothing at opening either. A glob typed just
before it waits in the box for Enter.

**One value says what a start would do.**
`sheet::plan<'a>(&Sheet, &'a QueryView) -> Result<Plan<'a>, StartRefusal>`
is the one decider. Drawing the sheet calls it for the words and the preview.
`Driver::apply` calls it before it hands a key to `sheet::handle_key`, and
Enter turns that same plan into the `KeyOutcome`:

```text
Plan<'a>     = { of: DownloadOf, objects: Objects<'a>, strip, to: PathBuf, flatten,
                 total: Matched, set: PlannedSet,
                 elsewhere: usize                                marks made for other globs, for the words only
                 settings: SheetSettings }                       what the next sheet opens with
Objects      = All(&'a [PrefixResult]) | One(&'a S3Object)       borrowed from the rows
             | Marked(&'a Marks)                                 in the order of their keys
PlannedSet   = Fixed(SetOf) | Growing
Plan::take(self) -> StartRequest                                 all but `elsewhere`, objects cloned
KeyOutcome::StartDownload(StartRequest)

SetOf        = Whole            every match of a listing that completed
             | SoFar            the matches there were when the listing was still running
             | Incomplete       the listing failed in part, or stopped at the prefix limit
             | ListingStopped   the listing was cancelled or replaced before it ended
             | Row              the one selected row
             | Marked           the marked files, whatever searches they are from

StartRefusal = NoMatchesYet                      the query has sent none and is still listing
             | NoMatches                         it ended with none
             | OnlyPrefixes { prefixes }         the matches so far hold no object
             | RowIsPrefix                       the selected row is a common prefix
             | NoMarks                           the sheet is about the marks, and there are none
             | ShortestNeedsAll                  all with later matches, and Paths is shortest
             | BadGlob { message }
             | NoDestination
```

`StartRequest`'s only constructor is `Plan::take`, so what starts is what
the plan said: D1 reads the request and nothing else. A plan borrows the
rows and reads running totals, so making one at each draw and key costs
the same for ten matches and a million; only Enter clones the objects.

For marked files the checks are `NoMarks` and then the destination. For the
rest they run in this order: the parse error, no rows of this query
(listing or ended), `ShortestNeedsAll`, then what What selects, then the
destination. So when the matches so far are all prefixes and the choice is
all, with later matches and shortest, `ShortestNeedsAll` is the reason
shown.
`total` is the driver's running `Matched` for the matches (the count and
size the status line shows), `Marks::total` for the marked files, and
`Matched::add` of the one row for the selected one.
`sheet::refusal_words(&StartRefusal)` is the one wording map, an exhaustive
`match`; each reason says what to do. `OnlyPrefixes` and `RowIsPrefix` read
"prefixes hold no data: end the glob with `**` to match the objects under
them", the first after its count ("3 prefixes, no objects"), and
`ShortestNeedsAll` "shortest is known only when the listing ends: wait, or
take the matches so far". A sheet opened before the first match becomes
startable by itself.

`strip` is `download::prefix_to_strip` of the pattern's literal lead,
which the rows hold, and the objects the plan takes, as `dl` strips by
the objects it downloads. With `shortest`
that is the common directory of **the set**: of all the matched objects,
from `Rows`' `CommonDir`, or of the one selected row, which then lands
under its bare file name. Marked files strip what `Marks::lead` and
`Marks::common` give (*Marking files § Downloading marked files*), and
`shortest` is known for them while a query lists.

**A common prefix is not downloaded**, as in `dl`, which skips prefixes.
Downloading what lies under one needs another listing, whose size the
sheet could not show. The sheet counts the prefixes it leaves out, so
none is dropped silently.

**The preview** is the first objects of the plan, as many as fit, each
mapped by `download::local_path`, which the download uses. A key it
refuses shows its `KeyRefusal`'s words in place of the path. Both apps draw
`Plan::preview(room)`, which counts the objects that the room leaves out.

**Overwriting is `dl`'s rule**: an existing file of the same name is
replaced, whole, when its download completes. The sheet says so on a
fixed line; it does not look at the disk.

**Fitting.** Beside the history an 80-column terminal leaves the sheet 38
inner columns, and every label, value name and fixed line is worded to
fit them. The set line and a refusal wrap at " · " and at words. A path or
a selected row's key too long for its line loses its start, marked `…`,
since the file name is at the end: it is a `LineView` with the cursor at
the end. So a control character or one that takes no column shows as `�`
there, as in the results. To scrolls to its cursor.
When the area is too short, preview lines go first, then "… and N more",
then the blank line, then the overwrite line, then the directory under To. The fields and the set line
or refusal are never cut while the terminal has 24 rows.

#### Matches that arrive later

Starting never waits for the listing. `dl` doesn't either, and a long
listing would hold back files that are already found.

**Marked files and matches so far** take the objects there are at Enter. The
set is fixed: no later match, new query or re-run changes it.

**All, with later matches** takes those too and stays *growing*: each
batch the same query sends is queued as it reaches the rows, until that
query's listing ends or the query stops being the current one. Then the
set is fixed too, and how the listing ended names it:

| What happens to the listing | The set becomes | The download |
| --- | --- | --- |
| it completes | `Whole` | runs to its end |
| it ends with a failed request or a lost task | `Incomplete` | the matches found are saved |
| it stops at the prefix limit | `Incomplete` | as above. Raising the limit runs a new query, which this download doesn't follow |
| another query is issued (typing, a pick, a recall, `r`, Enter, a raised limit), or the pattern is emptied | `ListingStopped` | what was queued is saved |
| `x` on the download | `SoFar` | stops; the listing goes on for the results |
| `--fail-fast` stops the download | `SoFar` | stops; the listing goes on |
| quit | — | both stop |

**A new glob ends the listing, for the download too.** The TUI runs one
listing at a time, and what it shows is the query in the box. Keeping an
earlier one alive for its download would take a query outside supersession
in the session, a second stream for the loop to read, and an entry that
lists with no rows on screen; and it would hold the cache's leases, so an
overlapping new glob would list the same pages again. So typing on costs
an unfinished "all" its later matches, and nothing it has queued. The
sheet says so before the start, on its set line, and the result says so
after it. `d` on the entry, then all, with later matches, takes the whole
set, listing only what the cache lacks.

**"Saved all" is said for `Whole` alone.** `Row` and `Marked` come from the
choice itself, in `PlannedSet::of`, even when every match is marked. What the
matches are is decided in two places, each an exhaustive `match`:
`SetOf::of_rows(RowsState)` when a plan is made, and
`SetOf::of_outcome(&Outcome)` when a growing download's query ends. Only a
listing that completed gives `Whole` in either. `of_outcome(ParseError)` is
unreachable, since a growing download has matches and a glob that doesn't
parse has none; it is mapped to `ListingStopped`. A set that stops growing
for any other reason is given one of the others by the row that stops it.
When a query is replaced after its stream has ended but before its outcome
is known, the set is `ListingStopped`, though the listing may have been
complete: the words may claim too little, never too much.

#### Keys in the sheet

`sheet::handle_key(&mut Sheet, &[What], Result<Plan, StartRefusal>, Key) ->
SheetOutcome` is the decider. `input::handle_sheet_key` calls it, applies
the focus change, and returns a `KeyOutcome`, so `app::input` stays the
only writer of focus. What's choices, `Sheet::choices(&QueryView)`, are apart
from the plan because a refused plan doesn't tell them. `StartRequest` owns
the objects, so `KeyOutcome` can't be `Copy`.

| Key | Field | Does | `KeyOutcome` |
| --- | --- | --- | --- |
| Ctrl-C | any | | `Quit(Now)` |
| Esc | any | closes the sheet; focus is the control it was opened from, which is the button after a click on it | `Nothing` |
| Enter, the plan is `Ok` | any | closes the sheet; focus becomes `History` | `StartDownload(plan.take())` |
| Enter, the plan is `Err` | any | nothing: the sheet already shows the reason | `Nothing` |
| Tab, Down; Shift-Tab, Up | any | the next or previous field, wrapping | `Nothing` |
| a line edit | To | `LineBox::apply`, replacing the text the box opened with (above) | `Nothing` |
| Left, Right | What, Paths, Flatten | the previous or next value | `Nothing` |
| `q` | What, Paths, Flatten | as Esc | `Nothing` |
| any other printable character, Space included, with no modifier but Shift | What, Paths, Flatten | closes the sheet, moves focus to the pattern box and types it there | `Edited` |
| any other key | any | nothing | `Nothing` |

**What typed text can start.** `d` is a command and also a letter of
globs, and files are overwritten without asking, so this is a safety rule:
*a string of printable characters, then Enter, starts a download only
when every character is a command where it lands and the last one is `d`.*
Space in the results is such a command, and `p` there, which previews a file: `pd`, Enter
downloads that one.

- Any other character reaches the pattern box, from the button, the
  results, the history, the sheet and a preview, and Enter there runs a query. Only while a preview reads what was
  asked for does it go nowhere, and then `d` is no command in that preview any more (V28). So
  the first field is What and not the text box: `data/*` and Enter from
  the results opens the sheet with `d`, and the `a` closes it.
- `?` opens the help, where no printable character does more than scroll the text. Only Esc or a click closes it
  (*The help*, H4), so a glob that begins with `?` starts nothing.
- On the Download button only `q` and `?` are commands, so any other glob typed there,
  `d` and `prod` included, goes to the pattern box. Only Enter and a click
  open the sheet from it.
- `d`, Enter starts from the results and the history, and so do `jd`, `kd`,
  in the results Space then `d`, and in the history `rd` and `xd`: they are a
  move, a mark, a re-run or a cancel, then the short path. With the selected
  row off screen (*Focus and keys*) Space marks nothing, `r` re-runs nothing
  and `x` cancels nothing: each only shows the row, and `d` then takes what the
  sheet says, usually all the matches. In the history `d` itself only shows the
  entry then, so `d`, Enter starts nothing and `dd`, Enter does. When the box's
  glob has marks already, `d` in the results takes every mark there is, those
  made for other globs included, as the sheet says. When all the marks were
  made for other globs, none of these strings takes them, unless it marks a
  file for this one, or begins in the marked list, or begins on the Marked
  entry or its moves reach it, as `kd` does from the newest entry. A glob that
  is only such characters can't be told from those commands, and is accepted:
  the alternative is a second confirmation on every download.
- **A paste is text and starts nothing** (*The shared app core § A paste, and
  how long a text is*). But a terminal without bracketed paste sends it as
  keys, and so comes the rest of one that holds the end of a paste, so there
  it follows the same rule: a pasted glob with a line end starts nothing unless it is one of those strings. Two exceptions are
  accepted, since each is the documented keys and can't be told from them:
  a pasted tab and line ends are Tab and Enter, so a tab and two line ends
  in the pattern box, or two line ends on the button, follow the short
  path; and text pasted into To with a line end starts the download, as
  typing it does.

#### Focus, `d`, `x` and `q`

This settles what task 013 left open. In the history `j`, `k`, `q`, `r`,
`d` and `x` are commands, in the results `j`, `k`, `q`, `d`, `p` and Space are, on
the Download button and the limit control `q` is, and every other
printable character starts a new glob in the pattern box (the limit
control, a number box, ignores it). A glob beginning with a command character
needs Shift-Tab or Up first. A command letter is a command even when it
has nothing to act on: `x` on an entry with no download does nothing,
since a key that is text on some entries and a cancel on others would be
worse than either.

`x` cancels **every** download of the selected entry that is still
running. Files already complete stay. It doesn't ask, although `q` does:
`x` names one entry whose progress is in view, and `d`, Enter starts it
again, while `q` also stops downloads the person may not be looking at.

**`q` asks before it stops a download.** With a download running, `q`
outside the pattern box shows "1 download running · q again: stop it and
quit · Esc or n: stay", and a second `q` quits. Any other key, a press of
the mouse's left button but on its answers, or the last download ending, withdraws
the question. Ctrl-C always quits at once. With no
download running `q` quits at once.

**Closing the GUI's window asks the same question** (`Input::Close`), in words of
its own: "1 download running · close the window again, or y: stop it and quit · Esc
or n: stay". `Driver::quit_or_ask` decides for both: with no download, or with the
question asked already, by either, the app ends. So `q` where it is a command says
yes to closing's question, and closing says yes to `q`'s. A window can be closed
with the pattern box or the sheet in use, where `q` is text, so `y` says yes from
anywhere, but only to the question that names it.

**A question is never answered by the act that asked it.** Two acts go on by
themselves, and the core stops both:

- *A held key.* `Input::Key` says whether it is a repeat (`Held`). While any
  question is up a repeat does nothing, Esc's to "clear marks?" included. The press
  that answers a question is over too: until the next press its repeats do nothing,
  so a held `n` types nothing and a held Esc closes no sheet. Where the app can't tell
  (`Held::Unknown`), the driver finds out by the time between presses, as below.
- *A double click on the close button.* `Close` says yes only `DOUBLE_CLICK`, 500
  ms, or more after the question came up. Before that it does nothing.

**An answer by the key that asked waits, where a repeat looks like a press.** Esc
answers `ClearMarks` and `q` answers its own `Quit`, and those are the keys that asked.
Held down, a key comes again after the keyboard's delay (some 200 to 700 ms) and then
every 30 to 50 ms. Its first repeat looks just like a second press, and only the next
one tells the two apart. So with `Held::Unknown`:

| A question is up, and this comes | Then |
| --- | --- |
| the key that asked it, `REPEAT_GAP` (100 ms) or more after the last press of that key | the answer waits `REPEAT_GAP`, and the question stays up |
| the same key while its answer waits, or less than `REPEAT_GAP` after that key's last press, whatever that one did | it is held: an answer that waits is dropped, and the question stays |
| nothing, until the time is over (`Input::AnswerDue`) | the answer acts |
| another key, a press of the mouse, a changed text | what it does as ever. A question that it withdraws or replaces takes the answer that waits with it, and a press on an answer drops it too |
| the end of what the question is about | the question goes, and the answer with it |

- The answer that waits is `Asked`'s own (`Asked::answer`), so there is none without its
  question. Its deadline is a `Timer`, as the debounce's is, and the first that
  `Driver::poll_input` looks at.
- `Held::No` answers at once: two presses are two presses there.
- `q` under closing's question answers at once too: it is not what asked. Nothing else
  that answers can be a repeat of what asked: `y` and `n` ask nothing, Ctrl-O asks
  `Leave` again, and Ctrl-C asks nothing.
- What remains. A held key answers when its second repeat comes `REPEAT_GAP` or more
  after its first, or never: from a keyboard set to repeat so slowly, over a slow link
  (SSH) that spreads the repeats, or if the key is let go between the two. Under X11 it
  can also answer when the window's thread stalls for that long and an input method has
  the keys: each goes to it and back, and the deadline can be seen meanwhile. Without
  one gpui takes all the keys that wait after each frame and each task, so before the
  deadline, and in a terminal the loop looks at the keys first. And the first repeat of a held `n` or Esc, the answers that
  lose nothing, does what a press does then.

**While a question is up there are no key hints** (`status::current_hints`), in
either app: the question names its own keys, and Esc and typing don't do what the
hints would say.

##### Questions, and what answers them

At most one question is up, `QueryView::asked`. Each has two answers, `Says::Yes` and
`Says::No`, and both can be clicked: in the window a button each, named by what it does,
and in the TUI the words of the status line that say so.

| `Question` | Asked by | Yes does | The buttons |
| --- | --- | --- | --- |
| `Quit(Key)` | `q`, while a download runs | stops the downloads and quits | "Stop and quit", "Keep going" |
| `Quit(Window)` | closing the window, while a download runs | the same | the same |
| `ClearMarks` | Esc in the results, with marks | clears them | "Clear marks", "Keep marks" |
| `Leave` | Ctrl-O, Back, a Mac's menu, with something `AtStake` | goes back | "Go back", "Stay" |

What each act does to the question that is up. No is the same for all: it withdraws the
question and does nothing else.

| Act | `Quit(Key)` | `Quit(Window)` | `ClearMarks` | `Leave` |
| --- | --- | --- | --- | --- |
| a click on Yes, pressed `DOUBLE_CLICK` or more after it was asked | yes | yes | yes | yes |
| a click on Yes, pressed before that | nothing | nothing | nothing | nothing |
| a click on No | no | no | no | no |
| a press on an answer | nothing, but that a yes that waits is dropped | the same | the same | the same |
| a press anywhere else | withdraws it, but under the sheet or a preview | the same | the same | the same |
| `y` | as with no question, and withdraws it | yes | as with no question, and withdraws it | yes |
| `n` | no | no | as with no question, and withdraws it | no |
| Esc | no | no | yes | no |
| `q`, where it is a command | yes | yes | asks `Quit(Key)`, or quits | the same |
| closing the window | yes, from `DOUBLE_CLICK` on | the same | asks `Quit(Window)`, or quits | the same |
| Enter, and any other key | as with no question, and withdraws it | the same | the same | the same |

- **No key chooses a button, Enter least of all.** The buttons are no stop for Tab and
  never have the keys, so the keys mean the same with them as without.
- **A press on an answer leaves the question up**, or the button would be gone before the
  release that makes the press a click. The app says where the press is, and the core
  what that does. In the window the gap between the two buttons is on an answer too: a
  press there does nothing.
- **A click answers the question that it was drawn for.** `Target::Answer` holds an
  `AnswerRef`, which `QueryView::answer` hands out: the question's own number and which
  answer. Another question in its place, or none, and the click does nothing.
- **A click says yes only if its press came `DOUBLE_CLICK` or more after the question**,
  as closing the window does; the press notes it (`Asked::pressed_late`), and when the
  release comes doesn't matter. So no double click both asks and answers, whatever lies where
  the answer is then drawn. No loses nothing, and is taken at once.
- **An answer can be clicked wherever the question is up**, also while `App::takes_mouse()`
  is false: neither the open sheet nor a preview covers it.
- What a yes does is one function's, `Driver::answer`, for a key and a click alike. What
  is asked, and each answer's keys and name, are `status::question`'s, for both apps.

**`n` and Esc say no, and do nothing else** (`input::answers`). As text `n` would
go into the pattern box, whose glob is then issued, and a download that takes
later matches would take no more: nothing brings those back. Esc would close the
sheet that is open under closing's question. Every other key does its own work, as
ever.

**A click on the Download button does what Enter on it does**, from any
focus (*The mouse*, M18).

#### One downloader

The TUI starts a download with the functions `dl` uses (*Downloads*):

| Function | The TUI's caller |
| --- | --- |
| `CommonDir::add` | `Rows`' constructor and append, for each object; `Marks::common`, for two keys; `sheet::plan`, for one row |
| `prefix_to_strip` | `sheet::plan` |
| `local_path` | the sheet's preview, and the downloader itself |
| `begin` | `Driver`, in D1 |
| `DownloadQueue::push` | `Driver`, in D1 and D13 |
| `Downloads::drain`, and in it `Tally::record` | `Driver`, in D3 and D7 |

The TUI adds no rule for paths: a refused key is a failed file. `Rows`
adds object keys alone to its `CommonDir`, since prefixes are not
downloaded, and a draw never walks the rows.

**`Downloads::drain` is new here**, beside `recv`, which waits. It records
what has arrived and gives the run's end once the run is over. It reads
`RunControl::is_over` **before** it empties the channel: every task has
sent its last notification by then, so when `drain` returns the end every
one has been counted. `Tally` also gains `bytes`, `failed` and
`first_error`, which `dl` doesn't read.

**A large set costs the rows plus one queued copy of its objects.**
`Plan::take` makes the copy, D1 moves it into the queue, and each object
is freed as its file ends. Nothing else grows with the set.

A TUI download uses its own `RunControl`, with the TUI's `ErrorPolicy`,
and a clone of the bucket the cache lists through. So superseding or
cancelling a query never cancels a download, and `x` never touches a
query, while requests of both share one `Retrier`, and with it
`--max-parallelism` and the throttling backoff. `driver::Config` has that
`Bucket` and the `max_parallelism` that `Settings` takes; its `bucket` is
only the name.

What `dl` does and the TUI therefore does too, beside what *Downloads*
says: the SDK checks a checksum where S3 returns one; an object changed
since it was listed is downloaded as it now is; a folder marker, a key
that ends in `/`, is a failed file; and two keys that map to one path
leave the one that finishes last. `a/b/c` and `a/b//c` are one path, and
with flatten so are `a/b` and `a-b`. Nothing detects this.

#### A download's lifecycle

`QueryView` holds a `Vec<Download>`, in start order, which only
`Driver::apply` writes and `render` reads. Entries are never removed: an
ended one is a few words and numbers.

```text
Download = { of: DownloadOf, to: PathBuf, total: Matched, tally: Tally, state }
DownloadOf = Glob(String) | Marked
state    = Live { run: RunControl, downloads: Downloads, feed: Feed }
         | Ended(DownloadEnd)
Feed     = Growing(DownloadQueue) | Fixed(SetOf)
DownloadEnd = { outcome: DownloadOutcome, set: SetOf, lost: Vec<Lost> }
DownloadOutcome = Saved | SomeFailed | StoppedAtFailure | NoAnswer | Cancelled
```

`DownloadOutcome::of(&RunEnd, &Tally)` is the one decider for how it
ended: a cause of `Cancelled`, `NoAnswer` or `FailFast` gives `Cancelled`,
`NoAnswer` or `StoppedAtFailure`; with no cause it is `Saved` when nothing failed and
nothing was lost, and `SomeFailed` otherwise. The cause comes first because
the person or `--fail-fast` ended the download, but it never hides a lost
task: `lost` is kept beside the outcome, and every outcome's words show it
(*Progress*). A `Saved` never has one.

Any number run at once. Each is independent; the `Retrier` bounds them
together. Every growing one follows the current query, so the driver needs
no id to match a batch to it: **`Driver::retire_current(&mut self, next:
Phase)` is the one way the current query stops being current.** It fixes
every growing feed (D15), puts `next` in place of the phase, and cancels
and finishes the handle of a query that was `Running`. `Driver::issue` and
`Driver::clear` call it instead of replacing the phase themselves; for
`issue` the session has already cancelled the old query, so the cancel
changes nothing. `Driver::on_stream_end` and
`Driver::on_finished`, which also replace the phase, must not call it: the
query stays current through `Ending`, and its feeds wait for the outcome
(D14).

| # | State | Event | Guard | Does | To | Test |
| --- | --- | --- | --- | --- | --- | --- |
| D1 | — | `StartDownload(request)` | — | for a glob, `Session::keep_entry(glob)`, and selects the entry it returns; for marked files, selects the Marked entry; works out the selected entry's index and then shows it, with `Scroll::show`; `begin`; queues every object; drops the queue unless the set is growing; keeps To, Paths and Flatten for the next sheet | `Live`, `Fixed` or `Growing` | `download_from_the_matches_writes_the_files_and_shows_them_on_the_entry` |
| D2 | — | Enter in the sheet | the plan is `Err` | nothing | — | `the_sheet_says_why_it_cannot_start` |
| D3 | `Live` | progress frame | the run is not over | `Downloads::drain` into the tally | `Live` | `progress_shows_on_the_entry_while_a_body_is_held` |
| D4 | `Live` | a file fails, seen by a drain | `KeepGoing` | counted, first message kept; the rest go on | `Live` | `a_failed_file_is_counted_and_the_rest_are_saved` |
| D5 | `Live` | a file fails, seen by a drain | `FailFast` | `Tally::record`'s report fires the run's root | `Live`, until D7 | `fail_fast_stops_the_download_at_the_first_failure` |
| D6 | `Live` | `x` on its entry | — | `RunControl::cancel`: downloads in flight are dropped, and their temporary files with them. A growing one drops its queue and becomes `Fixed(SoFar)` | `Live`, until D7 | `x_cancels_the_download_keeps_whole_files_and_leaves_no_partial_one` |
| D7 | `Live` | progress frame | the run is over | the last drain; `DownloadOutcome::of`. A feed still growing (its run was stopped by D5, or its pools panicked) ends as `SoFar` | `Ended` | each of D1, D4, D5 and D6's tests, by outcome; `a_growing_download_stopped_by_a_failure_took_so_far` |
| D8 | `Ended` | `x` on its entry | — | nothing | `Ended` | `x_does_nothing_without_a_live_download` |
| D9 | `Live`, `Fixed` | anything that happens to a query, its entry's re-run included | — | nothing | unchanged | `a_new_query_leaves_the_download_running`, `matches_so_far_are_the_matches_at_enter` |
| D10 | `Live`, `Ended` | the entry's re-run ends with no matches, and a later run settles | — | nothing: a kept entry doesn't fold | unchanged | `an_entry_with_a_download_survives_a_rerun_that_matches_nothing` |
| D11 | `Live` | the app ends (the GUI's ways are in *In the GUI*): quit, a stop signal, the terminal's input ending, the input stream ending or failing, or a draw failing; or the person goes back to the start screen, having said yes | — | `Driver::close` | — | `going_back_leaves_nothing_running`, `quitting_stops_downloads_and_leaves_no_partial_file`, `a_stop_during_a_download_leaves_no_partial_file`, `an_input_or_draw_error_stops_downloads_and_leaves_no_partial_file` |
| D12 | `Live` | a download task panics | — | `crate::spawn` records its `Lost`; the rest go on | `Live`; then `SomeFailed` at D7 | `a_panicking_download_is_lost_and_the_rest_are_saved` |
| D13 | `Live`, `Growing` | the current query's `Matches` | — | queues the batch's objects and adds the batch to `total` | unchanged | `all_with_later_matches_saves_what_the_listing_finds_after_the_start` |
| D14 | `Live`, `Growing` | the current query's `Finished` | — | drops the queue; `SetOf::of_outcome` | `Live`, `Fixed` | the same test for `Whole`; `an_incomplete_listing_never_reports_all`, one case each for a failed request and the prefix limit |
| D15 | `Live`, `Growing` | the current query is replaced (a raised limit included, row 33a), or the pattern is emptied | — | drops the queue; `ListingStopped`; what is queued goes on | `Live`, `Fixed` | `a_new_glob_ends_the_later_matches_and_the_result_says_so`, one case per way of replacing it |
| D16 | `Ended`, untold | any input after which `App::followed` is its entry, and the entry has no live download | — | it is *shown* (`Heard`) | `Ended`, shown | `a_second_download_hides_no_failure_of_the_first` |
| D17 | `Ended`, shown | any input after which `App::at_entry` is not its entry, or the entry has a live download | — | it is *told*: no news any more, and off the entry once a newer one is there | `Ended`, told | `a_download_that_ends_elsewhere_is_news_until_its_entry_is_looked_at`, `what_the_person_reads_stays_until_they_leave_it` |

`Ended` × `Growing` can't be written, since only `Live` has a feed.

**`push` can answer `RunStopped`**, when the pools' tasks are gone. In D1
that needs a pool that panicked at once, since nothing can have cancelled
a run this function has just made. In D13 it can also be a run that D5
has stopped and D7 has not yet ended. Neither acts on the answer: the
object is in `total` and not in the tally, so the count is short by it,
and D7 words why from the run's end.

**A cancel that finds every task finished changes nothing.** `RunControl`
records no cause, so the outcome is what the files say: `Saved`, or
`SomeFailed` when the drain that follows reads a failure the last task
sent. That drain's report meets a run already `Ended`, which answers
`AlreadyStopped` (*Errors and cancellation*, the `RunControl` table);
`a_failure_read_after_a_late_cancel_is_some_failed` sends it through the
driver, under both policies.

**Ending the TUI.** `tui::show` runs the loop of an open bucket, and calls
`Screen::close` as soon as it ends, whether by a quit, a stop, an error from the
input or from drawing, or by going back. But for going back, which waits (*Back
from an open bucket*), it returns an `Ending`: the loop's result and the bucket
that is closing. `Ending::finish` restores the terminal, awaits the bucket, and
only then returns the first error or `Ok`, because on an error `main` exits the
process without dropping its tasks. Both are generic over the backend, so the
tests run them with a failing input, a stop and a failing backend. `show` takes
the function that `Flow::Copy` hands its text to, which in `run` is
`clipboard::copy`; a copy that fails doesn't end the loop.

`Driver::close` cancels every live run at once, the searches' too, and its
future waits for each to drain, for at most `STOP_WAIT` (2 s) in all, so that
the dropped downloads remove their temporary files. It waits for the query log
at the same time, for less (*History § History across runs*). The wait is
normally as long as the filesystem calls under way and those removals take; the
bound is for a disk that has stopped answering, and **a wait that times out may
leave temporary files**. The bound holds on such a disk because no download
calls the filesystem on an async worker, whose timers it needs (*Downloads*).
Complete files stay. `a_stop_that_cannot_drain_returns_after_the_bound` holds a
tracked task on a paused clock, and
`a_disk_that_hangs_blocks_neither_the_timers_nor_the_stop` holds real filesystem
calls on a runtime with one worker. A panic of the TUI's thread, SIGKILL, a
second SIGINT or SIGTERM, and the stop signal's clock (*The terminal § Ending
without a key*) skip the wait and may leave temporary files too.

**Who owns the tasks.** The pools spawn through
`crate::spawn::spawn_until_cancelled` on the download's own root token,
and their filesystem calls are counted in the same run.
`tui` itself still spawns nothing. Only `Driver` cancels a
download's `RunControl`.

#### Progress

**The loop reads downloads on a clock, not on arrival.** A fast download
sends a notification for every chunk, thousands a second, and each input
costs a redraw. So `next_input` has an arm that fires every
`PROGRESS_EVERY` (100 ms) while any download is `Live`, as
`Input::Progress`, and `apply` drains every live download. The drawing
rate is bounded however many run, no download can starve another, and
because the arm is rate-limited it can sit above the query's events
without starving them.

**An entry's downloads are found by its glob**, since an entry is a glob
(*History*), and those of marked files belong to the Marked entry, which is
the TUI's own and needs no keeping. The TUI keeps the downloads, and the
session keeps the entry: `Session::keep_entry(&glob) -> Option<EntryId>`
marks it so that `fold` never removes it (H11). So a re-run, which reuses
the entry and moves it to the top, takes the progress along, and nothing the
entry's own runs do can lose it. Without the mark, a re-run that matches
nothing would let the entry fold away, and the progress, the failures and
the only place to press `x` would go with it. D1 always gets an id, because
an entry whose query has matches is never empty; `None` would leave the
selection where it is.

`downloads::of_entry(&[Download], &DownloadOf) -> Option<EntryDownload>` is the
one summary of an entry's downloads: the live ones, summed; when none is live,
all that ended and are not told (D17), summed; when all are told, the newest.
`status::history_state` takes it beside
the entry. An entry keeps its two lines, so scrolling is unchanged:

| The entry's downloads | Line 2 |
| --- | --- |
| none | as in *History § The pane* |
| live | "↓ 12 of 42 files · 44.10 of 142.80 MB"; "42+" while the set is growing |
| ended, `Saved`, and the set `Whole`, `Row` or `Marked` | "✓ " then the run's own words, "42 matches · 3m ago" |
| ended, `Saved` with any other set, `SomeFailed`, `StoppedAtFailure`, `NoAnswer`, or `Cancelled` with a loss | "! " then the run's own words |
| ended, `Cancelled`, with nothing lost | "✗ " then the run's own words |

Ended ones summed are one in words and mark (`DownloadEnd::with`): the files,
sizes and failures add up, the first failure's reason stands for all, and the
directory is named when it is the same. How they ended is the worst of
`NoAnswer`, `StoppedAtFailure`, `SomeFailed`, `Cancelled` and `Saved`, in that order, and
their set is the one that promises least: `Incomplete`, `ListingStopped`, `SoFar`,
`Row`, `Marked`, `Whole`.

On the Marked entry, whose first line has the count, line 2 is the live line
above, or for an ended download its sign and how many files it saved:
"✓ saved 3 files" when all were, "! saved 3 of 4 files" otherwise, and "✗ "
for one cancelled with nothing lost.

The mark takes the line's two-column indent, so nothing the entry said is
lost or pushed off the edge. A live line too long for the pane loses its
sizes first.

**The details are on the status line** while the history has focus and
the selected entry has a download, which is where a start puts the
person. `status::line` has two states for them, decided before the others:
`Asked(Asks)`, then `Download(EntryDownload)`. The words are
the count, then the set, then the rest:

| State | Words |
| --- | --- |
| live | "downloading 12 of 42 files · 44.10 of 142.80 MB · to out" |
| live and growing | "downloading 12 of 42+ files · still listing · 44.10 of 142.80+ MB · to out" |
| live, and none of them gets on | "downloading 0 of 42 files · no answer for 75s, trying again · to out": the reason before the sizes (*What a run waits for*) |
| `Saved`, `Whole` | "saved all 42 files · 142.80 MB · to out"; "saved 1 file" for one |
| `Saved`, `Marked` | "saved 3 marked files · 12.40 MB · to out"; in the three states below too, "marked" goes before "files" |
| `Saved`, any other set | "saved 42 files", the set's words, then as above |
| `SomeFailed` | "saved 40 of 42 files", the set's words, "2 failed: <first failure>" when files failed, the loss, "to out" |
| `NoAnswer` | "saved 12 of 42 files", the set's words, "no answer for 3.5 min: downloading <a file>", the loss, "to out" |
| `StoppedAtFailure` | "saved 12 of 42 files", the set's words, "--fail-fast: <first failure>", the loss, "to out" |
| `Cancelled` | "saved 12 of 42 files", the set's words, "cancelled", the loss, "to out" |

**A failure is worded from its cause outwards**, by `download::cause_first`:
"Permission denied (os error 13), creating directory out/a, downloading
s3://bucket/a/b". What is too long loses its end, and the cause is what the
person can act on. A refusal by S3 is its code and message, or "HTTP 503" when
it gave no code (`RetryError::brief`). `Tally::first_error` holds it so.

The set's words, one exhaustive `match` over `SetOf`: nothing for `Whole`,
`Row` and `Marked`, "matches so far" for `SoFar`, "listing incomplete" for
`Incomplete`, and "listing stopped early" for `ListingStopped`. After them, in every
state but the row's own, comes "3 prefixes left out" when `total` holds
any, as on the sheet. The loss is "1 lost: <the first `Lost`'s words>",
and nothing when no task was lost.

`status` measures and draws through a `Fit`, which the TUI's is
`line_view::Columns`: a file name in these words, a message's or `to`'s, goes
through `line_view::graphemes`, as a key in the results does, and widths are
counted by `line_view::columns`. `a_line_fits_by_the_apps_measure` holds the
same words to another measure.

**While the line is about anything else, its right side has the news of the
downloads**, so a person who has gone on to another search still hears of them.
`downloads::news(&[Download]) -> Option<News>` is the one decider:

| The downloads | The news |
| --- | --- |
| a file of those that ended and are not told is missing | "2 of 42 files not saved", summed over those, an `Alert` |
| else, some are live | "downloading 12 of 42 files", summed over those; "42+" while one grows |
| else, some ended and are not told | "saved 42 files", summed over those |
| else | none |

A download that ended is news until the person has seen that on the line, and
then stays on the line until they leave it. `Heard` has the three steps, which
`Driver::apply` takes after every input (`downloads::hear`):

- *Untold.* A live download of the same entry hides it there, so it is not shown.
- *Shown*: the line is about it (D16). What the person reads doesn't change
  under them, so it stays.
- *Told* (D17): they left the entry, or started another download from it.
  `q`'s question covers the line but is no leaving, so this goes by
  `App::at_entry`, the entry with the focus, and not by `App::followed`.

So news of a failure stays until the person goes to see it, and one that ends
under their eyes is never news. One they cancelled, with nothing lost, is no news
either. News moves no focus and no selection.

In `Asked` and `Download` the left side takes the whole width:
the news, the cache size and the age are not drawn. When the words
still don't fit, the destination goes first, then the sizes, then the ends of the
messages, then the prefixes left out. The file counts, the set's words,
how it ended and how many were lost are never cut at 80 columns.

#### Tests for downloading

Driver tests need objects to fetch, and the downloader takes a concrete
`Bucket`. `FakeS3` in `download::fake`, a `test-support` module that
its tests and the TUI's share, is an in-memory `HttpConnector` under the real
client, `Retrier` and body streaming. It answers by the key's file name: a
whole body, a 404, or a body held after its first chunk that then
completes, or panics (D12). `DiskFault`, beside it, holds one kind of
filesystem call in one directory, or makes it panic. Destinations are
`assert_fs` temporary directories. Filesystem calls run on tokio's
blocking pool, so these tests wait on a condition (the download has ended,
a byte count) and never on elapsed time.

- `a_disk_that_hangs_blocks_neither_the_timers_nor_the_stop` is the one
  test on a real clock, since a paused one stands still while a
  filesystem call blocks. It takes `STOP_WAIT`.
- One test per row above. `download_table_is_exhaustive` enumerates
  (`Live` with each `Feed`, `Ended`) × the events × `ErrorPolicy`, through
  exhaustive `match`es, and fails until each is a named test or marked
  unreachable.
- `sheet_key_table_is_exhaustive`: every sheet field × `KeyClass` ×
  whether the plan is `Ok`, as `key_table_is_exhaustive` does for the
  controls. It also holds `sheet::hints` to keys that do something, and to
  80 columns.
- `only_the_listed_strings_start_a_download`: from every focus, with
  matches to take and no download live, every string of up to three
  characters over `d`, `j`, `k`, `p`, `q`, `r`, `x`, `a`, `?` and Space, then Enter,
  letting each query settle while a command key could act on it. A string
  stops at a `q` that quits, and at a `?` that opens the help. In the pattern box and the limit control `?` is
  no command, so the strings from there have none. Once a character leads to the pattern box the
  rest is typed there, so its longer strings are the pattern box's. The
  permitted starts are written out in the test, not derived from
  the key tables: from the results `([jk ]|dq)*d`, less those whose `k` is
  pressed on the first row, which leaves for the pattern box, and with a preview,
  which `p` opens there, any of `j`, `k`, `p`, `q` and Space before its `d`; from the
  history `([jkrx]|dq)*d`; from the pattern box, the limit control and the
  button none. A start outside the list fails, and so does a listed string
  that starts nothing. The strings also run from the results and from the
  history with the wheel having left the selected row off screen. There a Space
  or a `p` in the results only shows the row, and so does the history's first `d`, `r`
  or `x`, so `d`, Enter starts nothing there.
- `opening_the_sheet_issues_the_pattern_in_the_box`: within the debounce,
  and after Enter picked a match; the sheet never counts the earlier rows.
- `what_starts_is_what_the_sheet_showed`: for each What, path mode and
  flatten, the paths drawn in the preview are the files written, a single
  row with `shortest` included.
- `typing_in_the_destination_replaces_the_default`, and an edit key keeps
  it; `the_next_sheet_keeps_all_but_what`; and
  `an_empty_pattern_downloads_nothing`.
- `a_listing_that_ends_under_the_sheet_keeps_the_choice`: each What, with
  the listing completing while the sheet is open.
- `the_sheet_and_the_result_fit_80_columns`: every refusal, every
  `PlannedSet`'s set line and What value, and every set and outcome of a
  result, on an 80 by 24 `TestBackend`, with a long key, destination and
  message. It asserts the words, "all matches" for `Whole` alone
  included.
- `keys_in_the_sheet_and_the_words_are_marked`: a key with a newline and a
  zero-width space, as the preview, as the selected row's value and in a
  failure's message.
- `a_copy_notice_leaves_the_download_on_the_status_line`: text copied
  from the history while a download runs. Its progress stays on the first
  line and the notice is on the second, and a `q` replaces both.
- `q_asks_before_stopping_a_download_and_ctrl_c_does_not`.
- `n_and_esc_stay_and_change_nothing`: neither ends the later matches of a
  download that grows.
- `a_download_that_ends_elsewhere_is_news_until_its_entry_is_looked_at`: live,
  saved, with a file missing, and cancelled.
- `a_second_download_hides_no_failure_of_the_first`, one after the other and
  both at once; `what_the_person_reads_stays_until_they_leave_it`, through `q`'s
  question too.
- `the_sheet_says_the_directory_that_the_box_does_not`: a relative To, a blank
  one and an absolute one, with the box's text as typed.
- `the_results_say_why_they_have_no_rows`: each reason but a cancelled listing,
  which nothing brings about (row 20), and the title over it.
- In `download`: `drain_counts_everything_before_it_gives_the_end`, a
  held file released and drained with no wait between, against the count
  `recv` gives.
- `every_download_has_words`, over `DownloadOutcome` × `SetOf` × whether a
  task was lost × whether prefixes were left out (`Saved` with a loss is
  marked unreachable). It also asserts that only `Saved` with `Whole` says
  "all", that every loss shows, and the entry's sign for each `SetOf`: "✓"
  for `Saved` with `Whole`, `Row` and `Marked`, and "!" with any other;
  `every_refusal_has_words`; and in the session, H11's test and a `Keep`
  step in the oracle.

#### The demo

`demo/tui.tape` downloads into a directory of its own. A hidden step runs
`D=$(mktemp -d); cd "$D"` before the TUI starts, so the sheet's default
`.` is the temporary directory and the recording types no path. The tape
downloads at the step that has narrowed to one radar's 23:58 scan, a
single file of a few megabytes, and not after the recall of all 27
matches (142.80 MB). From the pattern box it goes Tab, Enter, a pause on
the sheet, Enter, then `Wait+Screen /saved 1 file/`, which only the
finished state shows. After `q` it runs `find . -type f`, so the file is
seen on disk, and a hidden last step runs `cd / && rm -r "$D"`. `Output`
is relative to where `vhs` runs, so the `cd` does not move the gif.

`demo/gui.py` records the window, which VHS can't: under a sway without a screen, with a home of
its own that is removed at the end. It waits for what the frames show (the results have changed, a
photo is there) and for the files on disk, never for a guessed time. Two buttons are clicked at fixed
places, so a change to the first row of the window can need new ones; the recording then fails, or
shows no help.

#### Left out

Marking a prefix, or all of a search's matches at once; marks that outlive
the TUI; downloading a prefix's subtree; keeping a replaced query's listing
alive for its download; pause, resume and retry of failed files only (start
again); skipping existing files; speed and time left; clicks and text
selection in the sheet; detecting two keys that map to one path.

### Previewing a file

A person can look inside the selected file before downloading it: `p`, or a click on "Preview",
fetches its beginning and shows it in the place of both lists. Text shows in both apps, and so does a list of
what is in a zip or a tar; a common
image shows in the window. Of anything else it says what it is, its size and its date.

**It is one thing over the lists, for one file, and what it holds lasts as long as it is open.**
No pane follows the selection: each file looked at costs a request, so each is asked for.

```text
┏ Pattern ━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━ Help: F1 ┓┌──────────┐
┃ s3://bucket/logs/*                                               ┃│ Download │
┗━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━┛└──────────┘
┌ Results: logs/* · 4 ─────────────────┐┌ History ─────────────────────────────┐
│* 2026-01-02T03:04:05Z   1.2MB logs/a…││logs/*                                │
│  2026-01-02T03:04:06Z  11.2MB logs/b…││  4 matches · just now                │
└ 1 marked · 1.24 MB ────── Preview: p ┘└──────────────────────────────────────┘
```

Then:

```text
┏ logs/b.log.gz ━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━ Close: Esc ┓
┃11.20 MB · 2026-01-02T03:04:06Z · gzip, unpacked · only the first 64 kB       ┃
┃                                                                              ┃
┃2026-01-02T03:00:00Z INFO  starting worker 1                                  ┃
┃2026-01-02T03:00:00Z INFO  config {"region":"eu-west-1","buckets":["scratch","┃
┃logs"],"retries":10}                                                          ┃
┃2026-01-02T03:00:01Z WARN  �[33mslow disk�[0m                                 ┃
┗ 1 marked · 1.24 MB ━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━┛
┌ s3://bucket ─────────────────────────────────────────────────────────────────┐
│4 matches · 13.38 MB in 3 objects            cache 1.20 MB · listed just now  │
│↑↓ PgUp PgDn: scroll · Esc: back                                              │
└──────────────────────────────────────────────────────────────────────────────┘
```

#### Opening it

**`p` in the results previews the selected row**, a search's or the marked list's, dim rows of
an earlier search included. It is a letter as `d` is, beside which it stands, so a glob typed there can't begin
with it: such a glob opens a preview, at the cost of what that sends by itself, and its next character closes
that and is typed (V27). From every other control where text can be typed `p` is text.

| | To click | When |
| --- | --- | --- |
| TUI | "Preview: p", at the right end of the results' bottom border | the results have the keys and a row, and the border has room beside the marks' count |
| Window | a gpui-component `Button`, "Preview", at the right end of the results' title. Its tooltip is "Look inside the selected file (p)", and the key hints have "p: preview" (`status::look_hint`) while the key does that | always there; it is off unless the results have the keys and a row |

A click does what the key does. A click on a row selects it and gives the results the keys, so by
mouse alone it is two clicks. The button takes no keys and is no stop for Tab.

#### What is fetched

**Nothing is fetched until the person asks, and then at most these**, whatever the server sends.
An archive has limits of its own (*What is in an archive*), and a second asking raises some (*Past the limits, when asked*):

| Constant | Value | Bounds |
| --- | --- | --- |
| `LOOK_BYTES` | 64,000 | the bytes read of the first answer; of any answer, those that become text or are unpacked; and those that come out of a gzip |
| `PICTURE_BYTES` | 16,000,000 | the bytes read of an image. A larger one is only described |
| `PICTURE_PIXELS` | 50,000,000 | the width times the height that is decoded: photographs of 48 megapixels |
| `PICTURE_DECODED` | 256,000,000 | the bytes that the decoded image takes, by its decoder's `total_bytes`. What a decoder takes beside it isn't held by this: a decode takes up to about 1.2 GB for a moment (*Hostile content*) |
| `PICTURE_SIDE` | 2,048 | the longer side of what is kept of it. The graphics card limits a texture's side |

`Bucket::read_start(key, most)` is a preview's first request: a GetObject with a `Range` from byte 0,
through the bucket's `Retrier`. It returns the bytes, the object's whole size, its date and its
ETag, unquoted as the listing's is (`bucket::unquote_etag`).

- **It counts what it reads.** A server that ignores the range sends the whole object; reading
  stops at the first chunk past `most`, and the connection is dropped.
- **Whether there is more is the body's to say, then the size's** (`Start::more`): a server that
  says it sends 5 bytes of 5 and goes on is shown as a beginning.
- The whole size is `Content-Range`'s on a 206 and `Content-Length` on a 200. With neither, it is
  what was read if that is all, else the listing's.
- **An image is asked for again, from byte 0**, up to `PICTURE_BYTES`, when the first answer is of
  one that fits and hasn't all of it. Everything shown is then of the second answer alone: bytes,
  size, date, ETag, and `kind`, asked again. So no two versions are ever joined. An app that shows
  no images never asks again.
- **There are at most two requests**, for a zip three, and for what is asked for later as many again. An image that isn't whole after the second has more than
  `PICTURE_BYTES`, whatever size it says, and is `PictureNotShown(TooLarge)`. The object can have been
  replaced in between, so the second answer may be 16 MB of text or of a gzip: `Passage::new` and
  the unpacking take at most `LOOK_BYTES` of whatever they are given.
- It holds a slot of the shared limit until its bytes are read, as a download does.
- It asks for no checksum (`ResponseChecksumValidation::WhenRequired`, for this request alone):
  one that covers the whole object can't be checked against a part of it.
- Only the request is retried, as in a download. A body that breaks off is a refusal. The limits
  of *How long a request may take* hold for both, since the setting above leaves the client's
  others as they are; `a_server_that_falls_silent_is_given_up_on` has the words.

Nothing is kept once it is closed, in memory or on disk, and no cache record is read or made:
looking again asks again.

#### What the bytes are

**`look::kind(&[u8]) -> Kind` decides by the bytes alone.** The key's ending and the
`Content-Type` are whatever the uploader wrote, and neither is read. The first row that fits is
it:

| The bytes | `Kind` | Shown |
| --- | --- | --- |
| none | `Empty` | "empty" |
| begin with a tar's header, whose checksum is right | `Tar` | the list of what is in it |
| begin as a PNG, JPEG, GIF or WebP | `Image(Format)` | the image, in the window; in the TUI "a PNG image: only the window shows images" |
| begin as a gzip | `Gzip` | what it holds, when that is text or a tar; else "gzip" |
| begin as a zip | `Zip` | the list of what is in it. A docx, a jar, an epub and an apk are zips too |
| begin as a zstd, bzip2, xz, PDF or Parquet | `Other(name)` | its name |
| hold a NUL, which is git's rule | `Binary` | "not text" |
| anything else | `Text` | the text |

So HTML and SVG show as their source: nothing here follows a reference or runs a script. UTF-16
has NULs, and is not text here.

**A gzip is unpacked, since logs usually are one**, by
`flate2::bufread::MultiGzDecoder`: joined gzips are one file, and `GzDecoder` would stop after the
first. At most `LOOK_BYTES` go in, and it stops once `LOOK_BYTES` have come out. `kind` is asked once more, of what came out, and only
`Text`, `Empty` and `Tar` count: a gzip in a gzip isn't opened. A tar is then read as *What is in an archive* says. Else what came out is

- *whole*, when the object fitted in `LOOK_BYTES`, the decoder reached its end without an error,
  and the output didn't reach the cap;
- *damaged*, when the object fitted and the decoder failed: what came before shows, and the
  heading says "damaged: only what could be unpacked". With nothing before it, it is only "gzip";
- otherwise a beginning, as of a plain text that didn't fit; with nothing unpacked it is only
  "gzip" too.

zstd isn't unpacked: its window can be large, and the usual crate is C.

**The heading** is the key in the border, then a line: the size and date of the answer, what it
is, "only the first 64 kB" when there is more, and "changed since it was listed" when the
answer's ETag isn't the listed one. Until there is an answer it
has the listing's size and date, and "reading".

#### Hostile content

Whoever can write to the bucket chooses the bytes.

- **Text has one way out, and it is a safe one.** `Passage` holds the text in a private field, and
  gives only symbols: in rows (`wrap`), or whole, for a view that breaks lines itself
  (`unwrapped`). `Passage::new` drops a byte order mark, puts `�` for what isn't
  UTF-8 and for each tag character, and ends lines at `\n` and `\r\n`. It makes the cut at
  `LOOK_BYTES` itself, and drops a character that the cut left in two.
- **What a symbol may be is one rule, `passage::symbols`**, and both ways out go through it.
  `Fit::symbols` (*Words*) makes `�` of a control
  character, an escape and whatever takes no width by itself, as in a key. It says nothing of what
  hides in a symbol that has a width, or of its length: one letter with 31,000 accents is one
  symbol. So a symbol of more than 16 characters (`SYMBOL_CHARS`) is `�` too. Joiners and
  variation selectors within a shorter visible symbol stay, unseen, since emoji are made with
  them.
- **`Passage::unwrapped(&impl Fit) -> String` is the window's.** Of control characters it has
  only `\n` between lines and the tabs, which the window's text area draws up to the next stop.
- **A long line is wrapped, never cut**: much JSON is one line. In the TUI `Passage::wrap(room, &impl Fit) ->
  Wrapped` breaks it between two symbols, and `Wrapped::row(i)` gives one row. A row takes at
  least one symbol, however little room there is. A tab becomes spaces there, to the next multiple
  of 8 spaces' width from its line's start; each stretch between two tabs is measured once.
- **A row is measured whole**, since `Measure::width` rounds up and a sum of symbols would come
  out too wide. The first guess is the number of symbols that the row before took; doubling and
  then halving finds the most that fit. So a row costs a few measurements of about its own length,
  never of the rest of its line. The TUI wraps once for each width, not for each frame.
- **An image is decoded by `picture::decode`, in `s3glob-gui`, and not by gpui**, whose own
  decoding sets no limit to a JPEG's or a GIF's pixels and decodes every frame of an animation.
  `decode`, in this order:
  1. refuses a WebP with a chunk that ends past the file (`webp_is_whole`), the chunks in an
     animation's frames too. Its decoder makes room for the EXIF by the length that the chunk says
     it has, up to 4 GB, and `image` hands it no limit. A system that refuses the room ends the
     program, and no `catch_unwind` sees that;
  2. makes the decoder with `ImageReader::with_format`, of the four formats and never by a guess:
     gpui builds `image` with more. Its `Limits::max_alloc` is `PICTURE_DECODED`: a GIF's frame has
     a size of its own, which can be larger than the image's, and room is made for it;
  3. compares width times height with `PICTURE_PIXELS`, and `total_bytes()` with
     `PICTURE_DECODED`. `image::Limits` can't: reading the turn needs `into_decoder`, and
     `set_limits` on that checks only the sides;
  4. compares the pixels of each lossy frame of a WebP too (`lossy_frames`), whose decoder makes
     room for them before it finds that they aren't the image's;
  5. reads the turn from the EXIF, then decodes the first frame alone;
  6. shrinks it with `thumbnail` if a side is longer than `PICTURE_SIDE`, and only then turns it.
     `resize` would take many times the memory for a picture that is one pixel high.
- A JPEG that is cut shows as far as it goes, with grey for the rest: its decoder takes that for no
  error. A cut PNG is `Broken`.
- gpui is given the finished pixels (`RenderImage`), so its decoders, its SVG renderer and its
  loader of paths and URLs never see the object. clippy bans the ways past that. Of `image` these
  are `open`, `load`, `load_from_memory`, `DynamicImage::from_decoder` and `ImageReader`'s ways to
  make one, with `#[expect]` in `picture::decode` alone. Of gpui they are the type `Image` and the
  element `img`, which takes a path, a URL or an `Image` as well as pixels, with `#[expect]` where
  the preview's pixels are drawn. Clippy doesn't see a decoder of `image::codecs` that is used by
  itself, nor a widget of gpui-component's that takes an image's source.
- It runs through `spawn::run_blocking`, so neither the window nor the runtime waits for it, and a
  decoder that panics is `LookRefusal::Lost`.
- **A decode takes up to about 1.2 GB for a moment**, and gives it back. That is accepted: a photo of
  50 megapixels from a phone has to open, and one decode runs at a time, so two never add up. The
  decoders have buffers beside their output, which only the number of pixels and the file's 16 MB
  bound. The worst that was measured, by what is allocated at the peak:

  | File | Peak |
  |---|---|
  | A WebP of 15 MB with 65,536 groups of Huffman codes, 7,071 × 7,071 pixels | 1,179 MB |
  | The same groups for an image of 1 × 1 pixel | 823 MB |
  | A CMYK JPEG of 1.5 kB with 99 scans, 50 megapixels | 950 MB |
  | Other crafted JPEGs, PNGs, GIFs and WebPs of 50 megapixels | up to 750 MB |

#### What is in an archive

**A zip, a tar and a tar in a gzip show a list of what is in them**: each entry's date, size and
name, in the archive's order. It is only a list: no entry can be selected, opened or taken out.

```text
┏ backup/2026-01.tar.gz ━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━ Close: Esc ┓
┃5.20 GB · 2026-01-02T03:04:06Z · tar.gz · the first 212 files, from the first ┃
┃16 MB                                                                         ┃
┃                                                                              ┃
┃2026-01-01T00:00:00Z          folder  etc/                                    ┃
┃2026-01-01T00:00:00Z         1.02 kB  etc/passwd                              ┃
┃2026-01-01T00:00:00Z            link  etc/localtime                           ┃
┗ 1 marked · 1.24 MB ━━━━━━━━━━━━━━ List all (5.20 GB): Ctrl-R ━ Download: d ━━┛
```

**Two libraries read them, and neither sends a request or asks for memory that a file only claims to
need:**

| Format | Library | Why |
| --- | --- | --- |
| zip | [`rawzip`](https://crates.io/crates/rawzip) (MIT) | reads the index entry by entry out of a buffer that it is given, and depends on nothing. An index that is broken after 5 entries gives those 5 |
| tar | [`tar-core`](https://crates.io/crates/tar-core) (MIT or Apache-2.0), of `tar`'s maintainers | takes bytes and gives entries, with limits for what stands before one: `x` and `g` headers, long names, sparse maps. It adds nothing else to the lock file |
| gzip | `flate2::write::GzDecoder`, one for each member | is pushed bytes as they arrive, and gives about 32 kB at a time. `MultiGzDecoder` takes the zeros that `gzip` allows after the last member for a broken one |

| Not used | Why |
| --- | --- |
| `rc-zip` | does no I/O either, but keeps every header until the end: 405 MB for a million entries, against 80 MB. One wrong count, or a bad header after good ones, and it gives no list |
| `zip` | needs a `Read + Seek` that waits for the network; 504 MB for a million entries, room for them made by the index's own numbers; the same all or nothing |
| `async_zip` | reads through an async `Seek`, which would have to be built over range requests. Makes room for as many entries as the file says: a zip of a hundred bytes can end the app |
| `tar` | reads a long name or a pax header whole, however long: one that says 8 GB took all the memory there was. It has no limit to set, and it blocks a thread for the whole read |
| `tokio-tar`, `astral-tokio-tar` | unmaintained, by their advisories |
| `tar-framing`, the reader under Astral's `tar-codec` | bounds everything it reads, needs no work-around for sparse files, and says more exactly how a tar ended. But it stops at the first header that isn't strictly pax or GNU, without a setting for it: a file of more than 8 GB as libarchive's default format (bsdtar, macOS's `tar`) and busybox write it, whose size fills its whole field; every v7 tar, as Automake made by default before 1.18; GNU tar's `-S`; and a date before 1970. Those show nothing, or only what stands before |

**A zip is read from its end.** After the first 64 kB come at most two requests: the last
`TAIL_BYTES`, then the index, if it isn't in those. An object that the first answer has whole needs
none. `rawzip` reads through a `ReaderAt` over the parts that are here (`look::zip::Parts`), which
notes the first place that was missed, and that is where the next request begins.

- **All parts are of one `Version`**: ETag, whole size and date (*Past the limits, when asked*). Else it is `Replaced`.
- An answer that isn't a part from the byte asked for is `Failed`: "the server sends no part of a
  file".
- **What was put before a zip** (a program that unpacks it, say) isn't in the places that the zip gives.
  So the index is asked for by its length, back from its end record (`index_before`), and by the
  place that it gives only where so many entries can't have that length. While `rawzip` looks for the index, it is given zeros for what isn't here, and
  not an error: at an error it doesn't look at the second place.
- **The index decides, not what stands before each file, and not the numbers about it.** Its place
  is tried as it says, and by its size before its end. How long it is is measured, from the place
  that holds an entry to the end record, since `rawzip` ignores the size that it claims: one that
  claimed 5 bytes listed its 10 files. Its count is only compared with what was found
  (`Miscounted`). Where neither place holds an entry, it is `NotListed`.
- zip64 is read, also when only its record says so. A comment can hold what looks like an end: the
  search goes on before it, at most `FALSE_ENDS` times.
- An encrypted zip lists its names. One whose index is encrypted too is `NotListed`.
- It is parsed on the blocking pool: a million entries take about 0.1 s.

**A tar is read from its start.** One that the first answer has whole is listed from that. Of any other
there is one more GetObject from byte 0, whose body goes through
`look::tar::Lister::push(&[u8])` as it arrives, and is not kept. So everything shown is of that
second answer, as with an image. The task gives way after each 1 kB of the body (`PIECE`): a gzip makes
up to 1 MB of that. The worst that was tried, full of sparse maps, took 54 ms for one such piece in a build without optimization.

- Its contents are skipped by counting. Long names, of GNU's and of pax headers, and a file's size
  from a pax header, are `tar-core`'s work. A `g` header is no entry, and what it sets for all is
  left out.
- A sparse file has its whole size, a link the word "link", a folder "folder", a device or a pipe
  "special".
- **A `size` in a pax header that is no number ends the list, `Damaged`.** The lister looks for it
  in the record itself (`ParsedEntry::pax`): `tar-core` is told to let bad records pass, since a
  date before 1970 is one to it, and then takes the size from the header, which is another place
  for the next entry.
- **A pax `mtime` is read from the record too**, and may be negative and have a fraction: for a date before 1970
  `tar-core` falls back to the header's, which is then 1970 or nonsense.
- **It ends at its end mark**, as for every tar. Up to `AFTER_END` more is unpacked, to see whether
  anything but zeros follows: a second tar put behind the first is not listed, and that is said.
- **What holds nothing is followed by the next header, whatever size it gives**: a folder, a link of
  either kind, a device and a pipe. GNU tar, Python and busybox do the same with the header's size. By a
  pax `size` GNU tar goes on all the same, and the others don't, nor does the lister: where
  there are no contents, files would be missing unsaid. POSIX lets a hard link have its file's
  contents. After such a one GNU tar looks for the next header and says so, and
  Python stops; the list ends there, `Damaged`. If such contents begin with zeros, these look like the
  end mark. So where an end mark comes before the place that an entry's unread size reaches to, `AFTER_END` counts from that
  place: anything but zeros is `Damaged`, not `MoreAfterEnd`, a limit is said as for any
  tar, and only zeros to the file's end, or as far as is looked, make it `All`. GNU's `D`, a folder of a backup, does have contents.
- Joined gzips are one tar. Zeros after the last are padding. After zeros `gzip` ignores anything else, another
  gzip too, and says "trailing garbage ignored"; the list then has what came before, and is `Damaged`, as after any other bytes there.
- **An `x` header, or a long name, before a `g` header is lost in `tar-core`**, though it is the next
  entry's: its name or its size. The list ends there (`CantFollow`).
- **`tar-core` can't follow every sparse file in pax format 1.0**, and the list ends there, in words that don't blame the archive (`CantFollow`):
  - with its size in a pax record, it counts the map twice, and the entries that follow would be missing unsaid.
    So the list ends after this file;
  - with more than 8 GiB stored, GNU tar writes 0 as the header's size. `tar-core` compares the map with that before it looks at
    the record, and fails. So the list ends before this file. A map that is really broken, or has more than its 10,000
    entries, gives the same kinds of error (`InvalidPaxSparseMap`, `TooManySparseEntries`), and ends the same way.

**What bounds it.** No room is made by a number that a file gives, but for two that can only be small,
in the second table: memory that is refused ends the app, and nothing catches that.

| Constant | Value | Bounds | Why this |
| --- | --- | --- | --- |
| `LIST_BYTES` | 16,000,000 | the bytes of a tar, or of a zip's index, that are read without being asked for | `PICTURE_BYTES`' reason: a few seconds on a slow line |
| `TAIL_BYTES` | 128,000 | the end of a zip that is read | the longest comment, 65,535, and the three records before it fit, and an index of about a thousand files |
| `INDEX_BYTES` | 250,000,000 | a zip's index when more of it was asked for, which is held while it is read | a million entries with names of 40 characters are 86 MB |
| `ENTRIES` | 1,000,000 | the entries of a list | they take about 80 MB, and no person reads more |
| `NAMES_BYTES` | 100,000,000 | all their names together | a million names of 100 bytes |
| `NAME_BYTES` | 1,024 | of one name; of a longer one its end is kept, behind a `…` | the longest key that S3 has |
| `HEAD_BYTES` | 2,000,000 | what is held of a tar's headers before one entry | twice `tar-core`'s own limit of 1 MiB. **`tar-core` alone doesn't bound a sparse map without a line end, or empty sparse blocks that each announce another. Of a map's line of more than 512 bytes it asks for fewer bytes than are held already, again and again.** So each time that it wants more the lister gives it at least twice what it held, and ends the list here |
| `AFTER_END` | 1,000,000 | what is unpacked after a tar's end mark | `tar` pads to 10 kB unless told otherwise |
| `FALSE_ENDS` | 16 | ends of a zip that turn out to be none | one is an accident |

- **What a gzip unpacks to needs no limit**: nothing of it is kept but the entries, and deflate
  makes at most 1,032 bytes of one. 2 GB of zeros, 1.9 MB packed, took 0.2 s. The slowest is a gzip
  of 800,000 empty ones: 3 s for 16 MB. So "List all" of a bomb ends too, and Esc stops it.
- **Every room that the libraries make**, found in their source and run under `prlimit --as`:

| Where | By which number of the file | Bounded by |
| --- | --- | --- |
| `rawzip`, reading | none: it borrows from the buffer it is given | that buffer, 256 kB: more than a header with the longest name, extra field and comment |
| `tar-core`, a sparse map | its count | 1,024 at once, then entry by entry, 10,000 in all |
| `tar-core`, a map in a pax record, and extended attributes | the header's length | it is refused by its length when over 1 MiB, and is here before anything is made of it. The worst, 1 MiB of commas, took 15 MB |
| `flate2`, a gzip's extra field | its length | the field's two bytes: 65,535 |
| `flate2`, a gzip's name and comment | none: byte by byte | 65,535 each, then an error |
| `look::zip`, `look::tar` | none | bytes that have arrived, by the constants above |

**Names are a stranger's text.** `Entries` keeps them private and gives them out only through
`passage::symbols`, so what a name in the list may hold is what a text may. `Entries::row(i, &impl Fit) -> Row
{ date, size, name }` is that way, and words all three columns for both apps. `..` and a leading `/`
are shown as they are, since nothing is written. A zip's name is UTF-8 when it says so or when it
is; else code page 437, the format's own. A tar's is UTF-8, with `�` for what isn't. A date in a zip
often has no time zone, and is then shown without the `Z`.

**How it ended is said, and a list that isn't whole never looks it.** `Ended`, worded by
`look::found_words`; "files" counts what isn't a folder:

| `Ended` | When | The words |
| --- | --- | --- |
| `All` | the end mark; a zip's whole index | "212 files" |
| `AtBytes` | `LIST_BYTES` were read, or `INDEX_BYTES` | "the first 212 files, from the first 16 MB"; of a zip "the first 130,000 files of 1,000,000", its own number |
| `AtEntries` | `ENTRIES` or `NAMES_BYTES` | "the first 1,000,000 files: s3glob lists no more" |
| `Stopped` | Esc | "the first 34,211 files, from the first 1.20 GB: stopped" |
| `BrokeOff` | the body broke off, or a request for more was refused | the same, with "couldn't read on", and what was said on a line of its own |
| `CutShort` | the object ends before an end mark | "212 files · it has no end mark: it may be cut short" |
| `Damaged` | a header, a pax `size` or the gzip can't be read, or headers of more than `HEAD_BYTES` | "the first 212 files · damaged after them"; with none before it "damaged: nothing in it can be read". Where only folders came, here and in the others: "only folders · damaged after them" |
| `CantFollow` | a sparse file, or a `g` header after an `x`, as above | "the first 212 files · s3glob can't read on after them"; with none before it "s3glob can't read what is in it" |
| `MoreAfterEnd` | anything but zeros after a tar's end mark | "212 files · more follows its end mark, which tar doesn't read either" |
| `Miscounted { says }` | a zip's index has another number of entries than it says; without zip64 only the last 16 bits count | "212 files · its index says 213" |

`NotListed(ArchiveKind)` is "zip: its index can't be read".

#### Past the limits, when asked

**Where a limit cut something off, the preview offers to go on**, never by itself, and the size is said before.
**Whatever was found, it offers to download the file**, so `d` does the same over each, but after V28. `look::offers(&Look) -> Offers { read_on: Option<ReadOn>,
download: Option<DownloadBy> }` is the one decider, for the keys, the clicks and what is drawn. While a preview
fetches or reads, and where it was refused, there are none. Else:

| What shows | Read on | Download |
| --- | --- | --- |
| a tar: `AtBytes`, `Stopped`, `BrokeOff` | "List all (5.20 GB)": the object's size | yes |
| a zip: the same, but not `AtBytes` once it was asked for | "List all (86 MB)": its index's length, as measured. Of an index longer than `INDEX_BYTES`, "List more (250 MB)" | yes |
| an image that is `TooLarge` or has `TooManyPixels`, wasn't asked for yet, and is within `ASKED_BYTES`, `ASKED_PIXELS` and `ASKED_DECODED` | "View anyway (42 MB)" | yes |
| anything that is `stuck` because it was `Replaced` | no | yes |
| anything else: a text, an empty file, an image, a whole list | no | yes |

| Constant | Value | Bounds | Why this |
| --- | --- | --- | --- |
| `ASKED_BYTES` | 256,000,000 | an image's file, in place of `PICTURE_BYTES`. It is held beside what its decoder takes | JPEGs of 200 megapixels were 42 and 58 MB |
| `ASKED_DECODED` | 1,000,000,000 | the bytes that it takes once decoded, in place of `PICTURE_DECODED` | the memory of a usual computer |
| `ASKED_PIXELS` | 200,000,000 | its pixels, in place of `PICTURE_PIXELS` | the largest photograph that a phone takes, 16,320 × 12,240 |

**All of it together is at most about 2.8 GB**, for as long as a decode runs: up to 256 MB of it is the file
of another image, which was read and waits for the one decode to end; the preview that it was for may be closed. The rest is
the decode's, about 2.5 GB: a progressive JPEG in four colours has 256 MB
of file, 600 MB of pixels, and 1.6 GB of its decoder's own, 2 bytes for each colour of each pixel.
In three colours, from 58 MB, it took 1.9 GB and 3 s; a usual JPEG of as many pixels 0.7 GB and 1 s.

- **What is read is what was offered.** `Found` has the `Version { etag, size, modified }` of its
  answer. Each request of an asked run sends that ETag as `If-Match`, and each answer's `Version` must equal
  it before any of the body is read, since a server may ignore the header, or have no ETag: then the
  size and the date decide. Else, as on a 412, it is `Replaced`: what shows stays, with the reason, and Esc then
  `p` looks at the new one.
- **The key is Ctrl-R, "read on"; the click is on what says it.** It is a chord, since a
  glob typed over a preview must not cost gigabytes. It does nothing where nothing is offered, and its repeats do nothing,
  as those of a key that answered a question.
- **It reads again from the start, by a run of its own, and adds to the list that shows.** One version gives the same
  entries, so the lister counts those that show already, and sends only what comes after them. There is one list in
  memory, and nothing in it moves. A read that ends before it has counted that far is `Replaced`:
  only a server without ETags can bring that about, by another file of the same size and date.
  **What remains:** if that other file has at least as many entries, the list is the old one's start and the
  new one's rest, and nothing says so. S3 always sends an ETag.
- A tar has no limit of bytes then: `ENTRIES`, `NAMES_BYTES` and Esc end it. Those two count everything the lister reads, the entries that it skips because they show already included. Of a zip the tail and the index are read, not the first 64 kB.
- **It says how far it is**: "reading: 1.20 GB of 5.20 GB · 34,211 files", at most ten times a
  second (`LIST_GAP`).
- **Esc stops it and keeps the list; a later Esc closes.** While it reads, the border says "Stop: Esc" where it said "Close: Esc", and a click there
  does what Esc does.
- **For `STOPPED_GAP`, 800 ms, after an asked read has ended, Esc and a click on Close do nothing**,
  whichever ended it: Esc, or the read itself just before Esc was pressed to stop it. `Look` holds when that
  was (`asked_ended`), and `Look::may_close` compares; no timer runs. Such an Esc leaves the driver's
  `answered` set, so the repeats of a held one do nothing either: the first comes within 700 ms, and from then on each
  is less than `REPEAT_GAP` after the one before. The cost is that a second Esc pressed at once must be pressed again.
  What remains, only where a repeat looks like a press: Esc pressed some time after the read has ended by itself, and held, closes the
  preview by its first repeat if that comes after the 800 ms.
- **A click reads on only if its press came `DOUBLE_CLICK` or more after the offer appeared or
  changed** (`Look::pressed_late`), so the second click of any double click never does.
- **It holds one slot of the shared limit for as long as it reads**, as the download of one large
  file does. With `--max-parallelism 1`, or throttled down to one, searches and downloads wait for
  it.
- The limits of *How long a request may take* hold. A body that breaks off isn't tried again: the
  list stays, `BrokeOff`, and Ctrl-R begins anew. An image's refusal stays with the words it had.
- An image that is larger than a texture may be is no case of its own: what is kept has at most
  `PICTURE_SIDE` a side. The checks of `picture::decode` are the same, in the same order; it is given the
  numbers (`look::Limits`), and has none of its own.
- **`d` and a click on Download open the sheet for this one file**, in the preview's place:
  `About::File`, whose What has one value, the key. It holds the object as it was listed, and the
  glob and the literal lead that it was found by, all taken when the preview opened, so rows that
  came since change nothing. Its one refusal is `NoDestination`. Esc closes it to the results, and
  the list is gone. `d` keeps the rule of *What typed text can start*: it is a command here, and
  Enter must follow.

#### Its states

```text
App::over    = Nothing | Sheet(Sheet) | Look(Look)         what covers the lists: one thing, by type
Look         = { key: String, listed: Option<Mark>, state: LookState }          the file, and the glob that found it; a prefix has none
LookState    = Fetching { run: Run, first: oneshot::Receiver<First> } | Reading(Reading) | Found(Found) | Refused(LookRefusal)
Run          = RunControl, cancelled when it is dropped
First        = Found(Found) | GoesOn(Found, mpsc::Receiver<More>) | Refused(LookRefusal)     what it is. Only an archive goes on
More         = Part { entries, read: u64 }                 at most one each `LIST_GAP`. `entries` has only new ones, or none
             | Ended(Ended)
             | Picture(Result<Arc<Picture>, NotShown>)     an asked image's one answer
             | Refused(LookRefusal)
Reading      = { run: Run, more: mpsc::Receiver<More>, by: Itself | Asked, shown: Found, read: u64 }
Look        += asked_ended: Option<Instant>                when an asked read last ended
Version      = { etag: Option<String>, size, modified }    of one answer; compared whole
Found        = { version: Version, changed: bool, asked: bool, got: Got, stuck: Option<LookRefusal> }     `asked`: what was asked for has come to its own end; `stuck`: why it could not go on
Got          = Empty | Text { passage: Passage, unpacked: bool, extent: Whole | Beginning | Damaged }
             | Picture(Format, Arc<Picture>) | PictureNotShown(Format, NotShown) | NotText(Binary | Gzip | Other(name))
             | Archive { of: ArchiveOf, entries: Entries, read: u64, ended: Option<Ended> } | NotListed(ArchiveKind)
ArchiveOf    = Zip { index: u64, says: u64 } | Tar | TarGz     how long its index is, as measured, and the count that it gives
ArchiveKind  = Zip | Tar | TarGz
Entry        = { name, what: File(size) | Folder | Link | Special, modified: Option<Utc | Local> }     private but for `Entries`' ways out
Picture      = { width, height, pixels: Vec<u8> }          at most PICTURE_SIDE a side
NotShown     = NoImagesHere | TooLarge | TooManyPixels { width, height, decoded } | Broken
Decode       = Fn(Format, &[u8], &Limits) -> Result<Picture, NotShown>
Config      += decode: Option<Decode>                      the window's `picture::decode`, by `showing_images`; the TUI has none
Input       += Looked(First | More) | Press(PressOn::ReadOn)
Target      += Look | CloseLook | ReadOn | DownloadLooked
KeyOutcome  += ReadOn | OpenSheetForLook
About       += File { object, glob, lead }                 the sheet's
Flow        += Scroll(Move)                                the preview's text moves; the app has where it is
```

![A preview's states](docs/diagrams/look.svg)

Source: [`docs/diagrams/look.d2`](docs/diagrams/look.d2).

| # | State | Event | Guard | Does | To |
| --- | --- | --- | --- | --- | --- |
| V1 | closed | `p` in the results, a click on Preview | the selected row is a file, on screen | starts its run; any request is that run's | `Fetching` |
| V2 | closed | the same | it is a common prefix | sends nothing | `Refused(Prefix)` |
| V3 | closed | the same | it is off screen | shows the row (*Focus and keys*) | closed |
| V4 | closed | the same | there is no row; or a click, and the results don't have the keys | nothing | closed |
| V5 | closed | `p` anywhere but in the results | — | text, or nothing on the limit control | closed |
| V6 | `Fetching` | `Looked(First::Found)` | — | shows it, from the top | `Found` |
| V6a | `Fetching` | `Looked(First::GoesOn)` | — | shows the list, which grows | `Reading` by itself |
| V7 | `Fetching` | `Looked(First::Refused)`, or the run's task is lost | — | says why | `Refused` |
| V8 | any open | Esc, no question up; a click on Close | neither V21 nor V24 | drops it, and with it the run. The keys are the results' again, and the closing Esc's repeats do nothing (`Driver`'s `answered`). A question that is up when Close is clicked stays | closed |
| V9 | `Reading`, `Found`, with text or a list | a key that scrolls | — | `Flow::Scroll` | the same |
| V10 | any open | any other key but those of V27 and V28, Ctrl-O, `p` and `q` included; a paste; a press or a click on nothing that is a preview's or a question's | — | nothing | the same |
| V11 | any open | the app ends or is closed: Ctrl-C in the TUI, a signal, the window's close once it doesn't ask or has been answered | — | `Driver::close` cancels the run and waits for it | — |
| V12 | any open | the deadline, a query's events, a download's progress, a tick, a resize | — | what they do with nothing open. The preview stays: it is of the file that it was opened on | the same |
| V13 | any open | the window's close, while a download runs | — | asks, over the preview | the same |
| V14 | any open | with that question up: an answer, by its key or a click on its button, which `takes_mouse` doesn't stop | — | what it answers. Esc and `n` only say no | the same, or V11 |
| V15 | any open | with it up: a key that is no answer | — | withdraws the question, and does its own work here (V9, V10, V22, V23, V25 to V28) | the same, or that row's |
| V16 | any open | with it up: a press that is not on an answer | — | withdraws nothing, since `takes_mouse` is false. A click on Close, Stop or an offer does what its row says (V8, V21, V22, V25), which is nothing in V23, V24 and V26, and the question stays | the same, or that row's |
| V17 | closed, `Found`, `Refused` | `Looked` | — | nothing. No receiver is left that could give one | the same |
| V18 | `Reading` | `Looked(More::Part)` | — | notes how far it is. Any entries go at the end of the list, which then has no `ended`; the scrolled place stays | the same |
| V19 | `Reading` | `Looked(More::Ended)` or `Looked(More::Picture)` | — | a list notes how it ended; an image shows, or why it doesn't | `Found` |
| V20 | `Reading` | `Looked(More::Refused)`, `Replaced` included, or the task is lost | — | keeps what shows, and says why. A list with no `ended` is `BrokeOff` | `Found` |
| V21 | `Reading`, asked | Esc, no question up; a click on Stop | — | drops the run, and keeps what shows. A list with no `ended` is `Stopped`. This Esc's repeats do nothing | `Found` |
| V22 | `Found` | Ctrl-R, a click on what says it | `offers` has it; the click's press was late enough | clears `stuck`, and starts a run with the limits for asking | `Reading`, asked |
| V23 | any open | the same | nothing is offered, or the press was too early | nothing | the same |
| V24 | `Found` | Esc, no question up; a click on Close | less than `STOPPED_GAP` since an asked read ended | nothing; `answered` is set | the same |
| V25 | `Found` | `d`, a click on Download | `offers` has it; for `d`, V28 has not been in this preview | opens the sheet for this file | closed: `Over::Sheet` |
| V26 | any open | the same | nothing is offered, or V28 has been and it is `d` | nothing | the same |
| V27 | any open | a character that is none of the above, with no modifier but Shift | no asked read runs | drops it, as V8, and types the character at the end of the pattern box, which gets the keys | closed |
| V28 | `Reading`, asked | the same | — | nothing, but that `d` does nothing from then on (`Look::type_over`, `DownloadBy::Click`), and no hint names it: what was read can have taken minutes | the same |

- **What is typed over a preview is typed in the pattern box**, as over the sheet. Else `prod` and Enter,
  typed in the results, would open a preview by its `p`, the sheet by its `d`, and start a download
  (*What typed text can start*). In V28 `d` does nothing, nor in that preview once
  the read has ended, since it may be the rest of the text, however late. A click on Download still opens this file's
  sheet, and by keys so do Esc, `p` and `d`. `p` does nothing here,
  since it can still be down from the opening.

- **A held Esc closes the preview and nothing more**, where the app can tell that a key is held.
  In an app that can't tell, as most terminals and gpui under X11, its repeats are Esc pressed again in the results, as after the sheet:
  with marks the next asks and the one after clears them. `q` isn't a key that closes, because
  held it would go on to quit.
- **One decode at a time.** The driver owns a semaphore of one permit. A preview's task takes it
  just before the decode and moves it into the blocking work, since a decode that has begun runs
  to its end even when its preview is closed. Nothing else needs it, so a text never waits for a
  decode.
- The driver keeps the runs of closed previews until they are over, only so that `Driver::close`
  waits for them within `STOP_WAIT`.
- The run's one task is spawned through `crate::spawn`, like the start screen's attempt.

**Keys.** `input::handle_look_key` has every key while it is open:

| Key | Does | `KeyOutcome` |
| --- | --- | --- |
| Ctrl-C, in the TUI | | `Quit(Now)` |
| Esc | closes it, or stops what was asked for (V21); just after that, nothing (V24). The focus is still the results', and the selected row the same unless the rows have changed | `CloseLook` |
| Up, `k`, Down, `j`; PgUp, PgDn, Space; Home, End | moves the text by a row, by a page, to an end; Space is PgDn | `Scroll(Move)` |
| Ctrl-R | reads on, where that is offered | `ReadOn` |
| `d` | the sheet for this file, where that is offered, and to the key too (`DownloadBy`): not once text was typed over an asked read (V28) | `OpenSheetForLook` |
| any other character that is typed, but `p` and `q` | closes it, and is typed at the end of the pattern box, which gets the keys (V27); while what was asked for is read, nothing (V28) | `Edited`, or `Nothing` |
| any other, `p` and `q` included | nothing | `Nothing` |

**The app has where the text is scrolled to**, unlike a list's place: no key's meaning turns on
it. The TUI's `Screen` keeps the place in the text that the last scroll put first, and finds its
row again at each size (`tui::look::Scrolled`), so that a resize of many steps ends where it began;
the window's text area has its own. The wheel over the preview moves it by 3
rows, or by pixels in the window.

**The text area in the window never gets a key**, though a press in it gives it gpui's focus:
`page` stops each one before any widget's binding (*The window*). So Esc closes the
preview at the first press, and a question's keys answer it. `Preview::scroll` does
what `Flow::Scroll` says. The key that selects all of a box (`line_edit::selects_all`) selects all
of the text.

#### In place of the lists

**It takes the place of the results and the history**, since a line of text needs the width.

| | While a preview is open |
| --- | --- |
| The download sheet | can't be open too (`Over`). `d` opens it in the preview's place, for the file; Esc, then `d` or Space, for the search, with the row still selected |
| Marks | stay. Their count is on the preview's bottom border in the TUI and at the right of its title in the window, as on the sheet's |
| The status block | goes on: the query, the progress of a download, a question. Its hints are the preview's |
| Back | does nothing, and nor does Ctrl-O, as with the sheet. The TUI doesn't draw it, and the window dims it, and Download, under the cover |
| The TUI's text selection | dropped by the press or key that opens it, and none begins inside it. Shift+drag selects by the terminal, as everywhere |
| Copy, in the window | copies what is selected of the text, else nothing (*The clipboard*). Of several selections, which the text area makes with Alt, each that isn't empty, on lines of its own and in the text's order |
| The mouse | reaches Close, what is offered, the wheel, the scrollbar and a question's answers, and in the window selects text. Nothing else: `App::takes_mouse` is false |

In the window it is drawn over the cover: a frame with the key, the
heading, and a gpui-component `Button` "Close". Text is gpui-component's `Textarea`, read-only and
in the fixed font, which wraps, scrolls and selects. It takes no edit, paste or
drop. Its search and its menu are off: the page would have the keys of the search's box, and the menu
offers Cut and Paste. The module `preview` is the only one that names its state,
and frees it when the preview closes. An image is gpui's `img`, no larger than its pixels and the
room (`ObjectFit::ScaleDown`); while it fetches there is a gpui-component `Spinner`. It is no gpui-component `Dialog`, which
keeps for itself whether it is open and takes Esc first. **A list is gpui-component's `DataTable`**, with the columns Date, Size and Name, which draws only the rows on screen. At 1,000,000 rows of 30 pixels it
shows the right rows up to the last, in under 1 ms a frame. Its place is an `f32`, whose steps are 2 pixels from the 560,000th row on, so
there a touchpad moved very slowly, by a pixel an event or less, moves nothing; the wheel, the scrollbar and the keys do. It has no
selection, sorting or menu, a row does nothing under the mouse, and `Preview::scroll` moves it, as the text. A name too long
for its column loses its start, and is whole in a tooltip. The table holds none of the entries: it reads each row out of the
`App` as it draws it. So the screen has one table for all its previews, which is as well, since gpui-component never frees a
table that was drawn: its menu's trigger holds it. Why a list isn't longer is on lines between the heading and it.

What is offered are two `Button`s in the heading's
row, away from Close and from where Preview was, and below the heading's words where they have no room beside them. Beside the
words the row is as high without them, so that the list stays where it is. In a window narrower than its least width, which some window
managers make, the list moves up by a line when they go. "Download" is at the right in both places, so it never comes under a pointer
that was on "List all". Close reads "Stop" while what was asked for is read, in the same place. In the TUI a list's row is one line, whose name loses its start, marked `…`,
when it is too long. A name has at least 20 columns while something else can give way: first the time of day (below 60 columns of terminal), then the date
(below 50), then the space before the size (below 40). The width alone decides (`tui::look::columns_in`), so the rows are aligned and stay so. The offers are words in the bottom border; where one has no room there it is in the key hints.

When it closes, nothing holds the
image any more, and gpui takes one that nothing holds out of the graphics memory. `Wires::uncovered`
makes the second click of a double click on Close do nothing to what was under it.

#### Why it can't be shown

`LookRefusal` is a closed enum, made from S3's answer by `look::refusal`, and worded by
`look::refusal_words`, an exhaustive `match`:

| `LookRefusal` | From | The words |
| --- | --- | --- |
| `Prefix` | V2 | "a prefix, not a file · Esc, then Tab: list what is under it" |
| `NotAllowed` | `AccessDenied`, or a 403 with no code | "not allowed to read it: this sign-in may list the bucket, but may not get this file" |
| `Archived { restoring }` | `InvalidObjectState`; `restoring` from the listing | "archived: it has to be restored before anything can read it", or "archived: it is being restored; try again later" |
| `CustomerKey` | `InvalidRequest` whose message names server-side encryption | "encrypted with a key that its owner sends along, which s3glob can't" |
| `Gone` | `NoSuchKey`, or a 404 | "gone: it has been deleted since it was listed" |
| `Failed(brief)` | any other, a body that broke off included | "couldn't read it" |
| `Replaced` | an answer to a later request is of another `Version`, or a 412; or an asked list ended before what shows | "replaced while it was being read · Esc, then p: look again" |
| `Lost` | the task panicked | "s3glob failed while reading it" |

What S3 said (`RetryError::brief`), or `retry::silence` of a body that stopped, is on a line of
its own below the words, through `Fit::symbols`, since a server sends it: a 403 can be about the
bucket's policy or about a KMS key, and only that says which. `look::refusal` keeps its first
1,000 characters (`SAID_CHARS`), with `…` when there were more, since an app wraps it for every
frame. An empty object answers a range with `InvalidRange`, a 416; that is `Got::Empty` and no
refusal. The listing's storage class refuses nothing by itself: an object restored since then can
be read, and S3 knows.

`NotShown` says why an image isn't one: "only the window shows images", "larger than 16 MB",
"too large to decode: 60000 × 60000 pixels", "it can't be decoded".

#### Deciders and invariants of a preview

| Rule | Decider |
| --- | --- |
| Whether a row can be previewed, for the key and the click | `input::look`, a `KeyOutcome::Look` that `needs_row`; whether it is a file, `marks::can_mark` |
| Whether Preview is drawn or on | `App::offers_look` |
| What a key does while it is open | `input::handle_look_key` |
| What the bytes are | `look::kind` |
| How much is fetched, and which requests follow | `look::fetch`, over `Bucket::read_start`, and `Bucket::read_part` for a zip |
| Which limits hold | `look::Limits`, made by `fetch` of whether it was asked for, and handed to the listers and to `Decode` |
| Whether an answer is of the same version | `Version`'s equality |
| Whether Esc or Close closes it yet | `Look::may_close` |
| What is offered beside what shows, and with which size | `look::offers`; its table is `what_is_offered_goes_by_what_shows` |
| What is in a zip, and where to read next | `look::zip::list` |
| What is in a tar, and when to stop | `look::tar::Lister` |
| Why it can't be shown | `look::refusal`; worded by `look::refusal_words` |
| What a symbol of its text may be | `passage::symbols`, by the app's `Fit` |
| How its text is broken into rows | `Passage::wrap` in the TUI, the text area in the window |
| What the window copies of it | `Preview::selected` |
| Whether an image is decoded | `picture::decode`, by the limits it is given |
| How an entry's date, size and name read | `Entries::row` |
| What covers the lists | `App::over`; `takes_mouse`, `has_keys` and `box_with_keys` read it |

| Invariant | Enforced by |
| --- | --- |
| Nothing is fetched unless `p` in the results or a click on Preview asked, and no more than the limits unless Ctrl-R or its click did | `only_p_and_its_click_fetch`: every `KeyClass` from every focus, and the strings of `only_the_listed_strings_start_a_download`, against an S3 that counts GETs |
| Unasked, at most `LOOK_BYTES` are read of the first answer, whatever the server sends; then nothing more, but of an image `PICTURE_BYTES`, of a tar `LIST_BYTES`, and of a zip `TAIL_BYTES` and `LIST_BYTES` | `a_preview_reads_no_more_than_it_says`: a server that ignores the range and never ends, an object that has grown since it was listed. `an_image_is_read_whole_or_only_described`: to the byte, one request for an image of at most 64 kB, for one that says it is too large, and in the TUI; else two. `an_unasked_tar_stops_at_its_limit`: a plain one and one in a gzip, a server that ignores the range, and a body without end; and one of at most 64 kB takes one request |
| What shows is of one version of the object, as far as its ETag tells, or without one its size and date | type: a `Found` is made of one answer, or of answers whose `Version`s are equal. `a_zip_replaced_between_two_requests_is_refused`: with an ETag, without one, and by a server that ignores `If-Match`. `an_image_replaced_between_two_requests_is_the_second`: by another image, by 16 MB of text, which is a `Beginning` of at most 64,000 bytes, and by a server that ignores the range |
| An answer shows only under the key it was asked for | type: the receiver is in the `Look`. `a_late_answer_is_never_shown`: an answer held, closed, another file opened, the first released |
| Whatever closes a preview stops its work, and nothing of a closed bucket's runs on | type: dropping `Run` cancels. `every_way_out_of_a_preview_stops_it`: V8 and V11, with the body held and while a list grows by itself; V21, by Esc and by a click on Stop, and V11, while what was asked for is read, of each kind; counting the bytes that are read after each; and in `text_opens_while_a_decode_is_held` with a decode; `Driver::close`'s future ends only once each is over |
| At most one decode runs, and nothing else waits for it | `text_opens_while_a_decode_is_held`: the first image's decode held, it is closed; a text opens, and a second image's decode begins only once the first has ended |
| A held key that closes a preview does nothing more | `a_held_key_closes_a_preview_and_nothing_more`: Esc and its repeats as `Held::Yes`, with marks and without; and a held `q` does nothing at all |
| No raw byte of a file reaches a terminal or the window | type: `Passage`'s text is private. `prop_a_passage_is_drawn_whole_and_safe`: over arbitrary bytes, tabs, tag characters and long runs of accents, and widths from the widest symbol up: every symbol is visible and of at most `SYMBOL_CHARS`, no row is wider than the room, and each symbol is in one row, in order. In less room each row has one symbol. The unwrapped text has the same symbols |
| The window's text takes no key and no edit | `the_text_takes_no_key_and_no_edit`: after a press in it, letters, the keys of edits, of the clipboard and of the library's search, a middle and a right click |
| A small gzip can't become a large text, and a part is never shown as the whole | `a_gzip_is_unpacked_no_further_than_it_says`: tens of MB of zeros in 64 kB; two members; an empty first one; one cut by the range; one damaged in the middle, and one at its start |
| An image's sides, pixels and lengths of chunks are checked before room is made by them, and what is kept is at most 2,048 pixels a side. A decode's peak is only as small as *Hostile content* says | `a_hostile_image_is_refused_or_small`, by refusal or by the peak of what is allocated: a PNG of 7,000 × 7,000 with 16 bits a channel, one of 50,000,000 × 1, for each format a header of 60,000 × 60,000, a GIF of thousands of frames, a GIF and a WebP whose frame is larger than they say, a WebP whose chunk says it is longer than the file, and a cut file. `an_image_that_was_asked_for_may_be_larger` decodes a PNG of just over 50 megapixels with the asked limits, and has headers of just over 200 megapixels and 1 GB refused. `a_preview_whose_task_panics_says_so` has a decoder that panics |
| Only `picture::decode` decodes, and gpui's image element is given only its pixels | clippy `disallowed-methods` and `disallowed-types`, for the ways that *Hostile content* names. A codec's own decoder and a widget that takes an image's source are left to the review |
| Each answer of S3's has its words | `every_look_refusal_has_words`, through `FakeS3`, at 80 columns |
| Every state decides every event | `look_table_is_exhaustive`: `LookState` with each `Got` × `KeyClass` × the click targets × a question up or not, through exhaustive `match`es; and each hint names a key that does something. `a_preview_says_what_it_offers` is the window's: its buttons are there, and its hints name Ctrl-R and `d`, exactly while they do something. In a narrow terminal `the_borders_words_never_overlap` has each offer in the border or in the hints at every width that has room, and `what_a_narrow_border_leaves_out_is_in_the_hints` the words |
| A preview is of the file it was opened on, whatever the rows do | `new_rows_leave_the_preview_alone`: another query's rows, an emptied list and a tick while it is open |
| A list that isn't whole says so | `every_cut_list_says_so`: each `Ended`, by an archive that ends so, and `Stopped` by `esc_stops_then_closes`. `the_list_is_what_tar_and_zip_say`: against the fixed archives that `look/archives/make.py` makes, by GNU tar in each of its formats and by Info-ZIP, with their own listings beside them; the pax sparse files that `tar-core` misreads among them, `hand-sparse-size.tar` and `gnutar-pax-9GiB-sparse.tar`, which say `CantFollow`; and by libarchive, busybox, Python, Go and `git archive`, with dates before 1970 and the header of a file of more than 8 GB |
| A small archive can't take much memory, or go on without end | `a_hostile_archive_costs_little`, by the peak of what is allocated, as for images: a zip whose index lies of its place, size and count, with and without zip64; a comment of false ends; a tar with a pax header, a long name and a global header of 8 GB, with `x` and `g` headers without end, with a sparse map without a line end, one with a long line (`hand-sparse-long-line.tar`) and empty sparse blocks without end, and with a pax `size` that is no number; a gzip bomb; a million entries, and more |
| A gzip ends where `gzip` has its end, and a damaged one gives what it has | `a_gzip_ends_as_gzip_has_it`: zeros, members, zeros between them, other bytes and a missing trailer. `a_damaged_gzips_list_is_the_same_in_any_pieces`: from one byte at a time to all at once |
| A zip is read by at most three requests, and at most `LIST_BYTES` of its index unless asked | `a_zip_is_read_from_its_end`: the ranges asked for, of one that is small, one with a comment of 65,535 bytes, one whose index is further off, and one whose index is over the limit; and `an_asked_zip_reads_the_index_that_was_measured`: the size offered is what is then read beside the tail, also when the index lies about it, or is longer than is read of one |
| An asked read is of what was offered | type: `Version`. `an_asked_read_is_of_what_was_offered`: replaced by a larger tar, and by another kind, for each kind that is offered; with an ETag, without one, and by a server that ignores `If-Match`. It counts the bytes read, which are none of the new one's, and what shows is unchanged |
| A list only grows | type: `More` has nothing that takes from it. `an_asked_list_goes_on_where_it_was`: the list after an asked read is the one that a single read gives, with each entry once; stopped before it has counted as far, it is unchanged. A list that was stopped just below `ENTRIES`, and one just below `NAMES_BYTES`, end at the same entry when they are read on as when read at once |
| No raw byte of a name reaches a terminal or the window | type: `Entries`' names are private. `prop_an_entry_is_drawn_safe`: arbitrary bytes, in each format |
| A click or a held key never reads on by accident | `only_ctrl_r_and_a_late_click_read_on`: `p` held over the preview's opening, a double click where the offer appears, typed text and a paste, against an S3 that counts bytes |
| Esc stops a read that was asked for, and the list outlives it | `esc_stops_then_closes`: a tar and an image, with the body held; Esc held, as `Held::Yes` and as `Unknown`, with a first repeat after 200 and after 700 ms; and a read that ends just before Esc or a click on Close, for each `Held`. `a_read_that_breaks_off_keeps_the_list`: a body that breaks off, and a 403 for the second request, of a tar and of an image. A silent server breaks the body off (`a_server_that_falls_silent_is_given_up_on`) |
| Download gets the file that was looked at | `the_sheet_is_of_the_file_looked_at`: with other rows since, from a search and from the marked list, in each path mode |
| A closed preview leaves nothing in the window | `a_closed_preview_leaves_nothing_in_the_window`: a text and an image in turn, closed by the key and the button, by weak handles. Of a list the window has no entry |
| In the window a list is only read, and stays where it is scrolled to | `an_archive_shows_a_list_that_only_scrolls`: each key that scrolls, the wheel, and every button of the mouse on a row; it draws no more rows than there is room for. `a_list_that_grows_stays_where_it_is_scrolled_to` |
| In the window no button lies on anything | `the_buttons_of_a_preview_lie_on_nothing`, from 1,100 pixels wide to 380 |

**What it adds.** The core gets [`flate2`](https://crates.io/crates/flate2) with its Rust backend,
and with it `miniz_oxide`, `crc32fast` and `adler2`: MIT, Apache-2.0, Zlib and 0BSD, all approved. `rawzip` and `tar-core` bring
nothing that isn't there already.
`s3glob-gui` names [`image`](https://crates.io/crates/image) 0.25 (MIT or Apache-2.0) with the
features `png`, `jpeg`, `gif` and `webp`; gpui already builds that version with those.
`licences/generate.sh` writes the lists again.

#### What a preview leaves out

Following the selection, or going from file to file while it is open; more than the beginning, or
the end of a log; finding text in it; a menu on its text; downloading or
marking from inside it; colours, of the terminal's escapes or of syntax; UTF-16; zstd, bzip2, xz, 7z and rar,
also around a tar, and what is in a Parquet file; opening, extracting, selecting or finding an entry, where a link points, and an archive in an archive;
more than the first 64 kB of a text, also when asked; reading only the headers of a plain tar, by a request for each;
telling an image's pixels before its file is read; a zip's names in other code pages, and its Unicode path fields; animation; images in a terminal; saying that a JPEG is cut, which its
decoder only logs and `image` doesn't pass on; an earlier version of the object;
restoring an archived one.

### The help

A person can look up what a pattern finds and which key does what without leaving the app: `?` or F1
shows a small box over the lists, with two tabs, **Patterns** and **Keys**. Both apps have it, with
the same words, on the start screen and in an open bucket.

```text
┏ Patterns   Keys ━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━ Close: Esc ┓
┃A * in a pattern stands for any characters, up to the next /.                 ┃
┃                                                                              ┃
┃logs/*              everything directly inside logs                           ┃
┃logs/*.csv          the .csv files directly inside logs                       ┃
┗━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━┛
```

**It is only read.** Opening, reading and closing it changes no pattern, search, selection or mark,
and sends nothing to S3. What goes on goes on, as under a preview: a listing, a download, a question.

```text
HelpTab      = Patterns | Keys
App::over   += Help(HelpTab)              so it is never over a sheet or a preview, nor under one
Start::help  = Option<HelpTab>            `None` while something connects
HelpKey      = F1 | Question | Tab | …    a key that the Keys tab names: its words and its press, by one `match`
Act          = Help | Mark | …        what such a key does: its words, by one `match`
Row          = { keys: &[HelpKey], act: Act }
HelpClick    = Open | Close | Show(HelpTab)
Target      += Help(HelpClick)            of both screens
KeyOutcome  += OpenHelp(HelpTab) | InHelp(HelpDoes)      `Help(HelpTab)` on the start screen
HelpDoes     = Nothing | Close | Show(HelpTab) | Scroll(Move) | Quit
start::Flow += Scroll(Move)
```

| # | State | Event | Guard | Does | To |
| --- | --- | --- | --- | --- | --- |
| H1 | closed | F1, with no modifier but Shift | no sheet and no preview; on the start screen, nothing connects | the focus stays | open, Patterns |
| H2 | closed | `?`, with no modifier but Shift | as H1, and the keys are in no text box | the focus stays | open, Keys |
| H3 | closed | a click on Help | as H1 | the focus stays | open, Patterns |
| H4 | open | Esc; a click on what closes it: "Close: Esc" in the TUI; in the window Help, or anywhere outside the popup | — | the control that had the keys has them again. This Esc's repeats do nothing where the app can tell that it is held | closed |
| H5 | open | F1, `?`, pressed again or held; in the TUI a click on Help | — | nothing | open |
| H6 | open | Tab, Shift-Tab, Left, Right; a click on a tab | — | shows the other tab, or the one clicked | open |
| H7 | open | Up, `k`, Down, `j`, PgUp, PgDn, Space, Home, End | — | `Flow::Scroll`: the TUI moves the text where it is too low for it | open |
| H8 | open | Ctrl-C in the TUI; a signal; the window's close | — | what it does with nothing open. A question that this asks shows over the help, and its keys answer it | — |
| H9 | open | any other key, `q` included; text; a paste; any other press, click or wheel | — | nothing | open |
| H10 | open | rows, answers, ticks, a download's progress, the start screen's readings | — | what they do with nothing open | open |

- **`?` is text in a text box**, since it is part of a glob. F1 is no text anywhere. The limit control,
  which takes digits, ignores `?` as it does the letters.
- **Over the sheet and a preview neither opens it.** F1 does nothing there, and `?` is typed text, as any
  character that is no command there is (V27).
- **`?` opens on Keys, where someone who presses it in the results is; F1 and the button on Patterns**,
  which are what someone in the pattern box needs.
- **The keys that open it don't close it** (H5). A terminal can't tell a held key, which would open and close it in turn.
  And a glob typed in the results can begin with `?` or `??`: the help reads what follows, and does nothing with it,
  however slowly it is typed (*What typed text can start*).
- **The examples and the words over them have the delimiter in use**: the open bucket's, or the one that the start
  screen's options say, and `/` while they say none that can be used. One that a pattern gives a meaning to, `*`, `?`, `[`
  or `{`, is in the examples as a pattern has to have it, `[*]`, and the words over them say so. The `/` between the
  bucket and the pattern is always one.
- `q` does nothing, as over a preview: held or pressed twice, it would go on to quit.

| Rule | Decider |
| --- | --- |
| Which key opens it, and on which tab | `help::opened_by` |
| What a key does while it is open | `help::handle_key`, for both screens |
| What a click on Help, on what closes it and on a tab does | `help::on_click`, for both screens |
| What is in it | `help::examples`, `help::lead` and `help::places` |
| How a key is written on this system | `HelpKey::on` |
| Where it is and how far it is scrolled, in the TUI | `tui::help` |

| Invariant | Enforced by |
| --- | --- |
| Each example finds what its words say, with any delimiter that is not in the examples themselves | `each_example_finds_what_it_says`: through a real listing, with `/`, `\|` and each character that a pattern gives a meaning to. One added without its case doesn't compile. On the start screen, `the_examples_have_the_delimiter_of_the_options` |
| Each key that is listed does what its words say, on each `Keymap` | `each_listed_key_does_what_it_says`, and `each_key_listed_for_the_start_screen_does_what_it_says`: each pressed in its place, and an `Act` added without its check doesn't compile |
| It changes nothing behind it | `the_help_changes_nothing_behind_it`: every `KeyClass` from every control of the open bucket. `the_help_of_the_start_screen_changes_nothing_behind_it` |
| A question shows over it, and its answer leaves it open | `a_question_is_answered_over_the_help` |
| F1 or `?`, held down or pressed again, leaves it open | `a_held_key_leaves_the_help_open` and `a_held_key_leaves_the_help_of_the_start_screen_open`: whenever the first repeat comes, and with and without a terminal's word for it |
| No typed text starts a download by way of it | `only_the_listed_strings_start_a_download` has `?` among its letters; `nothing_typed_over_the_help_starts_a_download`, at several speeds |

**The Keys tab lists what the key hints and the buttons have**, by place, and no key that edits text.
In the TUI both tabs are whole at 80 columns by 24 lines; where they are not, the bottom border says
" ↑↓: more ", and the places of the Keys tab are in one column where two have no room.

**In the TUI** ` Help: ? `, or ` Help: F1 ` while a text box has the keys, is at the right end of the
pattern box's top border, and of the start screen's box, where there is room; a click on it is H3.
The box covers both lists, as a preview does, and takes the mouse (M28 to M30). On the start screen it covers what is between the box and
the foot.

**In the window** a small gpui-component `Button`, "Help", is beside the label of the pattern box and of the
start screen's box (`draw::help`). It is the trigger of the library's `Popover`, and a `TabBar` in that has the tabs.
The popover is open while the core says so (`Popover::open`), and what it asks for by itself, at a press on the button
or beside the popup, is `HelpClick::Open` or `Close`. So the core alone decides, and where it refuses, the next
frame shows that: a press that comes after an Open and before the frame with the cover over the button.
A `Dialog` would be open or not by the window's `Root`.

- The button closes what it opened, and a double click on it is one click: a page drops the rest of a double click
  that opened or closed the help (`Wires::uncovered`).
- It fits a window of 800 by 500 whole, so `Flow::Scroll` does nothing there.
- The cover lies under it, as under the sheet, so a press beside it closes it and does nothing else. That is so of a
  press on a question's answer too, which then answers as well.
- The popup's text has the window's focus while it is open (`Wires::help_focus`), so that a screen reader reads it.
  gpui draws a popup outside the page's part of the accessibility tree, where the page can't name it as its active
  descendant. It is still on the page's path for keys, which all go to the core. `Wires::follow_help` gives the focus
  back, and to a list of choices that had it. It does so for a refused press too, since the popover takes the focus
  before it asks.
- `the_help_of_an_open_bucket_is_whole_and_takes_the_mouse`,
  `the_help_of_the_start_screen_is_whole_and_gives_the_keys_back` and `a_refused_help_leaves_the_focus` pin these, from gpui's events.

### Results and history scrolling

Both panes show a window onto a list: the results onto `Rows::items`,
the history onto the Marked entry, when there is one, and the snapshot's
entries. Each keeps a `Scroll`:

```text
Scroll = { selected: usize, offset: usize, keeps: Keeps }   index of the selection; first index shown
Keeps  = Selection | Window { cut }           what stays in view when the list or the height changes
Window = { offset: usize, shown: usize, more: usize }
Move   = Up | Down | PageUp | PageDown | Home | End
```

The marked list has its own (*Marking files*). The search results' `Scroll`
lives in `Rows`, so it belongs to the rows' owner: rows that change hands
(rows 12 and 17 of the query table) start at `Scroll::TOP` (`selected` 0,
`offset` 0, `keeps` `Selection`), and an emptied pattern drops it with the rows. That is how **a
new query resets the selection to the top**: when its rows replace the old
ones, at its first match or its end, not at the moment it is issued, so the
dim previous rows keep their place until then. The history's `Scroll` lives
in `QueryView` beside the `HistorySelected`. `Scroll::follow_at(self,
selected, len, height)` sets its `selected` to that entry's index in the pane's
list, then follows: the snapshot,
after the Marked entry when there is one. `Newest` and an unlisted id are
the snapshot's first. After a move, the id becomes the entry at the new
index (*History § Selection*).

**A pane keeps its selection in view until the wheel takes the window away
from it.** In a pane with height and items, `keeps` is `Window` exactly while
the selected item is outside the window, and only the wheel, or the GUI's
scrollbar, can put it there.
With no items it is `Selection`, and so it is
with no height, but in a window left cut (below). While it is `Selection`, `follow`
moves the window as little as shows the selection; while it is `Window`,
`follow` leaves the window where it is. `keeps` is private to
`app::scroll`, so a `Scroll` is made only there, and each function that returns
one sets it afresh, from whether the selected item is shown. So nobody clears it: a selection that comes
into the window, by the wheel, a taller pane or its entry moving there, is
followed again.

It is stored, though it could be read off the other two at any moment, because
`follow` needs the answer from *before* the change and is given the length and
height from after it. When the count line first appears over the selected last
row, or a shorter pane cuts it off, the selection is outside the new window
just as one the wheel left is, and only one of the two is to be followed. The
alternative, handing `follow` the old length and height, needs every caller to
keep them, and for the history a change to the marks has already changed the
length by then.

**An item is on screen only when all of it is in view**, at the top and at the
foot alike. An app whose list stops within an item says so in `ScrolledTo`:
`first` is the first whole item and `whole` how many there are from it. With
fewer than there is room for, the window was left *cut*: its last item is not on
screen. `cut` is part of `Window`, since it matters only while the selection is off
screen: when the selection is to stay in view, the app shows the whole of it.
What the core has shown counts as on screen until something scrolls, even in a
pane lower than an item. There a scroll always leaves the selection off screen, the
next key shows it, and the one after acts. The TUI's cells hold whole rows, so
its windows are never cut.

**`Scroll::follow(self, len, height) -> Scroll` is the one decider for
the visible window**, and `Scroll::window(self, len, height) -> Window`
reads it: `window` follows first, then counts. `height` is the pane's
capacity in items: inner rows for the results, inner rows divided by two
(an entry's two lines, rounded down) for the history. The rule:

- The *capacity* at an offset `o` is `height − 1` when `height ≥ 2`, the
  `Viewport`'s `count_line` is true, and more than `height` items lie at or
  after `o` (the last row is spent on the "… and N more" line), and
  `height` otherwise. In the TUI `count_line` is always true.
- `selected` is clamped to `len − 1` (0 when empty).
- While `keeps` is `Window`, the offset stays, or becomes `len − 1` when the
  list has shrunk past it. The rest is for `Selection`, and for a `height` of 0
  whose window was not left cut, where no window is left to keep.
- If `selected < offset`, the offset becomes `selected`. If `selected`
  is at or past `offset + capacity(offset)`, the offset becomes the
  smallest `o` with `selected < o + capacity(o)`. Otherwise the offset
  stays. So the view moves only as far as it must to keep the selection
  in it, and never moves on its own; only the wheel moves it otherwise.
  With `height` 0 nothing is shown, the offset becomes `selected` and `keeps`
  `Selection`, so no key waits for a row that can't be shown.
- `shown` is `min(capacity(offset), len − offset)`, and `more` is
  `len − offset − shown`: **only the items below the window**, wherever the
  selection is. Nothing above the window is counted; the results title carries
  the total.

**Nothing on the pane says that its selected row is off screen.** No row is
drawn reversed, and while the pane has focus the key hints say which keys show
it (*Focus and keys § Key hints*). A pane without focus never shows its
selection.

`Scroll::show(self, len, height) -> Scroll` follows as `Selection` does,
whatever `keeps` was. **Whatever chooses a row shows it**: a move, a click and a
download's start.

`Scroll::moved(self, m, len, height) -> Scroll` applies a move, then
shows: `Up` and `Down` step one; `PageUp` and `PageDown` step
`max(1, height − 1)`, counted from the selected row and not from the window; `Home` is 0 and `End` is `len − 1`; every step
saturates at the ends, and with `len` 0 nothing moves. `End` selects the
last row there is now; rows that arrive later land below it, and the
selection stays where it is (there is no follow-the-tail mode).

Who calls them:

- `apply` calls `moved` for a `Move` key (row 30), `show` for a `Show`
  (row 30a) and for a download's start (D1), `scrolled` for the
  wheel (*The mouse § The wheel*), `scrolled_to` for `ScrolledTo`, and `select`
  for a click on a row, and stores the result;
  calls `follow` for both panes on a resize (row 25), for the results
  after rows arrive (row 13), and for the history after each snapshot
  refresh. It stores what `follow` returns, so the
  offset persists from one draw to the next.
- `render` calls `window` with the heights of the area it is drawing
  in, and draws `shown` items from `offset`, the selected one reversed
  while its pane has focus, then, when `more > 0`, "… and N more" (the
  history: "… and N older").
- What each event does to `keeps` follows from the rule, and is no rule of its
  own:

  | Event | The selected row on screen | The wheel left it off screen |
  | --- | --- | --- |
  | the wheel over the pane | `Window` if it leaves the window | `Selection` if it is back in the window |
  | a move | shows the row it lands on | the same, so `Selection` |
  | a key that acts on the row | acts, and follows | shows it, so `Selection` |
  | a click on a row, a download's start (the history) | shows the chosen row | the same |
  | Down in the pattern box or the limit control | Home, in the results | the same |
  | any other key, a focus change, the sheet opening or closing, a tick, a finish | nothing | nothing |
  | more rows of the same query, the count line's first appearance included | follows | the window stays |
  | another query's rows, a re-run's included; an emptied pattern | the top (new `Rows`) | the same |
  | a resize | follows | the window stays; `Selection` if a taller pane now shows the row |
  | a history refresh: a new entry, one moved to the top, a fold, the Marked entry coming or going, a recall's query | follows the entry to its new index | the window stays; `Selection` if the entry's new index is in it |
  | Enter on the Marked entry | the list, from the top | the same: a new `MarkedList` |
  | the marked list is left | the search's rows, with their own `Scroll` | the same |

- **Arriving rows keep the selection on its row.** Rows that keep their
  owner only grow at the end. `Rows::items` is private, and its only
  writers are the constructor and the append in row 13. So the selected
  index still names the same row. Row 13 follows the scroll after the
  append and stores the result, so the offset moves only when `follow`
  must move it. **Arriving rows keep a visible selected row visible, and on
  its line, except once.** That is when the count line first appears
  under a view that showed the last row: the window moves down one, so
  the selection stays above the count line. That shift is stored, so the
  next move starts from the window that is drawn. Otherwise only `more`
  grows.

**Pane heights.** `apply` needs the panes' heights for paging and
following, in items: `Viewport { results, history, count_line }`, which `Driver::new`
takes and a resize (row 25) updates. The mouse needs their places and widths.
All come from the terminal's size, which `Screen` stores. `render::layout(Rect,
LimitShown) -> Areas` is the one decider for the screen's geometry;
`render::draw` lays out with it, and `Screen` derives the heights and
the areas from it. `Screen::new` takes the initial
size (`tui::run` reads it from the terminal; tests pass the
`TestBackend`'s). Render still uses the
area it is given, so a size `Screen` has not seen yet draws a valid
window, and the next resize re-follows.

### The mouse

Dragging in the results or the history selects text inside that pane, and
releasing the button copies it. A click on a row selects the row and
focuses its pane. The wheel scrolls the pane under the pointer. Holding
Shift (Option in iTerm2) keeps the mouse for the terminal's own selection:
the terminal handles those events and sends the TUI none, so nothing here
has to allow for it.

The selection and the clipboard are the `tui-panel-select` crate's. The
TUI holds one `SelectablePanel` while text is selected, and gives it only
the lines on screen.

#### What is selectable

**A line of selectable text is one item: a match's key, or an entry's
glob.** The date, the size, an entry's second line and the "… and N more"
line are never selected or copied. A drag over several rows takes whole
lines between its ends, so with the full row in the text every key after
the first would come with its date and size, and what people paste is
keys. The date and size are still reachable with Shift+drag.

```text
render::shown(&QueryView, Pane, height) -> Vec<Shown>   one per item in the pane's window
Shown = { lead: String, text: String }                  lead: the mark, date and size columns; in the history empty, but for the Marked entry's words
```

`shown` is the one source of these lines, for drawing and for selecting,
so what is copied is what the row was drawn from. `height` is the pane's,
in items: `render` passes that of the area it draws in, `Screen` that of
the terminal's size. In `text` each control
character, and each grapheme that takes no column (a zero-width space, a
bidirectional override), is replaced with `�`. An S3 key may hold them, and
whoever writes to the bucket chooses it. ratatui leaves them out of the
drawing without a trace, so they would be copied unseen, and a newline
would run the first half of the key as a command when pasted into a shell.
The `�` shows that the key can't be copied exactly. The rule is
`line_view::graphemes`, which the text boxes show their text by too; width
is ratatui's own `CellWidth`, which the drawing uses. A joiner, a variation selector or a
tag character inside a grapheme that is drawn stays, since emoji are made
with them; a key can still hide one of those.

**A cut key never copies as a broken key by accident.** On 80 columns the
results have 7 columns left for the key, so most keys are cut. A cut
`text` ends in `…` in the pane's last column (or the one before it, when a
wide character didn't fit), and **the `…` stands for all
the characters it hides**: a selection that includes it includes them. So:

- a drag that reaches the `…`, or goes past it, copies the key to its end;
- whole lines between the two ends are copied whole, cut or not;
- a drag that stops before the `…` copies the part that is highlighted,
  such as a prefix.

**Columns and characters.** The crate counts one column per character, so
the TUI gives it character positions, never screen columns.
`select::runs(text, width) -> Vec<Run { first, last, columns, symbol }>`
splits a text into the units it is drawn as: one run per grapheme, by
`line_view::graphemes`, and, in a cut text, one last
run for the `…` and everything it hides. `symbol` is what is drawn for it. A run is selected whole or not at
all, so a wide character, a letter with a combining accent and the `…`
can't be split. Every run has at least one column. `runs` is used for the
drawing (which characters are shown, and the `…`) and for finding the run
under the pointer. The panel is
`WrapMode::Clip` over an area as wide as `u16::MAX`, one line per item, at
scroll 0. A drag gives it the first character of the earlier run and the
last character of the later one, so both ends are included in either
direction. Its `highlight_cells` then returns, per line, the range of
characters to highlight.

**The nearest line.** The pointer is taken to the nearest line of the pane
the drag began in, and then to the nearest run on it: above the first line
is the first line, below the last is the last, left of the text is its
first run and right of it its last. Both rows of a history entry stand for
its glob. So a drag that leaves the pane keeps extending inside it. A pane
does not scroll while a drag is held at its edge, and a selection is never
longer than what is on screen. A pane too narrow to show any of the key
gives nothing to select, and its rows can still be clicked.

**The highlight** toggles reverse video on the selected characters: they
are reversed on an ordinary row, and plain on the selected row, which is
already reversed. So it shows without colour, and in both cases. A frame
drawn at a size the driver hasn't been told of yet has no highlight: its
window can hold other lines.

#### The selection's states

```text
Selection = Pressed  { pane: Pane, line: usize, text: String, run: Option<Run>, at: Position }
          | Dragging { pane: Pane, from: (usize, Run), panel: SelectablePanel }
          | Copied   { pane: Pane, panel: SelectablePanel, notice: Notice }
Notice    = Sent { lines: usize } | Off
```

`Screen` holds an `Option<Selection>`; `None` is "nothing selected".
The type's insides are private to `tui::select`. `line` counts from the top
of the pane's window. Only `Dragging` and `Copied` hold a panel, so a press
can't highlight anything. `Selection::on_mouse` is the one decider for the
button events, called by `Screen::on_button`. `render::layout` of the
terminal's size says which control an event is on and how wide each pane is
(*Pane heights*).

**What the driver is told.** `Screen` reads the lines under the pointer and
changes the selection first, and then sends one input, since every input
refreshes the history, which can move its rows: `Press` for the left button
going down, wherever it was; `Click(Target)` for a click; `Wheel` for the
wheel over a pane; and `Other` for all else. A press on an answer is `Press(Answer)`.
A press on a control that takes
no drag sends its `Click` after the `Press`.

Events are the left button's unless the table says otherwise. "On a row"
means inside a pane's border on a line of an item: the mark, date and size
columns and an entry's second line count, and so does a row too narrow to
show any of its key, whose press has no run. "Elsewhere" is any cell not on
a row and not on a text box: borders but for Preview, the empty part of a pane, the
"… more" line, the status block but for Back. While the sheet is open every
cell is "under the open sheet", whatever it holds, and while a preview is, "under an open preview".

| Event | Where | `None` | `Pressed` | `Dragging` | `Copied` |
| --- | --- | --- | --- | --- | --- |
| press | on a row | `Pressed` there (M1) | as M1, replacing it (M2) | as M2 | as M2 |
| press | elsewhere | nothing (M3) | `None` (M4) | as M4 | as M4 |
| press | the pattern box, or the limit control while shown | focuses it (M16) | `None`, and focuses it (M16) | as M16 | as M16 |
| press | the Download button | does what Enter on it does (M18) | `None`, and as M18 | as M18 | as M18 |
| press | "◂ Back: Ctrl-O" in the status block's border | does what Ctrl-O does, and moves no focus (M21) | `None`, and as M21 | as M21 | as M21 |
| press | an answer's words on the status line, under the open sheet or preview too | answers (M22) | `None`, and as M22 | as M22 | as M22 |
| press | "Preview: p" in the results' border, while it is drawn | does what `p` does, and moves no focus (M23) | `None`, and as M23 | as M23 | as M23 |
| press | "Help: ?", or "Help: F1", in the pattern box's border, while it is drawn | opens the help, does nothing while that is open, and moves no focus (M28) | `None`, and as M28 | as M28 | as M28 |
| drag, same cell as the press | — | nothing (M5) | nothing (M6) | extends (M7) | nothing (M5) |
| drag, in the pane or out of it | any | nothing (M5) | `Dragging`, extended to the nearest run (M7), or `None` when the press had no run (M17) | extends (M7) | nothing (M5) |
| release, same cell as the press | — | nothing (M5) | **a click**: `None`, and the row is selected and its pane focused (M8); in the results' mark column, its mark also changes (M20) | as M9: a drag that came back is still a drag | nothing (M5) |
| release, in the pane or out of it | any | nothing (M5) | as a drag to there (M7, M17), then M9: a terminal that reports no drags still selects | extends to there, then `Copied` and `Flow::Copy` (M9), or `None` when the text is only spaces (M10) | nothing (M5) |
| wheel up or down | over a pane, border included | scrolls that pane's window; its selected row stays selected (M11) | scrolls; the lines moved, so `None`: the click is lost (M12) | as M12: nothing is copied | as M12 |
| wheel up or down | over a pane already at that end | nothing | unchanged (M13) | as M13 | as M13 |
| wheel up or down | not over a pane | nothing (M14) | unchanged | unchanged | unchanged |
| the right or middle button, pointer motion, a sideways wheel | any | nothing (M15) | unchanged | unchanged | unchanged |
| any | any but an answer, under the open sheet | nothing (M19) | unreachable | unreachable | unreachable |
| press | "Close: Esc", or "Stop: Esc" in its place, in an open preview's border | closes it, or stops what was asked for (M24) | unreachable | unreachable | unreachable |
| press | "List all", or "Download: d", in an open preview's border | reads on, or opens the sheet for the file (M27) | unreachable | unreachable | unreachable |
| wheel up or down | over an open preview | scrolls its text or list (M25) | unreachable | unreachable | unreachable |
| any other | any but an answer, under an open preview | nothing (M26) | unreachable | unreachable | unreachable |
| press | a tab, or "Close: Esc", in the open help's border | shows that tab; closes it (M29) | unreachable | unreachable | unreachable |
| wheel up or down | over the open help | scrolls it, where it is too low (M29) | unreachable | unreachable | unreachable |
| any other | any but an answer and Help, under the open help | nothing (M30) | unreachable | unreachable | unreachable |

Modifiers are ignored: a terminal that uses Shift for itself never sends
the event. No cell has a query effect but M18, whose `OpenSheet` can issue
the pattern (query rows 39 and 40), and M21 and M22, which can close the bucket (rows 27, 50 and 51).

| Rows | Test |
| --- | --- |
| M1, M2, M8 | `a_click_selects_the_row_and_focuses_its_pane`: in the results and the history, from every focus, on the key, the date column and an entry's second line, and in a pane too narrow to show a key. The press moves nothing and drops an old text selection; the release selects. The offset is unchanged, no query is issued, nothing is recalled, and a clicked entry stays selected when a newer one arrives above it. A drag that came back to its first cell copies instead |
| M20 | `a_click_in_the_mark_column_marks_the_row` (*Marking files*) |
| M8, M12 | `a_click_is_lost_when_its_row_moves`: between press and release, a new query's rows arrive, the count line's first appearance moves the window, or the wheel scrolls: no row is selected and the focus stays. Rows appended below, and a wheel at the end of the list, leave the click alone |
| M3, M4 | `a_press_elsewhere_drops_the_text_selection`, and moves no focus: on a border, the empty part of a pane, the count line and the status block |
| M5, M6 | `a_drag_or_release_without_a_press_does_nothing`: from `None` and after a copy, and a drag inside the pressed cell |
| M7, M9 | `a_drag_selects_and_the_release_copies_it`: forwards, backwards and over several rows, the highlight in the buffer and the text of `Flow::Copy`; and with no drag report between press and release. The focus and both panes' selected rows are unchanged |
| M7, M9 outside | `a_drag_out_of_the_pane_stays_in_it`: past each edge, over the other pane, released there |
| M10, M17 | `a_drag_over_no_text_copies_nothing`: a key of spaces, and a pane too narrow to show a key |
| M11, M14 | `the_wheel_scrolls_the_pane_under_the_pointer`: the focused pane and the other one, both directions and both ends, and over the pattern box, where nothing moves. The selected key and entry are the same after every turn. Mutation: `scrolled` clamps the selection into the window |
| M11, and what comes after it | `the_window_stays_where_the_wheel_left_it`, `a_key_shows_an_off_screen_row_before_it_acts` (*Tests*) |
| M12, M13 | `a_selection_lasts_while_its_lines_stay_put` |
| M15 | `other_mouse_events_change_nothing`, from each state |
| M18 | `a_click_on_the_button_opens_the_sheet`: from every focus and with text selected, at the button's corners and not one cell outside; with an empty pattern it focuses the pattern box; the release that follows does nothing; Esc leaves the focus on the button |
| M21 | `a_click_on_back_goes_back`: from every focus and with text selected; with a mark it asks, and a second click asks the same again. `back_is_always_shown`: each of its cells, and none beside it |
| M22 | `a_click_on_the_questions_words_answers_it`: each question, each cell of the words and none beside them, and under the sheet |
| M8, M20 | `a_click_on_a_row_that_is_gone_does_nothing`: a `RowRef` from before the query was replaced, the marked list shown again or the marks cleared; one of an entry that has moved still selects it. With the sheet open a click and the wheel do nothing |
| M19 | `the_open_sheet_ignores_the_mouse`: every event over the sheet, the history, the text boxes and the button, the wheel included. No focus, scroll, selected row, field or text selection changes, before or after Esc |
| M23, M24 | `a_click_previews_and_a_click_closes`: each of their cells and none beside it; with the row off screen it only shows the row, and from another focus Preview isn't there |
| M25, M26 | `an_open_preview_takes_the_wheel_and_nothing_else` |
| M27 | `a_click_on_an_offer_takes_it`: each cell of both, and none beside them. When a click is too early, `only_ctrl_r_and_a_late_click_read_on`; which file the sheet is of, `the_sheet_is_of_the_file_looked_at` |
| M28, M29, M30 | `a_click_opens_turns_and_closes_the_help`, `the_help_is_whole_at_80_by_24_and_scrolls_in_less`, and in the core `the_help_changes_nothing_behind_it` |
| M16 | `a_press_on_a_text_box_focuses_it`: the pattern box and the shown limit control, from every focus; the cursors and a half-typed limit are unchanged. With the control hidden, a press on the cells it would take focuses the pattern box, which covers them |

`mouse_table_is_exhaustive` enumerates `MouseEventKind` × where × state
through exhaustive `match`es and asserts that each cell has one of these
tests, as `query_table_is_exhaustive` does.

**A click on a row selects it and focuses its pane**, so Tab, Enter and
`r` then act on it. In the mark column it also marks or unmarks the row.
`Selection` knows nothing of that column: a click releases in the cell it
pressed, so `Screen` asks `render::in_mark_column(Pane, Rect,
Position)` once a click is known, and sends `Target::Mark` or `Target::Row`. It acts on the release, since the press
may start a drag, and a drag, which copies text, must leave the selected row
and the focus alone. **A control that takes no drag acts on the press**: the
pattern box and the limit control (M16), the Download button (M18), Back (M21), an answer (M22),
Preview (M23) and its Close (M24), Help and what is on its border (M28, M29).
Without M16 a click into the results could not be undone with the mouse. It
moves only the focus: the cursor stays where it was, and so does a
half-typed limit.

- **The row.** `Screen` turns the clicked line into a `RowRef` with
  `QueryView::row_ref`, and `QueryView::select_row` finds the row it names: a
  query's match by the query's id and its index, a marked file by its showing's
  id and its index, an entry by its id, or the Marked entry. One that names
  nothing now is ignored. `Scroll::select(self, index, len, height) -> Scroll`
  sets `selected` and follows; a clicked row is on screen, so the offset
  doesn't move. In the history the driver also stores the entry's `EntryId`, as a `Move` does (row 30). It does not
  recall.
- **The focus.** `input::handle_click(&mut StoredFocus, Click)` sets it.
  `Click<'a>` is `Pattern`, `Limit(&'a LimitBox)`, `Download(&'a LineBox)`,
  `Row(Pane)` or `Mark`, a click in the mark column. It returns a
  `KeyOutcome`: `Mark(Toggle)` for `Mark`, and `Nothing` for all others but
  `Download`, which holds the pattern box because an empty pattern has
  nothing to download. That one focuses the button and gives `OpenSheet`,
  or focuses the pattern box and gives `Nothing`. Enter on the button
  calls it too, so the two can't differ. `Driver::apply_outcome` acts on
  the outcome of a key and of a click alike.
  `Limit`'s reference comes from `QueryView::limit_box`, which gives none
  while the control is hidden, so a hidden control can't be named.

**When it is dropped.** A selection lasts exactly as long as its text is
drawn where it was. After every input, once the driver has refreshed the
history snapshot, `Screen::apply` calls `Selection::check(self, &[Shown]) ->
Option<Selection>` with the pane's lines as they are now. If each selected
line (for `Pressed`, the pressed one) still has the same text at the same
place in the window, the selection stays, and the panel takes the new
lines; otherwise it is dropped. A drag in progress then ends with nothing
copied, and a click is lost rather than landing on another row.

`check` doesn't see the pane's width, and a new width moves the `…`: a
selection's end could come to lie inside the run the `…` stands for, so
that the highlight and the copy differ. So **a resize to another size
drops the selection** itself (query row 25), whatever it shows.

| What happened | The selection |
| --- | --- |
| rows arrive below it, a tick, a finish | stays |
| the pane scrolls (the wheel, or a move) | dropped |
| the count line first appears and moves the window, or takes a selected line's row | dropped |
| a new query's rows replace the old ones; the pattern is emptied | dropped, unless the same keys are in the same places |
| a history entry is added above it, moves to the top or folds away | dropped |
| the terminal changes size | dropped |
| the download sheet opens | dropped: it opens by a key press or a press on the button (M18) |
| a preview opens | dropped: by a key press or a press on Preview (M23) |
| the help opens | dropped: by a key press or a press on Help (M28) |
| the person goes back, or is asked | dropped: by a key press or a press on Back (M21) or on an answer (M22) |

A **key press** also drops it (`Screen`, which tells the driver with
`Selected` that there was one; a release is no `Key` and drops nothing), whatever the key does, so the notice below goes and the key
hints are back. Ctrl-C quits as ever: the text was copied at the release.
`a_key_press_drops_the_selection` pins it.

**The open download sheet takes no mouse event** (M19). It covers the
results, so a click or a wheel there would act on rows that can't be seen,
and a click elsewhere would move the focus from under it. Nothing is
selected when it opens and nothing can be while it is open, so a button
still down when it opens or closes ends as M5.

The check costs one pass over the lines on screen, and only while the
button is down or something is selected.

#### The wheel

**The wheel moves the window and never the selection**: people select a path,
not a place on the screen. This holds in the results, the marked list and the
history.

`Scroll::scrolled(self, w: Wheel, len, height) -> Scroll` moves the
offset: `w` is `Up(n)` or `Down(n)`, the offset moves by `n` items and
stops at 0 and at the smallest offset that shows the last item. A pane that
grew can already be past that one; there `Down` moves nothing, since the
last item shows, and `Up` moves by `n`. `Scroll::scrolled_to(first, whole)`, for
an app's own list, sets the offset, to the last item at most. `selected` stays,
and `keeps` says whether it is still shown (*Results and history scrolling*). `n` is 3 rows: 3
matches, or 1 history entry of two rows.

The wheel doesn't write the history's `HistorySelected`. The refresh after
every input leaves the window alone because `keeps` is `Window`, so there is
nothing to store.

A key that acts on a row the wheel left behind shows it first (*Focus and keys*).

#### Copying

`Screen::apply` never touches the clipboard. It returns `Flow::Copy { text, mode }`,
and `tui::run` calls `tui::clipboard::copy(&text, mode)`, the one caller of
the crate's `copy_to_clipboard`. So a test that drives a `Screen` sees the
text and cannot reach a clipboard, and under `cfg(test)` `copy` also uses
`ClipboardMode::None`. clippy's `disallowed-methods` lists the crate's
functions that copy: `clipboard::copy_to_clipboard`,
`SelectablePanel::copy_selection`, and `handle_mouse` of `SelectablePanel`
and `MultiSelectPanel`, with one `expect`, in `copy`.

**It runs on the loop's thread, between one frame and the next.** OSC 52
is written to stdout, where ratatui writes too. A frame is flushed when
`draw` returns, so in this place the sequence can't land inside one;
from another thread it could. The cost is starting one short program. The
queries run on other threads and don't wait. **A clipboard program that
never reads its input blocks the TUI**, Ctrl-C included, when the text is
larger than the pipe holds (64 KiB on Linux), and it then has to be killed
from outside. The text is at most what is on screen, so that takes a stuck
program and very long keys, and is accepted. The crate starts a thread
that waits for the program to end; it is the crate's own.

**Which way it goes.** The crate uses the first of `xclip`, `xsel`,
`wl-copy`, `pbcopy` and `clip.exe` that fits the machine, starts and takes
the text, and OSC 52 otherwise. `clipboard::mode(&Env, text) ->
ClipboardMode` is the TUI's one decision on top. `Selection::on_mouse`
calls it at the release:

1. `TUI_PANEL_SELECT_CLIPBOARD`, the crate's own variable, when it holds a
   mode the crate knows.
2. `Osc52` when `SSH_CONNECTION` is set and neither `DISPLAY` nor
   `WAYLAND_DISPLAY` is. The clipboard programs of a remote Mac or Windows
   machine would start and fill *that* machine's clipboard. With X
   forwarding `DISPLAY` is set, and `xclip` reaches the person's own.
3. `Osc52` when the text is not ASCII and only `clip.exe` is left to take
   it: on Windows, or under WSL (`WSL_DISTRO_NAME` is set) with neither
   display variable set. `clip.exe` reads its input in the console's code
   page, so such a key would arrive garbled. Under WSL with a display but
   no `xclip`, `xsel` or `wl-copy`, the crate still falls through to
   `clip.exe` and garbles it.
4. `Auto` otherwise.

`Env` holds what these variables say and whether this is Windows. `main`
reads it once and gives it to `tui::run`, and `Env` is built from a lookup, so
`the_clipboard_mode_by_environment` is a table test that sets no variable.

**A program that starts and then fails is not noticed.** The crate counts
a copy as made once the program has taken its input, and ignores its exit
status. So `xclip` with a stale `DISPLAY`, common in a tmux session
reattached from another machine, fails with nothing copied and no OSC 52
sent. `TUI_PANEL_SELECT_CLIPBOARD=osc52` is the way out, and the README
says so.

| Where s3glob runs | What happens |
| --- | --- |
| a desktop with `xclip`, `xsel` or `wl-copy`, or a Mac | sent to the program, which keeps the text after s3glob exits |
| a Linux desktop with none of them | OSC 52: works if the terminal accepts it (GNOME Terminal does not) |
| over SSH without X forwarding | OSC 52, to the person's own terminal, on the same condition |
| in tmux, with a clipboard program | sent to the program; lost if `DISPLAY` is stale |
| in tmux without one, over SSH for example | the crate wraps OSC 52 for tmux to pass on, which tmux does only with `allow-passthrough on`; the default is off |
| SSH from inside a local tmux | the remote side sees no `TMUX` and sends plain OSC 52, which tmux takes only with `set-clipboard on`; the default, `external`, ignores it |
| Windows | `clip.exe`, or OSC 52 for a text that is not ASCII, which Windows Terminal accepts |

The README names the two tmux settings and the variable.

**What the person is told.** The crate doesn't report which way it went or
whether it worked, and no reply says whether a terminal accepted OSC 52,
so the TUI claims only that it sent the text. While the selection is
`Copied`, the status block's second line shows, in place of the key hints:

```text
sent 3 lines to the clipboard · not there? Shift+drag (iTerm2: Option+drag)
```

With the mode `None`, which only the variable can set, nothing is sent:
`Screen::apply` returns no `Flow::Copy`, the notice is `Off`, and the line reads:

```text
not copied: TUI_PANEL_SELECT_CLIPBOARD turns copying off
```

`select::copy_words(Notice)` words both, and they fit 80 columns. The
notice is part of the selection, so it goes with the highlight, by the
rules above, and needs no timer.

#### Capturing the mouse

`TerminalGuard::enter` turns capture on last, after the keyboard
protocol's query. It asks for **presses, releases, drags and the wheel**
(modes 1000 and 1002) with SGR coordinates (1006), and not for motion with
no button held (1003): the TUI has no use for it, and every movement of the
pointer would wake the loop, and over SSH cross the network. crossterm's
`EnableMouseCapture` includes 1003, so the TUI prints its own sequence,
`CAPTURE_BUTTONS`. On Windows, whose console has one mouse setting and no
such sequence, it uses `EnableMouseCapture`, and motion lands on M15.

`Held` gains `captured`, set before the sequence is written, as `pushed`
is. `restore_once` undoes it with crossterm's `DisableMouseCapture`, which
turns off every mouse mode on both, and does it **first, before raw mode**:
on Windows it restores the console mode saved when capture began, which is
the raw one, so in the other order the shell would be left in raw mode.
Quit, a stop signal, an error and a panic on the TUI's thread all go
through `restore_once`. A signal that kills the process at once does not
(*The terminal § Ending without a key*), as with raw mode and the keyboard
protocol.

`restore_once` writes to an `impl Write` it is given, stdout in
production, so `the_terminal_is_restored_in_order_and_once` can assert
that the mouse modes and bracketed paste go off, then the keyboard protocol, then the
alternate screen, and that a second call writes nothing.

While the mouse is captured, a middle click no longer pastes; Shift with
it does.

#### Why this shape

- **`SelectablePanel` over the lines on screen, not the whole result
  set.** Its content is one string, which would be rebuilt for each batch
  of a listing, and its scroll is a `u16`, less than a large result set
  has rows. With only the lines on screen neither matters, at the price
  that a selection can't outlive a scroll.
- **Not `selection`'s functions.** They need the same character positions
  and lines, and leave the selection for the TUI to hold. The panel holds
  it.
- **Not `SelectablePanel::handle_mouse`.** It copies inside the event
  handler, and takes screen columns as character positions, so on a key
  with wide characters it would copy other text than it highlights.
- **Not the crate's `TerminalGuard`.** It installs a panic hook of its
  own and captures all motion. `default-features = false` leaves it out,
  and the scrollbar with it.

**What the dependency adds.** Two more crates are compiled: the crate
itself and `base64` 0.22. It also depends on ratatui with ratatui's default
features, which turns them on for the TUI's ratatui as well. That compiles
`ratatui-macros` and, on Unix, `num_threads`, and lists ratatui's other
backends and what they need in `Cargo.lock`, though none is built. The
lockfile goes from 434 packages to 495, and a scan of it can report an
advisory in one that is never built. This is upstream's to avoid: with
`default-features = false, features = ["crossterm"]` on its ratatui, the
lockfile would have 435 packages and nothing else would be compiled. We
ship with the extra entries, and don't fork.
On Windows the crate's one Unix-only part, a `setsid` for the clipboard
program, is compiled out, and CI's Windows lint job checks that it builds.
The version is pinned to `=0.2.0`: the crate is young, and an upgrade
should be read before it is taken.

### The event loop

`tui::run(opens, clipboard, clock)` is async; the clock is the cache's, and
dates the status line's ages. It enters the terminal and goes round: the start
screen, an open bucket, and back (*Back from an open bucket*). For a bucket it
builds the `Screen`, and loops: draw, then `Screen::next_input`, then
`Screen::apply`, until `apply` says to quit or to go back. When `apply` returns
`Flow::Copy`, the loop sends the text to the clipboard before the next draw
(*The mouse § Copying*). `Screen::next_input` is a biased `tokio::select!` over
the first two of these and `Driver::next_input`, which polls the rest in this
order (`Driver::poll_input`):

1. `Stops`: a stop signal, or the terminal's input having ended (*The
   terminal § Ending without a key*);
2. the terminal, through `Reader`;
3. the deadline of an answer that waits, then the debounce's, each a `Timer`, only
   while it is set;
4. `finishing.next()`, only while it is non-empty, then the past queries, once,
   when the query log has been read (*History § History across runs*), then a
   preview's answer, only while one fetches (*Previewing a file*);
5. the progress clock, every 100 ms, only while a download is live
   (*Downloading § Progress*);
6. the current query's `next()`, only in `Running`;
7. a one-second tick, for the age's words and a stale cache size.

A stop comes first: it must not wait behind a stream of keys. The
terminal comes next so typing stays responsive under a stream of matches;
the deadline comes before query events so a long stream can't delay a
refinement. Every arm is cancel-safe, which a losing arm in a `select!`
must be: `Stops` keeps what it has not yielded in tokio's signal streams
and in the terminal; `Reader` keeps in its channel what nobody took; and a pending
`poll_input` leaves everything in the `Driver`, the timers too.
`QueryHandle::next` is made anew for each poll, and changes the handle's state
only after its channel's `recv` returns (its doc comment says so, since the
loop relies on it).

**The TUI spawns only its reader.** Every future it drives is polled by this one
loop on `main`'s `block_on` thread; the queries' tasks are the session's,
the downloads' are `download`'s pools', and a preview has one of `app::look`'s, all spawned through
`crate::spawn`. Nothing on the loop waits, apart from starting the
clipboard's program for a copy (*The mouse § Copying*).

**One `Reader` reads the terminal, from the start screen to the end.** It is
blocking work in a run of its own (`spawn::StoppableWork`): it looks for an
event for `LOOK_FOR` (100 ms) at a time, which a key ends at once, and sends
what it read to the loop.

- **It reads all that lies in the terminal.** crossterm's feature `use-dev-tty`
  has it wait with `poll(2)`, or `select(2)` on macOS, which report what is still
  there. Its default waits for an edge, and leaves what is over 1,024 bytes until
  more comes, a Ctrl-C behind a long paste too. A dependency of the TUI's own turns
  the feature on, on Unix, for the crossterm that ratatui uses.
  `a_long_paste_is_read_to_its_end`.
- **A look with no time finds nothing**, whatever crossterm has read already, so
  the last one before the end has `LAST_LOOK`.
- **It can be waited for.** `Reader::stop` returns once its thread has ended,
  with what was read and not taken. crossterm's own `EventStream` can't be: its
  thread is woken once, a wake that any other `event::poll` can take, and
  could then read what is meant for a program that the terminal is lent to.
  So nothing here uses it.
- **It stops only while the terminal is lent** (*The start screen §
  Connecting, and why it fails*), by `tui::stop_reading`, which has the order:
  wait for the reader, give the terminal back, then `Stops::drop_unread`. On
  Windows that one asks whether there is an event and then reads it. A reader
  that took it in between would leave the TUI's own thread to wait, and so none
  may run.
- **The loop's end drops it, before the terminal is restored**, and doesn't
  wait. From then on what is typed is the shell's, though the downloads, the searches and the
  query log may take up to `STOP_WAIT` to end. Only the look it is at goes on, for up
  to `LOOK_FOR`. It takes a line whose Enter comes within it, and no less: the
  terminal is in line mode again by then. A look that has the beginning of a key or a
  paste goes on until the rest has come, or the process has ended, and takes the lines
  typed until then. That is why nothing waits for it.
  `a_tui_that_is_slow_to_end_leaves_the_keys_to_the_shell` types while the log
  hangs.
- An error of the terminal's is the last thing it sends, and a panic of its
  thread reads as one.

**`FuturesUnordered` is on every platform.** `futures-util` moves from
`[target.'cfg(unix)'.dependencies]` to `[dependencies]`, since `tui` is
not unix-only. CI gains a `windows-latest` job that runs `cargo clippy
--all-targets -- -D warnings`, so a unix-only dependency used by
cross-platform code fails CI. A cross `cargo check` from Linux was not
used: it would need a Windows target and the C dependencies built for it.

Tests drive the same `Screen` with the event stream replaced by a
channel of `Event`s, `Stops` by a channel of `Stop`s and the terminal by
`TestBackend`.

### The pattern box

`LineView::new(bucket, text, cursor, width)`, in `tui::line_view`, is
**the one decider for what a text box shows**: the bucket's prefix, the
markers, the visible text and the cursor's column. The limit control's
number goes through it too, with no bucket. It is pure, and `render` only
draws it.

```text
┃s3://abcdefghijklm…/…5/20/K*/*_2358*.gz.tmp ┃    the bucket's end and the glob's start hidden
┃s3://abcdefghijklm…/2013/05/20/K*/*_2358*.g…┃    the glob's end hidden, the cursor at its start
```

- **The bucket gives way first.** `s3://bucket/` is whole when that leaves
  the glob 24 columns (`MIN_TEXT`; the cursor and the markers count).
  Otherwise its end is cut and it reads `s3://buck…/`, so the glob always
  has those 24. The status block's title has the whole name. In a box
  of 26 columns or fewer the prefix is `…/` alone and the glob has the
  rest; under 7 there is no prefix.
- **What is hidden is marked.** When the glob's start or end is out of
  view, a dim `…` takes a column on that side. So `2013/05/20/K*/x` can't
  read as `s3://bucket/05/20/K*/x`.
- **The view follows the cursor**: it starts at the first character with
  which the cursor still fits, and is worked out afresh from the cursor on
  each draw. At the end of the text the cursor takes a column of its own.
- **It counts what the terminal draws**: whole graphemes, split by
  ratatui's own `Span::styled_graphemes` and measured by its `CellWidth`,
  which gives some characters more columns than `unicode-width` does. So the cursor is
  on its character after wide, combining and joined ones, and a grapheme
  is shown whole or not at all. A control character, or one that takes no
  column, which ratatui would leave out, shows as `�`.
- The cursor is inside the box at every width. In a text area under 5
  columns, which may not hold a wide character between two markers, it may
  sit on a marker instead of on its character.

### The terminal

`tui::run` enters raw mode and the alternate screen, pushes the kitty
keyboard protocol's disambiguation flag where the terminal has it
(*Focus and keys § Line editing*), captures the mouse (*The mouse §
Capturing the mouse*), turns bracketed paste on (mode 2004), and restores all five on
every way out: on return, on a stop signal, on error (the guard's drop) and on a
panic.
The panic hook it installs chains onto `main`'s, so `PANICKED` is still
set, and it restores the terminal before the panic message prints. It
restores only for a panic on the TUI's own thread: a task's panic on a
runtime worker is caught and recorded by `crate::spawn`, and the TUI
keeps running.

**Bracketed paste** brings a paste as one `Event::Paste`, which is `Input::Paste`. A
program that the terminal is lent to has it off. A terminal that doesn't know the mode
ignores the sequence. On Windows it isn't asked for: crossterm makes no `Event::Paste`
there. crossterm collects a paste until its end has come, and what is typed before that
is part of it, a Ctrl-C too, so a terminal that never sends the end takes a signal to
stop. The first `ESC[201~` is the end, one within the text pasted too: what follows it is
keys (*The shared app core § A paste, and how long a text is*).

#### Ending without a key

The signals are the core's `stop::StopSignals`, which the GUI ends on too (*In the
GUI*). `tui::stop::Stops` adds the end of the terminal's input: it is a stream of
`Stop`s, the first input of the event loop. Any of them ends the loop with an error that names it (row 29a), so
the terminal is restored, the downloads are stopped, and `main` exits 1. On
Windows it never yields.

| What happens | When | Does |
| --- | --- | --- |
| the first SIGINT, SIGTERM or SIGHUP | the TUI holds the terminal | `Stop::Signal` |
| a SIGINT or SIGTERM, after any stop signal | any time | the default action: the process ends at once, and nothing is restored |
| a SIGHUP, after any stop signal | the TUI holds the terminal | nothing more |
| SIGINT or SIGTERM, the first | `TerminalGuard::enter` runs | kept, and yielded once the loop starts |
| SIGHUP | `TerminalGuard::enter` runs, the first time or after the terminal was lent | the default action; one that came before the second is found first, and ends the TUI |
| `END_WITHIN` (4 s) after the first stop signal | the process is still there | SIGALRM's default action: the process ends, and nothing more is restored or removed |
| the terminal's input ended | the loop runs | `Stop::InputEnded`, within a second |
| the first stop signal | the loop has ended for good, and `Driver::close` waits | nothing: the process ends by itself within `STOP_WAIT` |
| the first stop signal, or the terminal's input ended | the TUI goes back, and `Driver::close` waits | as while the loop runs: the app ends in place of going back (B9) |

- **A second signal is for a TUI that is blocked**: on a stopped terminal,
  or a clipboard program that never reads. It ends that one at once, where
  the first signal's clock takes `END_WITHIN`. `signal-hook`'s `register_conditional_default` decides it in
  the signal handler, so no thread of the TUI has to run. It is registered
  before the flag it reads is, because a signal's actions run in that order.
- **The first stop signal bounds what follows it.** Its handler calls
  `alarm(2)`, and a later signal doesn't restart that clock, so
  a TUI whose thread never gets to act on the signal still ends, also when its
  terminal has closed and nobody is left to send a second signal. A clean exit is over in `STOP_WAIT` once the terminal has taken
  the restore's output. A process started with SIGALRM ignored or blocked
  has no such clock.
- **A second SIGHUP doesn't count.** When a terminal closes, the shell and
  the kernel each send one, so counting it would cut short the removal of
  the temporary files each time. A closed terminal blocks no write.
- **SIGHUP keeps its default while the terminal is entered.** crossterm's
  keyboard query reads a terminal that has closed again and again, on a whole core,
  for the two seconds that it waits for an answer, and nothing acts on a SIGHUP
  that was kept meanwhile. A closed
  terminal needs no restoring; one that lives, sent a SIGHUP by hand in
  that moment, is left as it is.
- **The end of the input is polled for**, since crossterm doesn't
  report it: it reads the ended input again and again, on a whole core.
  `Stops` asks `poll(2)` whether the descriptor crossterm reads (stdin if it
  is a terminal, else `/dev/tty`) has hung up, asking for `POLLHUP` by
  name because macOS reports it only then, each time the loop polls it
  and at least once a second. It reads nothing, which would take keys. An input
  that ends during `enter` holds the TUI for as long as the query waits; if it was
  the controlling terminal's, the SIGHUP ends the process at once.
- **After a terminal closes every write fails**, so `give_back` shows the
  cursor itself and forgets a ratatui `Terminal` that couldn't: its drop
  reports the failure with `eprintln!`, which panics when stderr is that
  terminal.
- Nothing on the way out takes crossterm's reader lock, which its reading
  thread holds.

#### Output from other threads

**Other threads' output is held while the TUI is up.** `crate::stderr_capture`
holds a bounded buffer of the last `CAPTURE_LINES` lines:

- `setup_logging` writes through `stderr_capture::Writer`, which sends a
  line to stderr normally and into the buffer while a capture is active,
  so a session's `warn!` from a runtime worker can't draw over the TUI;
- `main`'s panic hook still sets `PANICKED`, and, while a capture is
  active, puts the panic's thread name and `PanicHookInfo` into the buffer
  instead of printing it. It formats the message before it takes the
  buffer's lock, so a panic inside a `Display` can't happen with the lock
  held;
- the crate's own stderr writers go through it. `Progress::print` (the
  notices of throttling and of a silent server from `Retrier`, through `progress::get().error`, and
  `progressln!`) writes through `stderr_capture`'s writer. For `tui`,
  `main` initialises `progress` hidden, so `find_prefixes`'s indicatif
  spinner, which every query makes, is `ProgressBar::hidden()` and draws
  nothing, and `progressln!` prints nothing, so quitting doesn't leave a
  line in the shell for each query;
- `TerminalGuard::enter` starts the capture, and restoring the terminal
  ends it and writes the buffer to stderr, oldest first, after a line
  saying how many older lines were dropped if any were. On a panic of the
  TUI's thread the restore runs first, so the held lines and then that
  panic's message reach the normal screen in order.

**No other writer is allowed.** clippy's `disallowed-macros` lists
`std::eprintln`, `std::eprint`, `std::println` and `std::print`, and
`dbg_macro` is denied. Every line of text the crate writes to stderr goes
through `stderr_capture`; progress bars draw directly and are hidden
under `tui`. Its `write_line` marks each control character with `�`, since a line can
quote what others chose: a bucket's name out of the query log, or a server's words. `setup_logging`'s report of a bad logging directive and `message_err!`
use its `write_line`. The CLI writes its results with `writeln!` on a
locked stdout, so no production code needs an exception. The prints left
in test diagnostics (rstest's `#[trace]`, debug prints in
`glob_matcher`'s, `cache`'s and the integration tests) are parked, each
with `#[expect(clippy::disallowed_macros, reason = "untriaged: ...")]`. An
`expect` that stops firing is itself an error, so the list can only
shrink, and a new raw print fails the lint. `stderr_capture` writes to
stderr through `std::io::Write`, not the macros. The capture is
process-global; its tests rely on nextest's one process per test.

### Invariants

| Invariant | Enforced by |
| --- | --- |
| Only the current query's events reach the rows and the phase | type: only `Phase::Running` holds a `QueryHandle` whose `next()` the loop polls; issuing moves the old handle into a `finish()` future, which drops its events. `a_refining_key_cancels_the_running_query_and_issues_the_next` parks the old query mid-listing and asserts no row of it appears after the refinement |
| A parse error never changes the rows | `apply`'s `InvalidGlob` arm writes no rows; `a_parse_error_shows_in_the_status_line_and_keeps_the_results` |
| The deadline is the last edit plus `DEBOUNCE`, and issuing clears it | `apply` is its only writer; `an_edit_arms_the_debounce_and_the_next_edit_resets_it` on a paused clock: no request at the old deadline, one at the new |
| Every issued query is finished, or cancelled when the bucket is closed | a handle leaves `Phase::Running` only into `finishing`, and the driver owns both; `Session::cancel_all` in `Driver::close`; `going_back_leaves_nothing_running` |
| The age shown is the age of the rows shown | `status::line` reads `Age` from `Rows` only |
| Every field the history pane shows comes from the session | type: `HistoryEntry`'s fields are private to `session::history` and it has no non-test constructor (`for_test` is under `test-support`), so production TUI code can only hold what `Session::history()` returned; the driver hands past queries to the session and keeps none. `the_history_lists_queries_newest_first_and_enter_recalls_one` asserts the pane's entries against `Session::history()` |
| An entry shows its latest run: a superseded run's matches, end or drop never change it | the `RunId` check in each of `Recorder::add`, `end` and `Drop`, the only mutators after `begin` (`session::history`'s privacy); `a_superseded_run_never_overwrites_the_newer_one` re-issues a parked glob, grows the keyspace, then lets the old run add and complete, fail, be cancelled or be dropped after the new one completes |
| The history equals a from-scratch model of the runs the session was asked for | `prop_session_matches_uncached` compares `Session::history()` with its model after every step (*Tests*); `oracle_catches_a_stale_run_overwriting_the_newer_one` shows it red with the `RunId` check off |
| For the current query, its entry's `matches` equals the driver's `Progress.matched.total()` | the two count the same `next()` returns; `the_history_lists_queries_newest_first_and_enter_recalls_one` asserts the equality after each step while a query runs |
| Locks are taken `queries` before `history`, never the reverse | `History::begin`'s contract: it is called with the session's `queries` lock held, and takes `history` itself (its docblock says so). The recorder, `keep_entry` and `history()` take only `history`, and `session::history` cannot name `queries`, so nothing there can take the locks in the other order |
| A `RunState` other than `Listing` and `Past` comes only from `RunState::of` | H5 and H6 both call it; `RunState`'s variants are built nowhere else in non-test code (by review: an enum's variants can't be made private; the test-only `HistoryEntry::for_test` takes one; `run_state_of_every_outcome` pins the mapping) |
| An invalid glob never reaches the history | type: `RunState::of` takes `RunOutcome`, which has no invalid-glob variant, and a query rejected at the start carries no recorder; `an_invalid_glob_leaves_the_history_alone` |
| `EntryId`s are never reused, and an entry's id is stable across its runs | the history's counter, taken under its lock; H2 keeps the id. `the_history_records_runs_newest_first_and_a_rerun_moves_to_the_top` |
| Shift-Tab visits every control, and `prev` undoes `next`; Tab follows `next` everywhere but the results, where it picks | exhaustive `match`es in `next` and `prev`; `focus_cycle_visits_every_control_and_shift_tab_reverses_it` over `Focus::ALL`, whose completeness its own exhaustive `match` checks; `key_table_is_exhaustive` pins Tab's row per focus |
| A picked match's pattern matches exactly that key (a key ending in the delimiter: exactly its children one level down) | `glob_matcher::pattern_for_match` is the only producer of picked text, and `escape_literal` escapes every member of `GLOB_CHARS`; `pattern_for_match_matches_exactly_its_key` over generated keys that each hold a glob character, against near keys, for both `cross_delim` values and for delimiters that are glob characters; `tab_in_the_results_runs_the_match_and_drills_down` through the real engine |
| Every text box is a `LineBox`: keys change it only through `LineBox::apply`, so every box has the same keys, a paste and an app's own box only through `LineBox::act`, and the core puts another text in only through `LineBox::replace`, which keeps the kill buffer | `LineBox`'s `Input` is private to `line_edit`; clippy `disallowed-methods` on `tui-input`'s `Input::handle`, `Input::new`, `Input::with_value`, `Input::with_cursor`, `Input::reset` and `Input::value_and_reset`, with `expect`s only inside `line_edit`; `line_editing_keys_do_what_they_say` |
| An edit changes the pattern's text only if `apply` or `act` says `Changed` or `Killed`, and only those arm the debounce; Tab and Enter in the results and Enter and `r` in the history change it through `replace` (rows 31, 33, 35, 36), as `d` in the history does (row 41) | `LineBox::apply` compares the text before and after; `the_kill_buffer_is_the_librarys_and_replace_keeps_it` includes `C-k` at the end of the text, which `tui-input` reports as a change |
| The keyboard protocol the TUI pushes is popped on every way out | `TerminalGuard` records the push and `restore_once` pops it, on return, on drop and in the panic hook; the protocol's per-screen stack drops it with the alternate screen anyway. `a_signal_ends_the_tui_and_restores_the_terminal` |
| Once the TUI holds the terminal, the first stop signal, and the end of the terminal's input, end it as an error does, unless its thread is blocked: the terminal restored, the downloads stopped, exit 1 | `Stops`, first in `next_input`'s select, and row 29a; the tests in `tests/tui_pty.rs`, `a_stop_during_a_download_leaves_no_partial_file` |
| A TUI whose thread is blocked ends within `END_WITHIN` of the first stop signal, and at once on a second SIGINT or SIGTERM | both are decided in the signal handler; `one_signal_ends_a_blocked_tui_in_time`, `a_second_signal_ends_a_tui_that_is_blocked` |
| In a pane with height, the selection is inside the window unless the wheel left it outside, and "… N more" counts only items below the window | type: `Scroll`'s `keeps` is private to `app::scroll`, where every function that returns a `Scroll` sets it from whether the selection is shown, and `follow` keeps a shown one shown; `scroll_follow_matches_the_brute_force_window`, a property test of all of them against an oracle that tries every offset and has no `keeps` |
| The wheel never changes what is selected | `scrolled` returns the `selected` it was given, clamped to the list, and `QueryView::wheel` writes nothing else; the same property, and `the_wheel_scrolls_the_pane_under_the_pointer` |
| A window the wheel moved stays until the wheel, a key that moves the selection or acts on it, a click on a row, a download's start (the history) or other rows move it, the list shrinks past it, the pane has no height, or the selected row comes back into the window, after which it is followed | `follow` under `Keeps::Window`; `the_window_stays_where_the_wheel_left_it` |
| No key acts on a selected row that is off screen, but for Enter on the sheet's "selected row", whose key the sheet shows | `KeyOutcome::needs_row`, an exhaustive `match` that `handle_key` asks last, for every outcome; `key_table_is_exhaustive` over `OffScreen` in both panes, `a_key_shows_an_off_screen_row_before_it_acts` |
| Arriving rows keep a visible selected row visible, and on its line, except once: when the count line first appears under a view that showed the last row, the window moves down one so the selection stays above it | `Rows::items` is private and only appended to while its owner is unchanged; row 13 follows the scroll after the append and stores it, so a move starts from the drawn window. `arriving_rows_keep_the_selected_row_in_place` checks both: a mid-list selection keeps its line exactly, and the bottom case shifts by exactly one with the selection still visible, then Up moves the highlight one line with the content unchanged |
| Only Space, a click in the mark column and a confirmed clear remove a mark while the bucket is open | `Marks`' fields are private to `app::marks`, and `QueryView::mark` and E1 are the only callers that remove; `a_mark_outlives_its_search`, `a_marked_download_lives_on_the_marked_entry` |
| Only an object can be marked | type: `Marks::add` takes the `&S3Object` that `marks::can_mark` returns; `mark_table_is_exhaustive` |
| The marks' count, size, lead and common directory are those of the marked files | `prop_marks_match_a_from_scratch_count` |
| All the files of one download lose the same prefix, and each starts with it | `Settings` holds one `strip`; `LiteralLead::shared_with` only shortens; `prop_shared_with_is_a_lead_of_both`, `marked_files_from_two_searches_keep_apart` |
| Marks are cleared only by Esc twice with nothing between, or Esc and a click on Yes, the first Esc having nothing else to take away, or lost with the bucket, when `y` or a click on Yes answers the question that names them | type: `asked` holds one `Question`, taken out by every key press and by every press that is not on an answer; `esc_table_is_exhaustive`, `no_typed_text_clears_the_marks_or_takes_old_ones` |
| Marks made only for other globs are never what the sheet of a search opens on | `sheet::offer`; `the_sheet_offers_what_the_person_is_working_on` |
| Copied text never holds the marker or the Marked entry's words | type: they are in `Shown::lead`, and the panel is given `Shown::text`; `a_click_in_the_mark_column_marks_the_row` |
| A new query's rows start at the top | the results' `Scroll` lives in `Rows`, and new `Rows` start at `Scroll::TOP`; `a_new_query_resets_the_selection_to_the_top` |
| A hidden limit control never has focus and can't raise anything | `Focus::next` and `prev` skip it by `LimitShown`; type: a `StoredFocus` can be read only through `get(LimitShown)`, which reads `Limit` as `Pattern` when hidden, and `handle_key`'s `Raise` needs the `&mut LimitBox` that only `QueryView::limit_box_mut` gives. `focus_cycle_visits_every_control_and_shift_tab_reverses_it` runs both ways; `a_stored_limit_focus_without_its_box_is_the_pattern_box`; `the_limit_control_shows_only_for_the_stopped_query_in_the_box` |
| Tab, Enter from the pattern box never raises the limit, whenever the control appears | `Focus::next(Pattern)` is `Download` for both `LimitShown` values, and appearing never moves focus; `tab_enter_from_the_pattern_never_raises` |
| The limit control's box is the current query's | type: it is inside `Phase`, so it goes when the phase is replaced |
| The TUI's limit never goes down, and the control's limit in force is the driver's | type: `KeyOutcome::Raise`'s number comes only from `LimitBox::raised`, which is above the hit limit; row 33a is the only writer of `max_prefixes`, and it issues, which replaces the phase and the box in it. `a_raised_limit_holds_for_later_queries` |
| A raised re-run requests no page the stopped run received, and its results equal a fresh uncached run's | the cache's questions carry no limit, so the re-run asks the same ones; `a_raised_limit_requests_only_what_the_stopped_run_did_not_receive`, one case per stop site |
| Only `app::input` moves focus | type: `StoredFocus::set` is private to it (assigning a new `StoredFocus` would get round it, and nothing does), and its callers are `handle_key` (with its helper `type_into_pattern`), `handle_sheet_key` and `handle_click`, whose `Click` can't name a hidden limit control; `Recall`'s move to the pattern is `handle_key`'s row, not the driver's |
| A drag moves neither the focus nor a selected row, and a click lands only on the row that was pressed | only M8 selects a row, from `Pressed`, which `Selection::check` drops when its line changes; and type: `Target::Row` and `Mark` hold a `RowRef`, whose insides are private to `app::driver`. `a_drag_selects_and_the_release_copies_it`, `a_click_is_lost_when_its_row_moves`, `a_click_on_a_row_that_is_gone_does_nothing` |
| A text box marks everything it hides, and its cursor is inside it and on its character, unless the box is too narrow for that (*The pattern box*) | `LineView::new` decides both; `prop_a_line_view_marks_what_it_hides_and_holds_the_cursor`, over bucket names, texts, cursors and widths, drawn into a ratatui buffer |
| No TUI download writes outside its destination | it runs on `dl`'s downloader, whose paths come only from `download::local_path` (*Downloads*) |
| Ending the TUI removes the temporary files of the downloads it stops, unless their tasks outlast `STOP_WAIT` | dropping a download removes its own (*Downloads*), and `tui::run` waits for the drops on every return, errors and stops included; a second SIGINT or SIGTERM, or the first stop signal's clock, skips the wait. `quitting_stops_downloads_and_leaves_no_partial_file`, `a_stop_during_a_download_leaves_no_partial_file`, `an_input_or_draw_error_stops_downloads_and_leaves_no_partial_file`, `a_disk_that_hangs_blocks_neither_the_timers_nor_the_stop` |
| What starts is what the sheet showed | type: `StartRequest` is built only by `Plan::take`, from the one decider the sheet draws; `what_starts_is_what_the_sheet_showed` |
| "Saved all" is said only when the listing completed and every matched object was queued; the prefixes left out are counted beside it. Of several downloads shown as one, each has to be so, and a file that two of them saved counts twice | only `SetOf::Whole` is worded so, and `of_rows` and `of_outcome` give it only for a completed listing; a growing set that stops for another reason gets another `SetOf` (D6, D7, D15). `every_download_has_words`, `an_incomplete_listing_never_reports_all`, `a_new_glob_ends_the_later_matches_and_the_result_says_so` |
| Only a download asked for with later matches gets any, and only from the query it started on | type: only `Feed::Growing` holds a queue. Convention: `issue` and `clear` replace the phase only through `Driver::retire_current`, which fixes every growing feed; D15's test, with one case per way of replacing the query, catches a way that doesn't. `matches_so_far_are_the_matches_at_enter`, `a_new_glob_ends_the_later_matches_and_the_result_says_so` |
| No query, re-run or fold cancels or hides a download; replacing the query only ends its later matches | it has its own `RunControl`; the TUI finds its entry by glob, and a kept entry never folds; `a_new_query_leaves_the_download_running`, `an_entry_with_a_download_survives_a_rerun_that_matches_nothing` |
| A typed string of printable characters, then Enter, starts a download only when every character is a command where it lands and the last is `d` (text typed into To aside; so does a paste from a terminal that sends it as keys, *Downloading § Keys in the sheet*) | on the button and on every sheet field but To, a printable key that is not a command goes to the pattern box; `only_the_listed_strings_start_a_download` |
| The sheet's count and preview are of what it would download: the current query's, or the marks | keys go to the sheet and the deadline is clear while it is open, so nothing issues; `sheet::plan` reads the rows only when the current query owns them; `opening_the_sheet_issues_the_pattern_in_the_box` |
| While the sheet or a preview is open no text is selected, and the mouse does nothing outside it but on a question's answers | each way to open one is a key press or a press on its button, and both drop the selection; `App::takes_mouse` is asked by `Screen::on_mouse` before `Selection::on_mouse`, and only `Screen::answer_at` and a preview's own cells before it, and by `Driver::apply` for `Press`, `Click` and `Wheel`. `the_open_sheet_ignores_the_mouse`, `an_open_preview_takes_the_wheel_and_nothing_else`, `a_click_on_a_row_that_is_gone_does_nothing` |
| Text from a key, in the sheet or a download's words, shows every character | the sheet's boxes, keys and paths go through `LineView`, the words through `Fit::symbols`, which is `line_view::graphemes`; `keys_in_the_sheet_and_the_words_are_marked` |
| A key acts once | `keys::key` makes no `Key` of a release or a repeat; `a_press_is_its_key_and_a_release_or_a_repeat_is_none`; `other_terminal_events_change_nothing` sends a release |
| Mouse capture is undone on every way out | `TerminalGuard` records it before it asks, and `restore_once` undoes it, first; `the_terminal_is_restored_in_order_and_once`, `a_signal_ends_the_tui_and_restores_the_terminal` |
| A selection's highlight is over the text it copies | `Selection::check` after every input drops one whose lines changed, and a new terminal size drops any; drawing and copying read the same `render::shown`; `a_selection_lasts_while_its_lines_stay_put` compares, after each step, the highlighted cells of the buffer with the panel's text |
| Every copied grapheme is drawn, in at least one column | `render::shown` replaces the ones that would not be; `runs_cover_the_text_and_fit_the_width` |
| A selection never splits a drawn character, and one that includes the `…` includes the rest of the key | `select::runs` is the only source of a selection's ends; `a_cut_key_is_copied_to_its_end`, `runs_cover_the_text_and_fit_the_width` |
| Nothing but `tui::clipboard::copy` reaches the clipboard, and no test does | clippy `disallowed-methods` on the crate's functions that copy; `apply` returns the text; `ClipboardMode::None` under `cfg(test)` |
| `tui` spawns no task or thread itself; a download's tasks are `download`'s, and a copy's program and the thread that waits for it are `tui-panel-select`'s | the spawn lint, with no exception in `tui` |
| Nothing the crate writes to stderr reaches the terminal while the TUI is up: no log line, no panic message, no progress output | `stderr_capture`'s active flag, read by its writer and by `main`'s panic hook; `Progress::print` writes through it and `progress` is hidden for `tui`; clippy `disallowed-macros` on `std::eprintln`, `std::eprint`, `std::println` and `std::print`, with the untriaged `expect`s above. `held_output_is_written_after_the_capture_ends` writes a log line and reports a panic during a capture, and asserts nothing reached the sink until the capture ended, then both in order. `a_throttle_during_a_capture_writes_nothing_to_the_sink` drives `Retrier` through a throttled request (as `retry`'s own throttle tests do) with `progress` hidden and a capture active, and asserts the sink is empty until the capture ends, which then replays the notice |

### Deciders

| Rule | Decider | Consumers |
| --- | --- | --- |
| What a key does, and where focus goes | `input::handle_key`, returning `KeyOutcome`; `Focus::next` and `Focus::prev` for the order | `Driver::apply` |
| Which terminal event is which key, and that a release or a repeat is none | `keys::key` | `Screen::apply` |
| Which key is which line edit, and whether it changed the text | `line_edit::request` (`EDITS`, then the character the key types), run by `LineBox::apply` | `handle_key` for the pattern box; `LimitBox::apply`; `sheet::handle_key` for To |
| What a text box shows: prefix, markers, text and cursor column | `LineView::new` | `render`, for the pattern box, the limit control and To |
| Another whole text in a box that is there | `LineBox::replace` | `Driver::apply` (rows 31, 33, 35, 36, 41); `sheet::handle_key`, for the text To opened with, in a terminal |
| A new box's first text | `LineBox::new`, and `selected` for To in a window | `Driver::new` (row 38); `LimitBox::new`; `Sheet::open` |
| Which cells go back | `render::layout`, as `Areas::back` | `render::draw`; `Screen`, for a click's `Target` |
| Whether the limit control is shown | `QueryView::issued_is` with the phase's box, asked through `limit_box` and `limit_box_mut` | `render` and its `layout` (through `App::limit_box`), `handle_key` |
| Where a click moves the focus, and what the Download button does | `input::handle_click` | `Driver::apply`; `handle_key`, for Enter on the button |
| Which control has focus | `StoredFocus::get` | `handle_key`; `render`, through `App::has_keys` |
| Which text is a limit, and why not | `LimitBox::raised`, returning `NotALimit`; worded by `status::limit_words` | `handle_key`'s Enter, the control's border |
| The limit the control offers | `limit::suggested` | `LimitBox::new` |
| What a key does in the sheet | `sheet::handle_key`, called by `input::handle_sheet_key` | `Driver::apply` |
| What a download would take, and why it can't start | `sheet::plan`, worded by `sheet::refusal_words` | the sheet's drawing, Enter in it (whose `StartRequest` D1 runs), and its hints |
| Whether a row can be marked, and why not | `marks::can_mark`, worded by `status::refused_words` | `QueryView::mark`, for every key and click that marks |
| What marking does | `QueryView::mark` | `Driver::apply` (row 45) |
| What Esc in the results does | `QueryView::esc_does` | `Driver::apply` (row 47) |
| Whether the history has the Marked entry | `QueryView::marked_entry` | the history's drawing, its scroll and its selection |
| Whether a sheet is about the marks, and what it opens on | `sheet::offer` | `Driver::apply`, for every way to open it |
| What an open sheet offers | `sheet::choices` | What's Left and Right; What's drawing; `sheet::hints` |
| Which cells are the mark column | `render::in_mark_column` | `Screen`, for a click's `Target` |
| Which row a `RowRef` names, if any | `QueryView::row_ref`, which makes them, and `find`, which compares with it | `Driver::apply`, for a click |
| Whether the mouse does anything | `App::takes_mouse` | `Driver::apply`; `Screen::on_mouse`, before it starts a selection |
| Which part of the matches a download covers | `PlannedSet::of` for the marked files and the selected row, `SetOf::of_rows` at the start, `SetOf::of_outcome` when a growing one's query ends, and D6, D7 and D15 | `status::history_state`, `status::line` |
| Which directory the To box names | `sheet::destination` | `sheet::plan` |
| What the sheet says of that directory | `Sheet::directory` | both apps, through `status::last_lines` |
| How a download ended | `DownloadOutcome::of` | D7 |
| What an entry shows of its downloads | `downloads::of_entry` | `status::history_state`, `status::line`, `input::hints`, `x` |
| What the status line says of the downloads while it is about something else | `downloads::news`, worded by `status::words` | `status::line` |
| Which entry's downloads the status line is about | `App::followed` | `status::line`; `Driver::apply`, for D16 |
| Which of the history's entries the person is at | `App::at_entry` | `App::followed`; `Driver::apply`, for D17 |
| Whether an ended download is untold, shown or told | `downloads::hear` | `of_entry`, `news` |
| Whether a download lacks a file it was to save | `DownloadEnd::failed` | `downloads::news`; the tone of the status line and of an entry |
| Which keys a focus's hints name | `input::hints` | `render`; checked by `key_table_is_exhaustive` |
| The pattern text a match is picked as | `glob_matcher::pattern_for_match`, escaping through `glob_matcher::escape_literal` | `Driver::apply` (rows 35 and 36) |
| Whether the terminal's keyboard protocol is pushed | `TerminalGuard::enter`, from `supports_keyboard_enhancement` | `restore_once` |
| Whether the TUI must end without a key saying so, and why | `Stops`, worded by `Stop`'s `Display` | `Screen::next_input` |
| What any input does to the query state, rows, scrolls, history snapshot and deadline | `Driver::apply` | the event loop in `tui::run`, and the tests |
| What the history holds, and which run an entry shows | `session::history`: `History::begin` and the `Recorder`'s `add`, `end` and `Drop`, `History::keep` and `History::adopt` (H1–H8, H11, H12), read through `Session::history` | the TUI's history pane; task 009's `list_history` |
| Which entries the history removes | `History::fold`, through the private `Entry::settled` and `Entry::empty` (H9) | `Recorder::end` and the `Recorder`'s `Drop`, after each run's end |
| Whether a run is incomplete | `RunState::of(&RunOutcome)` | `Recorder::end` (H5) and the `Recorder`'s `Drop` (H6); the TUI's wording through `status::history_state` |
| An entry's words, and task 007's slot | `status::history_state` | `render` |
| The visible window of a list, and what "… N more" counts | `Scroll::follow`, read through `Scroll::window`; `Scroll::moved` for a move, `Scroll::show` for a chosen row | `Driver::apply` (moves, resizes, history refreshes) and `render` (both panes) |
| Where the wheel leaves a pane's window | `Scroll::scrolled` | `Driver::apply` |
| Whether a pane's selected row is off screen | `Scroll`'s `keeps`, read through `Scroll::off_screen` | `QueryView::panes`, for `handle_key` and the hints |
| Which keys act on the selected row, and so need it on screen | `KeyOutcome::needs_row` | `handle_key` |
| The row a click selects | `Scroll::select`, for the row its `RowRef` names | `Driver::apply` |
| What a button event does to the text selection | `Selection::on_mouse` | `Screen::on_button` |
| Whether a selection still stands | `Selection::check` | `Screen::apply`, after every input |
| How a character that would not be drawn is shown | `line_view::graphemes` | `render::shown`, `select::runs`, `LineView`; `line_view::Columns`, for a download's words |
| What a line gives up to fit | `status::fitted`, and `live_words` for an entry's, over the app's `Fit` | `status::words`, `history_state` and `marked_state` |
| Which text of a pane can be selected, and how it is drawn | `render::shown`, split by `select::runs` | `render::draw`, `Selection` |
| How a copy reaches the clipboard, and whether it is sent at all | `clipboard::mode`; worded by `select::copy_words` | `Selection::on_mouse`; `tui::run` hands the mode to `clipboard::copy` |
| The screen's geometry, the panes' heights and which pane a cell is in | `render::layout` | `render::draw`, and `Screen` for the mouse and the `Viewport` it sends |
| A listing's `Age` at a given time | `status::age` | `status::line` (the rows) and `status::history_state` (each entry) |
| Whether a glob is valid | the session (`Session::query_glob`, through `GlobOptions::matcher`) | the TUI, which renders its `InvalidGlob` |
| What the status line says | `status::line`, worded by `status::words` | `render` |
| The results pane's title | `status::results_title` | `render` |
| What the results say when they have no rows | `status::instead_of_rows` | both apps |
| Whether words are a question or an alert | the `Tone` in `Said`, and `status::entry_tone` | the GUI's colours |
| How a match is shown as text columns | `match_columns` | `ls`'s text output and `render` |
| How old a listing is at a given time | `ListedAt::age_at` | `status::age` |
| The cache's size | `Records::stats` (`stored_bytes`) | the TUI's status line, the daemon's `stats` |
| Whether a log line, panic message or progress line goes to stderr or the buffer | `stderr_capture`'s active flag | its `Writer`, `Progress::print` and `main`'s panic hook |

### Tests

Those that need no screen are in the core, in `app::tests` with its `back`, `download`,
`marks`, `past` and `texts`; those that do are in `src/tui/tests.rs`, the mouse's in
`src/tui/tests/mouse.rs`, going back's in `src/tui/tests/back.rs`, what the wheel leaves behind in
`src/tui/tests/wheel.rs`, the downloads' and the marks' in `download.rs` and
`marks.rs` beside them, and the built program's in `tests/tui_pty.rs`. All but
the last run on `#[tokio::test(start_paused = true)]` (current-thread, paused
tokio clock; one download test needs a real one, *Tests for downloading*),
over a `Session` on a `Cache` over the fake keyspace. The core's drive a
`Driver` through the real `next_input` and `apply` and assert on `App` and the
fake's request log. The TUI's drive a `Screen` with its `Driver` in the same way,
with keys sent through the event channel, and assert on the `TestBackend` buffer
too. The paused clock makes the debounce exact:
`tokio::time::advance` moves time, and a step polled with `now_or_never`
shows that nothing is ready yet. A test that needs a query held
mid-listing uses the daemon tests' `Parked` source, which is in a
shared test module beside the fake. Listing ages come from a settable
test `Clock` shared by the cache and the driver.

- `tests/tui_pty.rs` runs the built program on a real pseudo-terminal, for
  what only that shows (*The terminal § Ending without a key*):
  - `a_signal_ends_the_tui_and_restores_the_terminal`: SIGTERM, SIGHUP and
    SIGINT each give exit 1, the mouse modes, bracketed paste, the keyboard flags
    and the alternate screen turned off once, the error on the normal screen, and
    the terminal's settings as before.
  - `input_that_ends_ends_the_tui_while_its_terminal_lives`: stdin is
    another pseudo-terminal, which closes.
  - `a_terminal_that_closes_ends_the_tui_without_a_panic`, with the cursor
    hidden, by exit 1 and not by the clock; and
    `a_terminal_that_closes_under_the_keyboard_query_ends_the_tui`.
  - `one_signal_ends_a_blocked_tui_in_time`: two SIGHUPs, 2 s apart, on a
    stopped terminal, and the clock runs from the first.
  - `a_second_signal_ends_a_tui_that_is_blocked`, on a stopped terminal,
    and a second SIGHUP doesn't.
  - `a_tui_that_is_slow_to_end_leaves_the_keys_to_the_shell` (*The event loop*).
  - `a_long_paste_is_read_to_its_end`, on both screens: as keys, as a bracketed
    paste of 4 KB with line ends in it, and one of a megabyte, each with Ctrl-C after
    it.
  - `the_search_just_run_is_the_first_row`, `each_key_goes_to_the_screen_it_was_typed_on`,
    `a_long_paste_behind_ctrl_o_opens_nothing` and `a_program_that_asks_has_the_terminal`
    (*Back from an open bucket*).
- One named test per transition row, as listed in the table; it runs
  its input in the phases its test names. A test that covers a row in
  several phases loops over them, bringing a harness to each phase
  through real inputs.
- `query_table_is_exhaustive`: the exhaustiveness guard over the driver's inputs
  (the terminal's own are `every_input_of_the_terminal_has_its_test`'s). It enumerates
  every (`Phase` kind, input kind, guard case) triple through exhaustive
  `match`es with no `_` arm: over `Phase`, over `Input`, and over each
  guard that splits a row. Those guards are whether the pattern is empty
  (edit, Enter), whether it equals the last issued (deadline), who owns
  the rows (`Matches`), and the terminal status of the current `Finished`
  (`TerminalStatus` × `Failure`: `Completed`, `Cancelled`, `Incomplete`,
  `InvalidGlob`), whether the history is empty (`Recall`, `Rerun`), whether the results
  hold rows (`Pick(Run)`, `Pick(Edit)`, through an exhaustive `match`
  over `Then`), and
  the `KeyOutcome` a key maps to, through its own exhaustive `match` (so
  `Move`, `Recall`, `Rerun` and `Pick` each land on their rows). A new phase,
  input, outcome or status fails to compile there. It asserts that each
  triple is classified in the test's table, as a named test or as
  unreachable (rows 20, 22 and 23), so a split row such as 17–20 or 7/8
  can't lose its test while the guard stays green.
- `key_table_is_exhaustive`: the same guard for *Focus and keys*. It
  enumerates every `Focus` (through `Focus::ALL`) against a key class per
  table row (`KeyClass` and its list come from one macro, so the list
  holds every class; the classes include a Ctrl- and an Alt-modified
  character, Right before the end of the text, a line-editing key that
  changes the text and one that only moves the cursor, and Up and `k`
  with the results' selection on the first row and below it, so
  each field of `Panes` is a dimension of the guard, through an exhaustive
  `match` over it, `OffScreen` in each pane included; `LimitShown` is another, and with it shown the box's text is
  accepted or refused, and the cursor at its start, inside it or at its
  end), and asserts the focus each key leaves and the `KeyOutcome` it
  returns, so a new control or key row fails until it is classified. It
  covers the rows 028 adds: Tab in the results, Down in the pattern box
  (plain and modified), Up at the top, and Enter in the results. It also
  checks the hints: every class `input::hints(focus, shown)` names does
  something in that focus, and lands on the control the hint names
  (*Focus and keys § Key hints*).
- The wheel's, through the driver:
  - `the_window_stays_where_the_wheel_left_it`, and for the history's own
    events `the_history_stays_where_the_wheel_left_it`: in a search's rows, the marked
    list and the history, with the selected row above the window and below it.
    After each of a tick, a finish, arriving rows (the count line's first
    appearance included), a resize, a new query's entry, a re-run that moves an
    entry to the top, a fold, and the Marked entry coming and going, the offset
    is the one the wheel gave, and the same path or entry is selected; with
    nothing chosen in the history, the newest query's. Once the wheel has
    brought the row back, arriving rows and a shorter pane keep it in view. So
    they do once the row has come back by itself: a new query's entry pushes
    the selected one into the window, and then its glob is run again; a taller
    terminal shows the row, and then a shorter one.
    Mutations: `follow` ignores `keeps`; the wheel stores the entry it finds,
    which the new query's case catches; `follow` doesn't set `keeps` afresh.
  - `a_key_shows_an_off_screen_row_before_it_acts`: every row of the off-screen
    key table (*Focus and keys*) that only shows the row, in the lists it is
    for. After the first press the
    row is drawn reversed, and the selected row, the marks, the pattern, the
    focus, the downloads and the request log are as they were; the second press
    does what the key does. `d` in the results opens the sheet, whose "selected row" names the
    key, and Esc finds the window where it was. Mutations: `needs_row` gives
    `None` for one outcome (one run for each); `handle_key` doesn't put the
    focus back, which Enter catches. `x` needs a download to cancel, in
    `x_shows_an_off_screen_entry_before_it_cancels`.
  - `a_move_starts_from_the_selected_row_wherever_the_window_is`: each `Move`
    key in all three lists, with the selected row above the window and below
    it. One press lands where it does with the row on screen, a page included,
    and the row it lands on is drawn reversed. Up with the first row off screen
    shows it and keeps the focus in the results; a second Up leaves. Mutations:
    `moved` counts from the offset; `moved` doesn't show; `needs_row` names a
    pane for `Move`; `panes` gives `FirstRow` for a first row off screen.
  - `a_started_download_shows_its_entry`: with the history's window turned away,
    for a glob and for marked files. Mutation: D1 only stores the selection.
- `line_editing_keys_do_what_they_say`: the table test of the line-editing
  keymap, in `app::line_edit`'s unit tests, at the lowest layer that sees
  it (a `LineBox`, no driver). Its rows are one plain list, `rows()`;
  the product guard below, not a macro, keeps it complete. A row is a key pattern (one
  key and one modifier set, or "any letter" with a modifier set, for the
  insert rows) and what it does: each sends its keys through
  `LineBox::apply` to a box holding `logs/2026-*/a.gz` with the cursor
  inside a word, and asserts the text, the cursor and the `Applied`
  after it. They are the terminal's rows alone. **The guard is a product.** Over a finite key set (every letter `a`–`z`, the
  digit `1` and the punctuation `/` and `*`; Backspace, Delete, Enter,
  Tab, Esc, Home, End, PgUp, PgDn and a key with no name here; the four
  arrows) × every modifier set the bindings use or a terminal sends alone
  (none, Ctrl, Alt, Meta, Super, Shift, and Ctrl+Alt, which is AltGr, with and without Shift), it
  calls `line_edit::request` on each combination and asserts that every
  combination where it returns `Some` is covered by exactly one row, and
  that every row's keys all return `Some`. So a binding added to `EDITS`
  without a row fails, as does one moved or dropped.
- `the_kill_buffer_is_the_librarys_and_replace_keeps_it`, beside it: `C-k`
  with the cursor at the end of the text, which the library reports as a
  change and `apply` must not (`Unchanged`), the library's kill-buffer
  rules (*Line editing*, *Known library behaviour*), and `replace`
  keeping the kill buffer (`C-k`, `replace`, `C-y` brings the killed
  text back) while ending the run of kills. The tests after it are of what a
  window's keys and its own box do to a `LineBox`: a table of every edit on a
  selection, the text that a kill gives the clipboard, where a word ends, and
  what one undo step is.
- `history_table_is_exhaustive`, beside the session's tests: every
  H-row × (the entry's run is this run, or newer) × `RunOutcome` variant
  is classified as a named test or as unreachable.
- The acceptance criterion: `typing_a_glob_issues_one_query_after_the_debounce_and_lists_its_keys`,
  `a_refining_key_cancels_the_running_query_and_issues_the_next` (the
  session's history records the old query `Incomplete(Cancelled)`),
  `a_parse_error_shows_in_the_status_line_and_keeps_the_results`, and
  `a_cache_hit_shows_its_listing_age` (list `foo/*`, move the test clock
  three minutes, issue it again: a Hit, and "listed 3m ago"). Task
  013's: `the_history_lists_queries_newest_first_and_enter_recalls_one`
  (two queries listed newest first, each with its glob, match count and
  age; `j`/`k` and the arrows select, Enter recalls into the pattern
  box), `an_incomplete_entry_is_marked_and_r_resumes_it_from_the_cache`
  (a fault fails a listing partway; the entry says "incomplete"; `r`
  issues it again, the fake's request log shows the resumed request and
  none from the start, and the entry becomes complete),
  `the_results_scroll_and_the_more_line_counts_only_rows_below` (each
  `Move` key, the view following, and the "… and N more" count at the top,
  the middle and the end), `arriving_rows_keep_the_selected_row_in_place`
  (scroll into a parked query's rows, release more: under a mid-list
  selection the selected row is on the same screen line and only the
  count grew; under a view that showed the last row, the window moves
  down exactly one, the selection stays visible, and Up then moves the
  highlight one line over unchanged content), and
  `a_new_query_resets_the_selection_to_the_top`.
- Task 028's, through the driver over the fake keyspace:
  `down_from_the_pattern_selects_the_first_row_and_up_returns_with_the_cursor_kept`
  (move the cursor mid-pattern, Down: results focused, first row
  selected, even after an earlier visit left it lower; Up: pattern box
  focused, cursor where it was),
  `tab_in_the_results_runs_the_match_and_drills_down` (over keys
  `logs/a*b.txt`, `logs/aXb.txt` and `logs/2026/01/x.gz`: Tab on the
  prefix `logs/2026/` issues `logs/2026/*` at once, the fake's request
  log shows the request, focus stays in the results, the new rows start
  at the first row; Down, Tab drills to `logs/2026/01/*`; Tab on
  `logs/a*b.txt` gives the pattern `logs/a[*]b.txt` and rows holding only
  that key, so the real engine honours the escape),
  `enter_in_the_results_puts_the_match_in_the_pattern_to_edit` (Enter
  right after an edit armed the deadline: the pattern holds the pick,
  cursor at the end, focus in the pattern box, and advancing past the old
  deadline issues nothing; a typed key then arms it, and Enter there
  issues), and `picking_from_empty_results_does_nothing` (Tab and Enter
  with no rows and with a query that matched nothing).
- The limit control's:
  - `a_raised_limit_requests_only_what_the_stopped_run_did_not_receive`,
    beside the session's tests, since the cache and the engine decide it.
    One case per stop site: `{a,b}/*/*` with a `Parked` source holding
    `b/`'s second page, so that scan is aborted with one page received;
    `a/*/**`; `*/x`; `{d0,d1,d2,d3}/*`; and `*{q,b/x}*`. Each runs under
    a limit of 2, then under 20 over the same cache. The second run
    completes with the matches of an uncached (`PassThrough`) run under
    20. The requests of the two runs together, as a multiset, are exactly
    those of one run under 20 over an empty `Cache`, so nothing received
    is requested again and nothing needed is skipped. That count is
    compared with a cold cache, not with the uncached run, because one
    cached run already answers some of its own questions, so it makes
    fewer requests than an uncached one. The first case also asserts a
    Resume, and that the stopped runs of the cases with a scan made
    requests, so the comparison isn't empty.
    Mutation: run the second query over a new cache; the multisets differ.
    The case-wide limit in `prop_session_matches_uncached` stays: a step
    that raised it would change the strategy's shape, and the committed
    regression seeds would stop replaying their cases.
  - `raising_the_limit_reruns_the_glob_and_requests_only_the_rest`,
    through the driver: `*/x` stops at 2 of 5 directories; Tab, Tab, Enter;
    the fake's log grows by the checks and never repeats the root's
    listing; the rows are all five matches, the state is complete, the
    history has one entry, complete, and the control is gone.
  - `the_limit_control_shows_only_for_the_stopped_query_in_the_box`: not
    drawn or reachable by Tab, Right or Shift-Tab before the stop; drawn
    after it, with the focus unmoved; hidden by an edit, and back when
    the edit is undone; hidden while a raised re-run is held mid-listing
    and once it completes; back, naming the raised limit, when the re-run
    stops at a later part of the pattern.
  - `tab_enter_from_the_pattern_never_raises`: with the control hidden,
    shown before the Tab, and arriving between the Tab and the Enter,
    focus is on the Download button at the Enter, the outcome is not a
    `Raise`, and no query is issued under a higher limit. Mutation:
    `next(Pattern)` gives `Limit` when shown.
  - `a_stored_limit_focus_without_its_box_is_the_pattern_box`, a unit
    test in `app::input`: `handle_key` with a stored `Limit` and no box takes a character
    as the pattern box does (`Edited`, and the stored focus is then
    `Pattern`), and Enter gives `RunNow`; `StoredFocus::get` reads
    `Limit` only when shown.
  - `a_refused_limit_runs_nothing_and_says_why`: empty, `0`, the limit in
    force and a number past `usize`: Enter issues nothing, keeps focus and
    the border says why; a letter leaves the text alone.
  - `a_raised_limit_holds_for_later_queries`: after a raise, a new glob
    that needs it completes, and so does `r` on an entry stopped earlier.
  - `the_limit_control_fits_80_columns`: on an 80-column `TestBackend`,
    both borders' words for a nine-digit limit and count, every
    `NotALimit`'s words, and the "· incomplete · prefix limit" state beside
    the cache size and age are drawn whole, and
    the Download button is where it was.
  - `every_controls_hints_fit_80_columns`: each control's hints are drawn
    whole, with the limit control shown and hidden.
  - `a_long_bucket_name_leaves_the_glob_its_room`: at 80 columns, buckets
    of 30, 38 and 63 characters, with the control and without, against the
    row as drawn and the cursor's position.
  - `suggested_passes_the_step_that_stopped`, a unit table: ten times,
    a hundred times when more were found, and saturation.
  - `a_frontier_holds_at_most_its_limit` also checks `found`.
- The mouse's, sending `Event::Mouse` through the event channel, beside
  those named in *The mouse*'s table:
  - `a_cut_key_is_copied_to_its_end`: on 80 columns, a drag to the `…`,
    past it, and back from it copies the whole key; one that stops a
    column before it copies what is highlighted; a middle row is whole.
    Mutation: `runs` ends a cut text without its last run.
  - `a_history_drag_copies_the_globs`, from an entry's second row too, and
    without the second rows' text.
  - `a_selection_lasts_while_its_lines_stay_put`: one case per row of
    *When it is dropped*, during a drag and after a copy, over a `Parked`
    query for the arriving rows. The resizes include one that narrows the
    results across the selection's end, so that the end would fall under
    the `…`, and one to the same size, which keeps it. Mutations: `check`
    always keeps it; the resize doesn't drop it.
  - `an_undrawn_character_in_a_key_shows_and_copies_as_a_mark`: a newline,
    an escape, U+200B and U+202E.
  - `the_copy_notice_fits_80_columns_and_goes_with_the_selection`; with the
    mode `None` it says nothing was copied, and there is no `Flow::Copy`.
  - Unit tests: `runs_cover_the_text_and_fit_the_width` (a property over
    keys of ASCII, wide characters, combining accents, joined emoji,
    control and zero-width characters, and every width, on the text
    `shown` makes of each: the runs cover each character once, in order,
    each has at least one column, and together they fit; with no column
    there is no run), and `the_clipboard_mode_by_environment`.
  - `scroll_follow_matches_the_brute_force_window` also takes wheel steps
    and clicks. After a wheel step the offset equals the oracle's, which
    tries every offset up to the first that shows the last item (or up to
    the previous offset, when that is further) and keeps
    the one nearest the previous offset moved by `n`; the selection is
    unchanged; and `follow` changes nothing. A
    click on any shown item selects it and leaves the offset.
    Further steps change the length, the height and, as a history refresh
    does, the selected index, each followed by `follow`, and one is `show`.
    **The oracle has no `keeps`.** It holds the length and height from before
    the step and asks, by the window's definition written out, whether the
    selection was shown. If it was, or the pane had or has no height, or had no
    items, the offset is the
    nearest that shows it. If not, it is the previous one, cut to the last
    item. After every step `off_screen` equals whether the selection is outside
    the window, by the same definition, and is false with no height or no items. Three counters make sure that steps of
    each kind ran with the selection above the window, below it and in it.
    Mutations: `follow` always follows; `follow` never does after a wheel;
    `follow` judges by the new length and height, which the count line's first
    appearance catches; `scrolled` clamps the selection.
- `pattern_for_match_matches_exactly_its_key`, beside the parser's
  property tests (*Focus and keys § Picking a match*), plus
  `pattern_for_match_appends_a_star_to_a_prefix_only`, a unit test of
  one object, one prefix and one folder-marker object.
- 011's deferral to 013: `focus_cycle_visits_every_control_and_shift_tab_reverses_it`
  sends Shift-Tab through `handle_key`.
- **Syncing on a finish replaces 012's `log().len() == N`.** That wait
  meant "the driver has applied that `Finished`". The session writes H5
  inside `finish`, before the driver applies the result, and a parse
  error never reaches the history, so waiting for the history to change
  would not mean the same thing. A migrated test waits for
  `driver.finishing() == 0` (and, for the current query, the `Ended`
  phase), and only then asserts on `Session::history()`, through the
  driver's snapshot. So no assertion runs before rows 17–21 have been
  applied. A parse error's test asserts that the history did not change,
  after the same wait.
- The history's own session tests (H1–H14, `run_state_of_every_outcome`,
  `history_table_is_exhaustive`) sit beside the session's tests. Wording
  tests build entries with `HistoryEntry::for_test`.
- 011's deferrals: `keys_that_leave_the_text_alone_change_no_query`
  (with releases in `other_terminal_events_change_nothing`), `ctrl_c_quits_from_the_download_button`, and
  `a_long_wide_pattern_keeps_the_cursor_inside_the_box`.
- Unit tests: `every_status_has_words` (one case per `QueryState` and
  `Age` variant, and per `RunState` in `history_state`, each entry built
  with `HistoryEntry::for_test`),
  `scroll_follow_matches_the_brute_force_window` (a proptest over
  `len`, `height`, a starting `Scroll` and a sequence of `Move`s: after
  each move, the offset equals an oracle's, which tries every offset and
  keeps the one nearest the previous offset that shows the selection;
  `selected < len`, `shown ≤ height`, and `more` counts what lies below.
  A pure function, so the default case count runs in milliseconds; random
  seeds, failures persisted as the crate's other properties are),
  `run_state_of_every_outcome`, `age_at_saturates_at_zero`,
  `stored_bytes_counts_every_stored_entry` beside the cache's stats test,
  `held_output_is_written_after_the_capture_ends`, and
  `a_throttle_during_a_capture_writes_nothing_to_the_sink`.

### Modules

What the TUI shares with the GUI is in `s3glob-core`'s `app` (*The shared app
core*), here `app::…`, and its `stop`, the stop signals; what needs the terminal is in the binary's `tui`. In
`app`:

- `app::state`: `App`, what is shown: focus, the pattern (a `LineBox`),
  the cache size, and the `QueryView`; `Focus` with `next`, `prev` and
  `ALL`; and `LimitShown`.
- `app::marks`: `Marks`, `Mark`, `Source`, `MarkedList`, `Marking` and
  `MarkRefusal`: the marked files, and what is worked out from them.
- `app::scroll`: `Scroll`, `Window`, `Move` and `Wheel`; `follow`, `follow_at`,
  `show`, `window`, `moved`, `select`, `scrolled` and `off_screen`. Pure, with no ratatui
  types, so its property test needs no terminal.
- `app::driver`: `Driver`, the session, the current and finishing
  queries; `poll_input`, `next_input` and `apply`; `Timer`; and `QueryView` (`Phase`, `Rows` with
  their scroll, the history snapshot with its
  scroll and selected entry, the marks and the marked list, the question asked,
  the panes' heights, the
  deadline, the stale-size mark), with fields private to
  this module and read-only accessors. `Input`, with `Selected`, `Target`,
  `Viewport` and `RowRef`, is what it is told, and its `Flow` what it answers. `close` ends it, and
  `AtStake` is what that loses.
- `app::start`: `Start`, the screen before there is a bucket: its box, its sign-in
  control, its list and its attempt to connect; `poll_input`, `next_input` and
  `apply`, as a `Driver` has them, over an `Input` and a `Flow` of its own; and
  `Kept`, what the next one is made of.
- `app::status`: the deciders and wording of the status line, the
  results title and the history's entries, `status::age`, `current_hints`, and
  `Fit`, the app's measure of a line. The words for a wait are `waits::Reason`'s.
- `app::input`: `StoredFocus`; `handle_key`, which maps a key onto `App`'s
  focus and pattern and returns a `KeyOutcome`, `Move`, `Pane` and `Then`
  included; `handle_sheet_key`, the same while the sheet is open; and
  `handle_click`, which moves the focus to a `Click` and presses the
  Download button.
- `app::limit`: `LimitBox`, `NotALimit` and `suggested`: the limit
  control's number, over a `LineBox`.
- `app::sheet`: `Sheet`, its fields and keys, `plan` with `Plan` and
  `StartRequest`, `refusal_words`, `what_words`, `destination` and `hints`.
- `app::look`: `Look`, its states, `fetch`, `kind`, `Passage` and `Wrapped`, `Picture` and `Decode`, `LookRefusal` with its words, and
  `hints`: a preview of a file. `look::zip` and `look::tar` list an archive, into `Entries`.
- `app::help`: `HelpTab`, what opens the help and what its keys do, for both screens; its words: `examples`, `lead`,
  and `places` over `HelpKey` and `Act`.
- `app::downloads`: `Download`, `Feed`, `SetOf`, `DownloadOutcome` and
  `of_entry`.
- `app::key`: `Key`, `KeyCode` and `Modifiers`, a key press in the app's own
  type, which every rule about keys is over.
- `app::line_edit`: `EDITS`, `request`, `is_edit_key` and `LineBox` (`apply`, `replace`,
  `go_to_end` and read accessors), the line-editing keymap and the text
  box every box is, over a private `tui-input` `Input`.

In `tui`, `tui` itself owning the terminal, the panic hook, the event loop and the round from
screen to screen:

- `tui::select`: `Selection`, `Notice`, `Run` and `runs`, and what
  `on_mouse` takes and returns, `PaneText`, `Button` and `Act`: the text
  selected with the mouse, over the crate's `SelectablePanel`; and `copy_words`.
- `tui::clipboard`: `Env`, `mode` and `copy`, the one way to the clipboard.
- `tui::screen`: `Screen`, the `Driver` with the terminal's size, the text
  selection and the clipboard's `Env`; its `Input`, a terminal event, a stop or
  the driver's own; and its `Flow`, the driver's with `Copy`.
- `tui::start`: `StartScreen`, the core's `Start` with the terminal's size: its layout,
  its drawing, which part of it a cell is, and `lent`, the wait while a program has the
  terminal.
- `tui::reader`: `Reader`, the one thing that reads the terminal, for both screens. It ends
  when it is told to, and can be waited for.
- `tui::stop`: `Stop` and `Stops`: the core's stop signals and the ended input,
  which end the TUI.
- `tui::look`: a preview's place, its Close button and its drawing, and
  `Scrolled`, its text as rows of the drawn width with the first one shown.
- `tui::help`: `Help`, the open help's text, how far it is scrolled and its drawing; `opener`, the words that
  open it; and `click_at`, what a click on a cell is.
- `tui::render`: `layout`, the screen's geometry, `shown`, the panes'
  lines, and `draw`, which draws an `App` and the `TextSelection` over it into a
  frame. It reads state
  only, so tests render it into a `TestBackend`.
- `tui::keys`: `key`, crossterm's key events to `Key`s.
- `tui::line_view`: `LineView`, what a text box shows of its line;
  `graphemes`, how any text is drawn; and `Columns`, the TUI's `Fit`.

In `s3glob-gui`, whose `main` starts the runtime and gpui:

- `shell`: `Shell`, the window, which holds a `StartScreen` and then a
  `Screen`, in turn, takes the stop signal, and a Mac's menus; `Host`, the runtime and how the process ends, for an `Exit`; and `Entered`, a future polled with tokio's runtime entered.
- `page`: what every screen of the window does alike: `Page`, the trait that one implements,
  its loop, the keys and `route`, `settle`, the clipboard's commands, and `from_outside`, by
  which `close` and the Mac's menu reach it.
- `screen`: `Screen`, the page of an open bucket: the `Driver`, the clicks, the ending
  and the `Room` of each `Part` as last drawn.
- `start`: `StartScreen`, the page over `Start`, and handing over the bucket that opened.
- `terminal`: `leave`, by which what the app starts has no terminal.
- `list`: `List`, a list in pixels, which it keeps in step with the core; `Scrolls`, what
  the core has of one; `Panes`, the two of an open bucket; and `Shape`, the rules for them.
- `draw`: draws an `App`, and tells the room and what a click is on; `items_in`,
  `item_height`, `Columns` and `Colors`.
  It reads state only. `draw::start` does the same for a `Start`, with its own `Room`.
  `draw::help` is the help and its button, for both screens.
  `draw::entries` is the table of an archive's entries, which reads them as it draws.
- `preview`: `Preview`, the text, the image or the list of an open preview: its text area, with its scrolling
  and its selection, or its pixels, or the screen's table.
- `picture`: `decode`, an image's bytes to the pixels that gpui draws, within limits.
- `text_box`: `TextBox`, where a person types, points and composes, behind the
  interface in *The text box*. All of gpui's text input is in it.
- `clipboard`: `write` and `read`, the one way to the clipboard.
- `keys`: `keymap`, `is_systems`, and `key`, gpui's keystrokes to `Key`s; and the
  chords that are no `Key`: `clipboard`, `opens_menu` and `opens_palette`; `back_chord` names
  the key that goes back.
- `fit`: `drawn`, how any text is drawn; `cursor_byte` and `boundaries`; and `Measure`, the GUI's
  `Fit`.

Elsewhere in the core:

- `glob_matcher` gains `escape_literal` and
  `pattern_for_match`, beside `GLOB_CHARS` and the parser.
- `session::history`: `History`, `HistoryEntry`,
  `EntryId`, `RunId`, `RunState`, `Partial`, `Annotation` and the
  `Recorder` a `RunningQuery` carries. Its fields are private to it, and
  its only mutators are `History::begin`, `History::keep`, `History::adopt` and
  the `Recorder`.
- `query_log`: `LogLine`, `Place`, `SignIn`, `newest`, `saved` with `Saved`, `path`, and
  the task that reads the log and writes to it.
- `options`: `split_pattern`, and `pattern_text`, its inverse.
- `connect`: `connect` and `checked`, which make a `Connected`; `Access`; and `Refusal`,
  why a bucket didn't open. Its `region` has which region is found and asked (*The region*),
  `load` the SDK's settings and the only way to a client, `prepared` what is judged before
  anything is sent, and `resolve` the SDK's own resolver.
- `stderr_capture` (crate level, since `main`'s hook, `setup_logging` and
  `progress` use it): the held-output buffer.

### Diagrams

![TUI: modules, and the inputs the event loop multiplexes](docs/diagrams/tui.svg)

![TUI: the query phases](docs/diagrams/tui-query.svg)

![TUI: focus moves, and a history entry's latest run](docs/diagrams/tui-history.svg)

![TUI: the text selected with the mouse](docs/diagrams/tui-select.svg)

![TUI: marked files, and what the results pane shows](docs/diagrams/tui-marks.svg)

![TUI: from the matches to files, and a download's lifecycle](docs/diagrams/tui-download.svg)

A preview's states are in *Previewing a file*.

Sources: [`docs/diagrams/tui.d2`](docs/diagrams/tui.d2),
[`docs/diagrams/tui-select.d2`](docs/diagrams/tui-select.d2),
[`docs/diagrams/tui-marks.d2`](docs/diagrams/tui-marks.d2),
[`docs/diagrams/tui-query.d2`](docs/diagrams/tui-query.d2),
[`docs/diagrams/tui-history.d2`](docs/diagrams/tui-history.d2) and
[`docs/diagrams/tui-download.d2`](docs/diagrams/tui-download.d2). Render
each with `d2 docs/diagrams/<name>.d2 docs/diagrams/<name>.svg`.
