# Architecture

## Overview

`s3glob` turns a glob into S3 listings, filters the results, and streams
them to `ls` or `dl`.

- `main` parses options, builds the S3 client, and reads results from the
  matcher's channel.
- `S3GlobMatcher` (`src/glob_matcher.rs`) does discovery: it walks the
  glob part by part and turns it into a set of prefixes, using
  `find_prefixes` and, at `**`, `expand_recursive_frontier`. It then fans
  out over those prefixes (`get_objects`) and sends `MatchBatch`es down an
  unbounded channel. A `MatchBatch` is `Ok(results)` or `Err(error)`. An
  error means part of the keyspace could not be listed.
- `Engine` / `S3Engine` (`src/glob_matcher/engine.rs`) turn the matcher's
  questions (scan a level, probe a prefix, check that prefixes exist, get
  exact matches, list everything under a prefix) into requests. `S3Engine`
  is generic over a `ListingSource`, its only way to reach S3.
- The listing seam (`src/listing.rs`) holds the `PageSource` and
  `ListingSource` traits, `Pages`, which follows continuation tokens and
  turns a stuck listing into an error, and `Direct`, the uncached
  `ListingSource` that `ls` and `dl` use. See *Session cache § The seam*.
- `Bucket` (`src/bucket.rs`) is the only holder of the S3 client and the
  `PageSource` for real S3. Every request goes through the shared
  `Retrier` (`src/retry.rs`), which retries and adapts parallelism.
- The session cache (`src/cache.rs`): `Cache<S>` owns a `PageSource` and
  keeps listing and head records; `CachedSource` is the `ListingSource`
  one query lists through. No subcommand reaches it yet. See *Session
  cache*.

## Session cache

**Status: the seam, the fake keyspace, the run's cancellation and error
control (`RunControl`), a minimal session (`src/session.rs`), the cache
that stores nothing (`PassThrough`), the page cache (`src/cache.rs`) and
the session oracle over both are built. No subcommand runs a session
yet.** This section is the design for the
persistent-mode work: a long-lived session that caches what it has
listed. Implementation tasks build against it. A rule decided during
implementation is changed here first.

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

**`PageSource`** is one ListObjectsV2 call and one HeadObject call.
`Bucket` implements it (retried by the `Retrier`), and the test fake
(`FakeKeyspace`, `src/listing/fake.rs`) implements it with real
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
  and `main::s3_endpoint_url` repeats the SDK's precedence to name it, so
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

`Page` and `FirstPage` hold `S3Object`s and common-prefix strings. They
are allowlists: only the fields the engine reads cross the seam, as plain
data. They never carry the SDK output type or a continuation token. The
matcher's own object lists, `ScanResult.objects` and
`PrefixSearchResult.objects`, hold `S3Object` too, not the SDK `Object`.
The conversion from the SDK type happens once, in `Bucket`: the
conversion functions are private to `src/bucket.rs`, so outside tests no
other module can build an `S3Object` from SDK output (tests use a
`#[cfg(test)]` helper).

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
`listing::ListingError` (`src/listing.rs`), and a single page or a head
returns a `PageError`:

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

A query's `CoverageReport` (`src/session.rs`) holds one entry per
question its source served, in the order of the `plan` calls that made
them. The session makes an empty report for each query and hands it to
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
reaches daemon or MCP output. `RegionView` and the per-query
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
- `StopCause { None, FailFast(FailureKind), Cancelled }`, why the run
  stopped. The first stop wins and is never overwritten.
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
| `ListingStopped` | `report(Listing)` | `FailFast` | none | `ListingStopped` | `AlreadyStopped` | unchanged (`FailFast(Listing)`) |
| `ListingStopped` | `report(Download)` | `FailFast` | root | `AllStopped` | `Stopped` | unchanged (`FailFast(Listing)`) |
| `ListingStopped` | `cancel()`, unsealed or a task live | `FailFast` | root | `AllStopped` | (none) | unchanged (`FailFast(Listing)`) |
| `ListingStopped` | `cancel()`, sealed and no task live | `FailFast` | none | `Ended` | (none) | unchanged (`FailFast(Listing)`) |
| `ListingStopped` | `panicked(lost)` | `FailFast` | none | `ListingStopped` | (none); `lost` is recorded | unchanged (`FailFast(Listing)`) |
| `ListingStopped` | any | `KeepGoing` | none (unreachable: `KeepGoing` never leaves `Running` except by `cancel()`; `transition` returns `already(ListingStopped)`, and a `panicked` there still records its loss) | `ListingStopped` | `AlreadyStopped` for a report, (none) for a cancel or a panic | unchanged |
| `AllStopped` | `report(_)` | either | none | `AllStopped` | `AlreadyStopped` | unchanged |
| `AllStopped` | `cancel()` | either | none | `AllStopped` | (none) | unchanged |
| `AllStopped` | `panicked(lost)` | either | none | `AllStopped` | (none); `lost` is recorded (a task whose poll began before the cancel) | unchanged |
| `Ended` | `report(_)` | either | none (unreachable: `Ended` needs a cancel that found no task live, and after it only a live task reports. The one report from outside a task, `dl`'s notification loop in `main`, can't follow `Ended`, because `dl` never cancels; `transition` returns `already(Ended)`) | `Ended` | `AlreadyStopped` | unchanged |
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
- **`dl`** seals after its last `DlPools::new`. Both modes start one
  right after `get_objects` returns, while the listing's tasks are still
  sending; in default mode that is the last spawn from `main`. In
  shortest-path mode a second `DlPools::new` follows once listing ends,
  and the seal comes after it. Until then the run is unsealed.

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

Two places report:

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
  download, and the run waits for them.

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
  wrapper in `src/spawn.rs` that holds it as `Option<Pin<Box<F>>>` and
  runs each poll under `std::panic::catch_unwind`. On a caught panic,
  in that same poll, the wrapper:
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
    after its last `DlPools::new`). It reads its stream to the end: the
    match stream for `ls`, the download notifications for `dl`. After an
    early break (`ls` cancels and breaks when its reader goes away; `dl`
    breaks out of its notification loop on a download stop), `main`
    keeps calling `recv` and discarding until the stream ends. Then
    `main` awaits `run.drained()`, and only then calls `end()`.
  - **How long `drained()` takes.** Without a cancel, the tracker
    empties when the last task finishes, which is about when its stream
    ends. After a cancel, every task is woken by its token and dropped
    at its next poll, normally within one scheduler pass. The wait is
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
  panic passes the helper's catch. CI's clippy step
  (`.github/workflows/rust.yml`) runs `cargo clippy --all-targets -- -D
  warnings`, so these entries and the spawn lint cover test code too.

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
| `get_exact` at the end (complete patterns) | none for a candidate ending in the delimiter, which it sends as a directory; a head and an existence check for any other candidate |

**When a set is checked.** A set must be a checked `Frontier` before a
request-spending consumer takes it. Three kinds of set exist:

- **Candidates built by a simple append or appends** are checked when
  they are built, before any check request. Every check that finds one
  of them comes from that checked set. Candidates are the only sets that
  can hold prefixes not ending in the delimiter, apart from the root
  `""`, which `get_exact` skips. So `get_exact` heads only prefixes that
  came through a checked set.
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
beneath leaves the output: that listing's keys and common prefixes are
already in it. In `{b/,}*{a,c/d}` the root's scan returns `b/`, which is
also a candidate the `*` listed; kept, the `Choice` would continue it
into `b/a`, a key the listing of `b/` already found.
Checked by `an_any_after_a_filter_stays_within_the_scanned_level` in both
`cross_delim` modes (the bug, alternatives that extend a prefix, and
repeats), by `a_run_of_question_marks_is_decided_quickly`, by the
`viability_*` unit tests (the fallback), by `full_pipeline_equals_oracle`, by the session oracle's
`delimited_listing_returns_one_level_of_common_prefixes`, and end to end
by `test_any_after_filter_finds_deep_literal`.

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
`src/glob_matcher/frontier.rs`, and wraps the prefix set in a private
field. It has no `DerefMut`, `Extend`, `FromIterator` or
`From<BTreeSet<_>>`, so code outside the module can't grow it except
through two operations, and both apply the limit:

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
  already matched the full regex.
- `directories` is a set. When the pattern is complete (`is_complete`,
  no `**`), it holds the `dir_matches`, plus each of
  `stopped_scan_prefixes` that matches the full regex. That check is a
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
and `PrefixLimit(PrefixLimit)`. `PrefixLimit` holds the limit and the
glob so far.

- Its `Display` names no CLI flag: `discovery stopped: "logs/*" expanded
  to more than 100000 prefixes to search; the listing may be missing
  matches`. It says only what is true at every stop site. A stop is not
  always a loss: `{c,d}*` over keys `a` and `b` stops at a limit of 1
  having built two candidates, yet the full run lists nothing. A stopped
  run can't vouch for completeness, so it still exits 1.
  Each surface says how to raise the limit in its own words. The CLI
  names `--max-prefixes`, and MCP and the daemon name their own
  parameter.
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
    non-zero because the listing may be incomplete. Raise this to let it go
    further, at the cost of one request per prefix.
```

A session takes the limit per query: it rides on the `S3GlobMatcher`
that `Session::query_glob` builds from the query's `GlobOptions`.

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
  - Its `limit` is a `PrefixLimit` naming the same glob and limit.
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
    outcome (*The query's lifecycle*). The TUI uses this.
  - `RunConcurrently`: a new query leaves the others running. This is
    for clients that run queries in parallel (MCP, the daemon), so they
    don't cancel themselves.
- `error_policy: ErrorPolicy`, used to build each query's `RunControl`.

The session has no coverage logic. It never inspects records. Whether a
query was served from cache is in its `CoverageReport`, which the cache
wrote.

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
empty.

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
`RunToken::track` is disallowed too, so only the spawn helper counts a
task, around its whole cancel-select. The lint was shown failing against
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
partial matches (task 010 decides whether MCP does) can show their age.
`InvalidGlob` read nothing and has no report. The three top-level
statuses are the requirement's completed, cancelled and error; the error
kinds are a closed enum, so the TUI (task 012) can render a parse error
at the input and a listing failure in the results without matching on
message text.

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
and MCP (task 009) show the query's age. This is how AC 5's "each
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
| `MatchSender` forwards nothing after its run's listing stops | one check: `RunControl` says the state is not `Running`, made under `RunControl`'s lock together with the send, so no match slips in after the stopping error. An error is forwarded only on `Continue` or `Stopped`. Checked by `match_sender_forwards_nothing_after_the_stopping_error` and `match_sender_keeps_going_until_cancelled`. `match_sender_no_match_after_the_stopping_error_under_contention` races sender threads against the stopping error; a race can't be forced, so it catches a send made after the lock is released only most of the time, and the guarantee is the send under the lock. |
| A cancel stops a run without requesting more pages | `cancel_mid_listing_requests_no_further_page`: over `FakeKeyspace`, a listing parked on a page is cancelled and then released, and the fake records no page requested afterwards. `dropping_the_receiver_stops_the_listing`: dropping the match stream's receiver cancels the run, and the page in flight is the last one requested |
| A request-spending step only consumes a checked frontier of at most `max_prefixes` prefixes, and discovery that would exceed it reports the limit and sends no match twice | type: the scanning `Any` (`scan_roots`), `check_prefixes` and the `**` expansion take a `Frontier` (`get_exact` heads only candidates, which `check_prefixes` found in a `Frontier`), a private field in its own module `src/glob_matcher/frontier.rs`. Its only growing operations are `Frontier::checked` and `checked_extend`, each returning `Err(PrefixLimit)` past the limit, which goes to `stop_discovery`. An unchecked set reaches them only through `Stage::into_frontier`, which checks it. Checked by `discovery_stopped_at_max_prefixes_reports_the_limit` (one fixture per stop site), and by `full_pipeline_equals_oracle` under an injected small limit: a run with the error gives a repeat-free sub-multiset of the oracle, a run without it equals the oracle. `prefix_limit_populations` guards both populations |
| The `**` expansion cap loses nothing | `full_pipeline_equals_oracle` with `min_prefixes` above an injected limit: the cap sends no error, so the output must equal the oracle. `prefix_limit_populations` guards that cases reach the cap, and replacing the cap's frontier retention with `frontier.clear()` turns the oracle red |
| A limit error is never worded as a failed request | type: `ListingError` is a closed enum, and `Failures::finish` words the summary from one exhaustive `match` |
| A stopped run reports no missing prefixes | `missing_prefixes_message_only_while_running`: a cancelled check finds nothing, which says nothing about the bucket |
| Once the root has fired, the download pools refuse work instead of panicking | `DlPools::download_object` returns `Queued::RunStopped`; checked by `stopped_pools_refuse_work` |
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
| The CLI reads a run's losses only after the run has drained, early breaks included | `ls` seals once `get_objects` returns and `dl` after its last `DlPools::new`; `main` reads its stream to the end (after an early break, by draining the receiver), then awaits `run.drained()`, then calls `end()`. `main`'s `run_end_after` is the one place it reads them. `the_cli_reads_a_loss_recorded_after_its_stream_ended`: a task's unwind closes its stream and then blocks until the reader has seen the end, and the reader still gets the loss; shown red with the `drained()` wait removed. No integration test drives a panic through the binary: nothing reaches a task's code from outside without a test-only hook |
| Only the spawn helper observes a task's end | clippy `disallowed-methods` on `std::panic::catch_unwind`, `futures::FutureExt::catch_unwind` (`allow-invalid`: dev-dependency only), `JoinError::{is_panic, is_cancelled, into_panic, try_into_panic}` and `s3glob::run_control::RunToken::record_panic`, shown failing against a `catch_unwind` call; CI's clippy runs with `--all-targets` so test code is linted too |
| A panicked future is never polled again, and a panic in its final drop is contained | the wrapper holds `Option<Pin<Box<F>>>` and `take()`s it on a caught panic, dropping what is left under a second `catch_unwind` after the record; its `Drop` does the same on the cancel path. (The state the unwind itself drops is dropped before the first catch returns; a panic there is a double panic and aborts.) |
| A query that has ended keeps its outcome when superseded or cancelled | `RunControl`'s (`Running`, `cancel()`, sealed and no task live) and (`ListingStopped`, `cancel()`, sealed and no task live) cells, each with a `table_cell` case; a session test that lets a keep-going query with a failed prefix end, supersedes it under `CancelPrevious`, then finishes it and gets `Failed(Incomplete)` with its message |
| Every task of a run is counted in its tracker until its future, and its leases, are dropped | the spawn helper wraps the whole cancel-select in `track_future`; clippy `disallowed-methods` on every other spawn path (the full list is in § Draining a stopped query), shown failing once against `JoinQueue::spawn`; `RunToken::track` is itself disallowed outside the helper |
| A new task of a sealed run is spawned only by a live task of that run, or before the seal by the caller that seals | convention: the session's start is its only spawn site outside a task, and it calls `RunControl::seal()` right after spawning the root task; `ls` seals once `get_objects` returns, and `dl` after its last `DlPools::new`, each `main`'s last spawn outside a task. An unsealed run never reaches `Ended`. A `table_cell` case pins that a cancel on an unsealed run with an empty tracker still fires the root. A typed spawn handle that only a live task of the run can hold is the mechanism that would enforce it. |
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
| Keep going or stop after a failure, and which token a stop fires (listing or root) | `RunControl::report`, the only reader of the `ErrorPolicy`, from the failure's kind and the stop state | `MatchSender` (every producer in a matcher run) and `dl`'s download notification loop |
| What a discovery step spends requests on (`Scans`, `ChecksOwn`, `Local`) | `step_cost` | `any_output_is_spent`; `find_prefixes` (whether an `Any` scans, and whether a `Choice` step builds candidates) |
| What a `Choice` after part 0 makes of a prefix: kept, continued into candidates, or dropped | `ChoiceStep` (`keeps`, `continuations`) | the `Choice` step in `find_prefixes` |
| Whether an `Any`'s output will have requests spent on it, so it is checked as it arrives | `S3GlobMatcher::any_output_is_spent`, from the parsed pattern by `step_cost` | the `Any` step in `find_prefixes`, which builds a `Frontier` or an unchecked set from it |
| Whether a frontier may grow (more than `max_prefixes` prefixes is a stop) | `Frontier::checked` and `Frontier::checked_extend`, the only growing operations (module privacy in `src/glob_matcher/frontier.rs`) | every growing step in `find_prefixes`, which passes an `Err` to `stop_discovery` |
| What held state becomes output (unsent objects, directory matches, a stopped step's matching common prefixes, no directories for a recursive pattern) | `held_output`, which returns `HeldOutput` and sends nothing | two ways out: the normal end of `find_prefixes` (objects into `PrefixSearchResult::objects`, directories unioned into the candidate set, both sent by the engine) and `stop_discovery` (sent through `MatchSender`) |
| How an incomplete run is worded (failed requests, limit hit, fail-fast, reader gone, losses), and how a limit error is printed | `Failures::finish` and `Failures::record`, each one exhaustive `match`; `PrefixLimit`'s `Display` names no flag | `ls` and `dl` in `main` |
| Why a run stopped (`StopCause`) | `RunControl` (first stop wins), through `report` and `cancel` | `session::terminal_status` and `Failures::finish`, through `RunControl::end()` |
| What a run lost to panics (`Lost`) | the spawn helper, the only catch, through `RunToken::record_panic` into `RunControl`'s `panicked` cells; wording is `Lost`'s `Display` | `session::terminal_status` and `Failures::finish`, through `RunControl::end()` |
| A query's terminal status | `session::terminal_status` returns the `RunOutcome`, from `RunControl`'s `RunEnd` and the forwarded errors; a rejected glob's `InvalidGlob` comes from the handle's `RejectedAtStart` | `QueryHandle::finish` |
| Whether a cancel stops a run or finds it ended | `RunControl::cancel`, reading whether the run is sealed and its task tracker empty, under its lock | `Session::supersede`, `QueryCanceller`, the handle's drop |
| When a run's set of untracked spawns is complete | `RunControl::seal()`, called by the session's start right after it spawns the root task, by `ls` once `get_objects` returns, and by `dl` after its last `DlPools::new` | `RunControl::cancel`, `RunControl::drained()` |
| Which registered queries a new query cancels | `Session::supersede`, from the `Supersession` chosen at construction (whether that cancel stops anything is `RunControl::cancel`'s) | `query` and `query_glob`, through the one start; the daemon, MCP and TUI surfaces choose the policy |
| Which earlier queries a new query waits for before it plans | `Session::drain_set`: listing token fired and a task still live | the new query's root task, bounded by `DRAIN_BOUND` |
| Whether a run's tasks are all gone | `RunControl::drained()`, over the run's task tracker, which only the spawn helper adds to | `QueryHandle::finish`, the drain wait, registry pruning, and `main` before it reads a run's losses |

### Derived state and oracles

The records and every answer derived from them are derived state. The
source of truth is the bucket, which in tests is the fake. The fake
follows AWS's documented ListObjectsV2 behaviour, and is compared with an
S3-compatible reference. The two oracle proptests use a fresh random
seed on each run, replay a failing seed from `proptest-regressions/`, and
run a bounded number of cases in the normal suite, with a deeper run on
demand through a mise task.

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
  - The regression cases named in *Invariants* sit beside it, and
    `oracle_catches_*` cases run it against a broken `SessionCache` for
    each deliberate break below, so each break stays shown red.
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
continuation token reaches the engine, the session, or daemon and MCP
output by accident.

### Diagrams

![Session cache: components, record lifecycle, and a resumed listing](docs/diagrams/session-cache.svg)

Source: [`docs/diagrams/session-cache.d2`](docs/diagrams/session-cache.d2).
Render it with `d2 docs/diagrams/session-cache.d2 docs/diagrams/session-cache.svg`.

![Session: the query lifecycle, a refinement that waits for the superseded query to drain, and a panicked task recorded on its run](docs/diagrams/session-lifecycle.svg)

Source: [`docs/diagrams/session-lifecycle.d2`](docs/diagrams/session-lifecycle.d2).
Render it with `d2 docs/diagrams/session-lifecycle.d2 docs/diagrams/session-lifecycle.svg`.
