//! The one thing that reads the terminal, for the start screen and for an open
//! bucket (ARCHITECTURE.md § TUI § The event loop).
//!
//! crossterm's own `EventStream` reads in a thread that can't be waited for, so
//! nothing would say when a program that the terminal is lent to has it alone.
//! A [`Reader`] has one that has ended once [`Reader::stop`] is over.

use std::io;
use std::pin::Pin;
use std::task::{Context, Poll};
use std::time::Duration;

use futures_util::stream::Stream;
use ratatui::crossterm::event::{self, Event};
use s3glob::spawn::StoppableWork;
use tokio::sync::mpsc::{UnboundedReceiver, unbounded_channel};

/// How long one look for a key lasts, and so at most the wait for the end of
/// the thread, unless crossterm waits for the rest of a key or of a paste. That
/// holds up [`Reader::stop`], and so lending the terminal, for as long as the rest
/// takes. A key ends the look at once.
const LOOK_FOR: Duration = Duration::from_millis(100);

/// How long a look for what crossterm has read already lasts. With no time at all
/// it says that there is nothing, whatever it has.
const LAST_LOOK: Duration = Duration::from_millis(20);

/// How many events may lie read in crossterm, which reads as many bytes at once.
const READ_AT_ONCE: usize = 1024;

/// Dropping it ends the thread too, which then reads nothing after the look it
/// is at.
pub(super) struct Reader {
    /// Closed by the end of the thread, or first of all when this is dropped, so
    /// that the thread can tell that from a stop.
    events: UnboundedReceiver<io::Result<Event>>,
    work: StoppableWork,
}

impl Reader {
    /// Must be called inside a tokio runtime, while nothing else reads the
    /// terminal.
    #[expect(
        clippy::disallowed_methods,
        reason = "the one reader: its thread can be waited for"
    )]
    pub(super) fn start() -> Self {
        Self::over(|wait| {
            Ok(if event::poll(wait)? {
                Some(event::read()?)
            } else {
                None
            })
        })
    }

    /// `next` waits for an event for as long as it is told.
    pub(super) fn over(
        mut next: impl FnMut(Duration) -> io::Result<Option<Event>> + Send + 'static,
    ) -> Self {
        let (read, events) = unbounded_channel();
        let work = StoppableWork::start(move |told_to_stop| {
            while !told_to_stop() {
                match next(LOOK_FOR) {
                    Ok(None) => {}
                    Ok(Some(event)) => {
                        if read.send(Ok(event)).is_err() {
                            return;
                        }
                    }
                    Err(e) => {
                        let _ = read.send(Err(e));
                        return;
                    }
                }
            }
            // What was typed until now, and not what will be; but nothing for a
            // reader that was dropped: that is the next program's.
            for _ in 0..READ_AT_ONCE {
                if read.is_closed() {
                    return;
                }
                let Some(last) = next(LAST_LOOK).transpose() else {
                    return;
                };
                let failed = last.is_err();
                if read.send(last).is_err() || failed {
                    return;
                }
            }
        });
        Reader { events, work }
    }

    /// Have the thread end, and wait until it has: from then on nothing of this
    /// reads the terminal. What it read and nobody took is returned, in its
    /// order. If this is dropped before it is over, the thread still ends, but
    /// unseen.
    pub(super) async fn stop(&mut self) -> Vec<io::Result<Event>> {
        self.work.stop().await;
        std::iter::from_fn(|| self.events.try_recv().ok()).collect()
    }
}

/// Every event, and then an error: only one, or a panic, ends the thread while
/// this is polled.
impl Stream for Reader {
    type Item = io::Result<Event>;

    fn poll_next(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        let ended = || Err(io::Error::other("s3glob stopped reading the terminal"));
        self.events
            .poll_recv(cx)
            .map(|event| Some(event.unwrap_or_else(ended)))
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;
    use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};

    use futures_util::stream::StreamExt as _;

    use super::*;

    fn resize(n: usize) -> Event {
        Event::Resize(u16::try_from(n).unwrap(), 0)
    }

    /// Once `stop` is over nothing is read any more, though a look had begun;
    /// and what was read before is taken or returned, each once, in its order.
    #[tokio::test]
    async fn a_reader_that_was_stopped_reads_no_more() {
        let (looks, inside) = (
            Arc::new(AtomicUsize::new(0)),
            Arc::new(AtomicBool::new(false)),
        );
        let seen = (Arc::clone(&looks), Arc::clone(&inside));
        let mut reader = Reader::over(move |wait| {
            let (looks, inside) = &seen;
            inside.store(true, Ordering::SeqCst);
            let n = looks.fetch_add(1, Ordering::SeqCst);
            // Two come at once, then the look is long; and at the stop two more
            // lie there.
            if n >= 2 && wait == LOOK_FOR {
                std::thread::sleep(Duration::from_millis(50));
            }
            inside.store(false, Ordering::SeqCst);
            // As crossterm, which in no time finds nothing.
            Ok((n < 5 && !wait.is_zero()).then(|| resize(n)))
        });
        let first = reader.next().await.unwrap().unwrap();
        while looks.load(Ordering::SeqCst) < 3 {
            tokio::task::yield_now().await;
        }
        let rest = reader.stop().await;
        let ended_after = looks.load(Ordering::SeqCst);
        assert!(!inside.load(Ordering::SeqCst));
        let all: Vec<Event> = std::iter::once(first)
            .chain(rest.into_iter().map(Result::unwrap))
            .collect();
        assert_eq!(all, [0, 1, 2, 3, 4].map(resize));
        tokio::time::sleep(Duration::from_millis(100)).await;
        assert_eq!(looks.load(Ordering::SeqCst), ended_after);
        assert!(reader.stop().await.is_empty());
    }

    /// Once dropped, it reads nothing after the look it is at.
    #[tokio::test]
    async fn a_reader_that_was_dropped_ends_with_its_look() {
        let looks = Arc::new(AtomicUsize::new(0));
        let seen = Arc::clone(&looks);
        let (ended, end) = std::sync::mpsc::channel::<()>();
        let (look, looking) = std::sync::mpsc::channel();
        let mut looking = Some(looking);
        let reader = Reader::over(move |_| {
            let _ends_with_the_thread = &ended;
            seen.fetch_add(1, Ordering::SeqCst);
            // The first look lasts until the reader has been dropped.
            if let Some(looking) = looking.take() {
                let _: Result<(), _> = looking.recv();
            }
            Ok(None)
        });
        while looks.load(Ordering::SeqCst) == 0 {
            tokio::task::yield_now().await;
        }
        drop(reader);
        look.send(()).unwrap();
        // An error is that the thread has let go of its end.
        let thread = end.recv_timeout(Duration::from_secs(10));
        assert_eq!(thread, Err(std::sync::mpsc::RecvTimeoutError::Disconnected));
        assert_eq!(looks.load(Ordering::SeqCst), 1);
    }

    /// An error, and a panic of the thread, are the last thing read.
    #[tokio::test]
    async fn a_reader_that_fails_says_so() {
        for panics in [false, true] {
            let mut n = 0;
            let mut reader = Reader::over(move |_| {
                n += 1;
                if n == 1 {
                    return Ok(Some(resize(1)));
                }
                assert!(!panics, "the reader's own fault");
                Err(io::Error::other("no terminal"))
            });
            assert_eq!(reader.next().await.unwrap().unwrap(), resize(1));
            let error = reader.next().await.unwrap().unwrap_err().to_string();
            let says = if panics {
                "s3glob stopped reading the terminal"
            } else {
                "no terminal"
            };
            assert_eq!(error, says);
        }
    }
}
