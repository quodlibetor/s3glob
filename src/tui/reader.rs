//! What the start screen reads the terminal through (ARCHITECTURE.md § The
//! start screen § Connecting, and why it fails).
//!
//! crossterm's `EventStream` reads in a thread that can't be waited for, so
//! nothing says when a program that the terminal is lent to has it alone. A
//! [`Reader`] has one that has ended once [`Reader::stop`] is over.

use std::io;
use std::pin::Pin;
use std::task::{Context, Poll};
use std::time::Duration;

use futures_util::stream::Stream;
use ratatui::crossterm::event::{self, Event};
use s3glob::spawn::StoppableWork;
use tokio::sync::mpsc::{UnboundedReceiver, unbounded_channel};

/// How long one look for a key lasts, and so at most the wait for the end of
/// the thread, unless crossterm waits for the rest of a key.
const LOOK_FOR: Duration = Duration::from_millis(20);

/// How many events may lie read in crossterm, which reads as many bytes at once.
const READ_AT_ONCE: usize = 1024;

pub(super) struct Reader {
    work: StoppableWork,
    /// Closed only by the end of the thread.
    events: UnboundedReceiver<io::Result<Event>>,
}

impl Reader {
    /// Must be called inside a tokio runtime, while nothing else reads the
    /// terminal.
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
            // What was typed until now, and not what will be.
            for _ in 0..READ_AT_ONCE {
                let Some(last) = next(Duration::ZERO).transpose() else {
                    return;
                };
                let failed = last.is_err();
                if read.send(last).is_err() || failed {
                    return;
                }
            }
        });
        Reader { work, events }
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
            if n >= 2 && !wait.is_zero() {
                std::thread::sleep(Duration::from_millis(50));
            }
            inside.store(false, Ordering::SeqCst);
            Ok((n < 5).then(|| resize(n)))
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
