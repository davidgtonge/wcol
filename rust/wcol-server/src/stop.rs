//! Why a query stops before its end, which is said once, and who watches for it.

use std::sync::mpsc::{channel, Receiver, RecvTimeoutError};
use std::sync::OnceLock;
use std::thread;
use std::time::{Duration, Instant};

use wcol_data::error::{ErrorClass, WcolError, WcolResult};
use wcol_remote::stop::{Switch, Until, LOOK};

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Why {
    /// It took this long, which is the most it may.
    Late(Duration),
    /// Its client closed the connection it was asked on. One that closes only the half it sends on
    /// looks the same, and is taken to be gone too.
    Left,
    /// Its client asked for its end.
    Cancelled,
}

impl Why {
    fn error(self) -> WcolError {
        match self {
            Self::Late(most) => {
                let why = format!("stopped at its time limit of {} s", most.as_secs_f64());
                WcolError::new(ErrorClass::Refused, why)
            }
            Self::Left => WcolError::new(
                ErrorClass::Retryable,
                "its client closed the connection, or its half of it",
            ),
            Self::Cancelled => WcolError::new(ErrorClass::Retryable, "it was cancelled"),
        }
    }
}

/// Whether a query is to stop, and why: the first reason given.
#[derive(Debug, Default)]
pub struct Stop {
    flag: Switch,
    why: OnceLock<Why>,
}

impl Stop {
    pub fn set(&self, why: Why) {
        if self.why.set(why).is_ok() {
            self.flag.set();
        }
    }

    pub fn why(&self) -> Option<Why> {
        self.why.get().copied()
    }

    /// Why it is to stop, as an error.
    pub fn check(&self) -> WcolResult<()> {
        self.why().map_or(Ok(()), |why| Err(why.error()))
    }
}

/// A watch over a query while it works, which stops it in time.
pub struct Watch<'a> {
    stop: &'a Stop,
    /// How long its work may take in all.
    most: Option<Duration>,
    worked: Duration,
    is_gone: &'a (dyn Fn() -> bool + Sync),
}

impl<'a> Watch<'a> {
    /// Over what `stop` stops, once it has worked for `most`, or whoever wants it `is_gone`.
    pub fn new(
        stop: &'a Stop,
        most: Option<Duration>,
        is_gone: &'a (dyn Fn() -> bool + Sync),
    ) -> Self {
        Self {
            stop,
            most,
            worked: Duration::ZERO,
            is_gone,
        }
    }

    /// Whether the query is to stop, which it is too if whoever wants it is gone.
    pub fn is_over(&self) -> bool {
        if (self.is_gone)() {
            self.stop.set(Why::Left);
        }
        self.stop.why().is_some()
    }

    pub fn check(&self) -> WcolResult<()> {
        self.stop.check()
    }

    /// `work`, a part of the query's, given how long it is wanted: if it failed once it was
    /// stopped, for that reason.
    pub fn over<T>(&mut self, work: impl FnOnce(&Until) -> WcolResult<T>) -> WcolResult<T> {
        self.is_over();
        self.check()?;
        let began = Instant::now();
        let done = thread::scope(|scope| {
            let (_working, ended) = channel::<()>();
            let watch = &*self;
            (thread::Builder::new().spawn_scoped(scope, move || watch.until(&ended))).map_err(
                |why| {
                    let why = format!("start a query's watch: {why}");
                    WcolError::new(ErrorClass::Retryable, why)
                },
            )?;
            work(&watch.stop.flag.until())
        });
        self.worked += began.elapsed();
        done.map_err(|why| self.stop.check().err().unwrap_or(why))
    }

    /// Look until the work has `ended`, or is to stop.
    fn until(&self, ended: &Receiver<()>) {
        let began = Instant::now();
        loop {
            let left = (self.most).map(|most| most.saturating_sub(self.worked + began.elapsed()));
            if let (Some(most), Some(Duration::ZERO)) = (self.most, left) {
                return self.stop.set(Why::Late(most));
            }
            if self.is_over() {
                return;
            }
            let wait = left.map_or(LOOK, |left| left.min(LOOK));
            if ended.recv_timeout(wait) == Err(RecvTimeoutError::Disconnected) {
                return;
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use std::sync::atomic::{AtomicBool, Ordering};
    use std::thread;
    use std::time::Duration;

    use wcol_data::error::WcolResult;
    use wcol_remote::stop::Until;

    use super::{Stop, Watch, Why};

    fn until_stopped(until: &Until) -> WcolResult<()> {
        while !until.is_over() {
            thread::yield_now();
        }
        Err("it noticed".into())
    }

    #[test]
    fn the_first_reason_is_the_one_told() {
        let (stop, most) = (Stop::default(), Duration::from_millis(30));
        let mut watch = Watch::new(&stop, Some(most), &|| false);
        assert_eq!(watch.over(|_| Ok(1)).unwrap(), 1);
        let why = watch.over(until_stopped).unwrap_err();
        assert_eq!(why.as_str(), "stopped at its time limit of 0.03 s");
        stop.set(Why::Cancelled);
        assert_eq!(stop.why(), Some(Why::Late(most)));
        // Nothing more of it is begun.
        assert!(watch.over(|_| Ok(())).is_err());
    }

    #[test]
    fn all_its_parts_share_its_time() {
        let stop = Stop::default();
        let most = Duration::from_millis(60);
        let mut watch = Watch::new(&stop, Some(most), &|| false);
        let sleep = |_: &Until| {
            thread::sleep(Duration::from_millis(40));
            Ok(())
        };
        watch.over(sleep).unwrap();
        assert!(watch.over(until_stopped).is_err() && watch.worked < most * 2);
    }

    #[test]
    fn one_whose_client_leaves_stops() {
        let (stop, gone) = (Stop::default(), AtomicBool::new(false));
        let is_gone = || gone.load(Ordering::Relaxed);
        let mut watch = Watch::new(&stop, None, &is_gone);
        let left = watch.over(|until| {
            gone.store(true, Ordering::Relaxed);
            until_stopped(until)
        });
        assert!(left.is_err());
        assert_eq!(stop.why(), Some(Why::Left));
    }
}
