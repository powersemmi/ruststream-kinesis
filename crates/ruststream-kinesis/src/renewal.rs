//! Keeping a shard's lease for as long as its reader holds the shard, waits included.
//!
//! A reader renews its lease between reads, and it also waits: for room in the subscription's
//! channel when the consumer is slower than the shard, and for its deliveries to settle before it
//! closes a finished shard. A wait longer than the lease would hand the shard to another instance
//! while this one still holds records of it, so every wait goes through [`LeaseKeeper`], which
//! renews on the same cadence while it waits. A lost lease ends the reading at once: the shard's
//! gate moves on, so what the reader queued is dropped on its way out and nothing it handed out
//! checkpoints any more.

use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Duration;

use tokio::sync::mpsc::{self, error::TrySendError};
use tokio::time::{Instant, sleep_until};

use crate::lease::{LeaseKey, LeaseStore};

/// How long a lease is valid without renewal.
pub(crate) const LEASE_TTL: Duration = Duration::from_secs(10);
/// How often a held lease is renewed: well inside [`LEASE_TTL`], so one slow renewal does not
/// lose it.
pub(crate) const RENEW_EVERY: Duration = Duration::from_secs(3);

/// The lease is another owner's now, or the store cannot say it is still this one's.
#[derive(Debug)]
pub(crate) struct Lost;

/// Why a send through [`LeaseKeeper::send`] did not deliver.
#[derive(Debug)]
pub(crate) enum Halt {
    /// The subscription closed its channel.
    Closed,
    /// The lease was lost while the reader waited for room.
    Lost,
}

/// One reading's hold on its shard: the lease, when it was last renewed, and the shard's delivery
/// gate, which a lost lease moves on.
pub(crate) struct LeaseKeeper<'a> {
    store: &'a dyn LeaseStore,
    lease: &'a LeaseKey,
    owner: &'a str,
    gate: &'a AtomicU64,
    renewed: Instant,
}

impl<'a> LeaseKeeper<'a> {
    /// Starts keeping a lease the caller has just acquired.
    pub(crate) fn new(
        store: &'a dyn LeaseStore,
        lease: &'a LeaseKey,
        owner: &'a str,
        gate: &'a AtomicU64,
    ) -> Self {
        Self {
            store,
            lease,
            owner,
            gate,
            renewed: Instant::now(),
        }
    }

    /// The store the lease lives in.
    pub(crate) const fn store(&self) -> &'a dyn LeaseStore {
        self.store
    }

    /// Renews the lease once the cadence asks for it.
    ///
    /// # Errors
    ///
    /// [`Lost`] when the store refuses the renewal or fails to answer: the reader stops without
    /// checkpointing, and the shard's next owner replays from the last checkpoint.
    pub(crate) async fn renew_if_due(&mut self) -> Result<(), Lost> {
        if self.renewed.elapsed() >= RENEW_EVERY {
            self.renew().await
        } else {
            Ok(())
        }
    }

    /// Sends `item` once the channel has room, renewing the lease while it waits.
    ///
    /// A channel with room takes the item at once, at the cost of a plain send; only a full one
    /// arms the renewal timer. `Ok(None)` is a delivered item. A full channel also watches
    /// `interrupts`: what arrives there ends the wait and comes back with the undelivered item.
    ///
    /// # Errors
    ///
    /// [`Halt::Closed`] when the subscription is gone, and [`Halt::Lost`] when the lease was lost
    /// while waiting. Either way the item is dropped.
    ///
    /// # Cancel safety
    ///
    /// Cancelling drops the item undelivered and never a delivery already in the channel; the
    /// reservation the wait holds is given back.
    pub(crate) async fn send<T, I>(
        &mut self,
        out: &mpsc::Sender<T>,
        item: T,
        interrupts: &mut mpsc::UnboundedReceiver<I>,
    ) -> Result<Option<(I, T)>, Halt> {
        let permit = match out.try_reserve() {
            Ok(permit) => permit,
            Err(TrySendError::Closed(())) => return Err(Halt::Closed),
            Err(TrySendError::Full(())) => loop {
                tokio::select! {
                    // An interrupt wins over room: what it asks for may make the item stale.
                    // Room wins over a renewal that falls due in the same instant: the renewal
                    // is not late until the lease runs out, and the next wait renews it.
                    biased;
                    Some(interrupt) = interrupts.recv() => return Ok(Some((interrupt, item))),
                    permit = out.reserve() => break permit.map_err(|_| Halt::Closed)?,
                    () = sleep_until(self.renewed + RENEW_EVERY) => {
                        self.renew().await.map_err(|Lost| Halt::Lost)?;
                    }
                }
            },
        };
        permit.send(item);
        Ok(None)
    }

    async fn renew(&mut self) -> Result<(), Lost> {
        let held = self.store.renew(self.lease, self.owner, LEASE_TTL).await;
        if matches!(held, Ok(true)) {
            self.renewed = Instant::now();
            Ok(())
        } else {
            // Refused or unanswered. The new owner reads from the last checkpoint: what this
            // reading queued is dropped on its way out, and what it handed out no longer
            // checkpoints.
            self.gate.fetch_add(1, Ordering::Release);
            Err(Lost)
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::lease::MemoryLeaseStore;

    fn lease() -> LeaseKey {
        LeaseKey::new("orders", "shard-0")
    }

    /// Interrupts nobody sends.
    fn silent() -> mpsc::UnboundedReceiver<()> {
        mpsc::unbounded_channel().1
    }

    /// An interrupt ends a wait for room and hands the item back undelivered.
    #[tokio::test(start_paused = true)]
    async fn an_interrupt_ends_a_wait_for_room() {
        let store = MemoryLeaseStore::new();
        let key = lease();
        let gate = AtomicU64::new(0);
        assert!(store.acquire(&key, "a", LEASE_TTL).await.expect("acquire"));
        let (out, mut rx) = mpsc::channel(1);
        out.send(0).await.expect("room for the first item");
        let mut keeper = LeaseKeeper::new(&store, &key, "a", &gate);
        let (interrupts, mut incoming) = mpsc::unbounded_channel();
        interrupts.send("seek").expect("the receiver is alive");

        let handed_back = keeper.send(&out, 1, &mut incoming).await;

        assert!(matches!(handed_back, Ok(Some(("seek", 1)))));
        assert_eq!(rx.recv().await, Some(0));
        assert!(rx.try_recv().is_err(), "the item was not delivered");
    }

    /// A full channel does not let the lease lapse: the wait renews it on the cadence, and the
    /// item goes out once the consumer makes room.
    #[tokio::test(start_paused = true)]
    async fn a_wait_for_room_renews_the_lease() {
        let store = MemoryLeaseStore::new();
        let key = lease();
        let gate = AtomicU64::new(0);
        assert!(store.acquire(&key, "a", LEASE_TTL).await.expect("acquire"));
        let (out, mut rx) = mpsc::channel(1);
        out.send(0).await.expect("room for the first item");
        let mut keeper = LeaseKeeper::new(&store, &key, "a", &gate);
        let before = keeper.renewed;

        let consumer = async move {
            tokio::time::sleep(RENEW_EVERY * 3 + RENEW_EVERY / 2).await;
            rx.recv().await.expect("the first item");
            rx.recv().await.expect("the second item")
        };
        let (_interrupts, mut none) = mpsc::unbounded_channel::<()>();
        let (sent, second) = tokio::join!(keeper.send(&out, 1, &mut none), consumer);

        assert!(sent.is_ok(), "the item goes out once there is room");
        assert_eq!(second, 1);
        assert!(
            keeper.renewed >= before + RENEW_EVERY * 3,
            "the lease was renewed while the reader waited",
        );
        assert_eq!(
            gate.load(Ordering::Acquire),
            0,
            "a kept lease drops nothing"
        );
    }

    /// A lease another owner took ends the wait: the item is dropped, and the gate moves on so
    /// what was queued before is dropped too.
    #[tokio::test(start_paused = true)]
    async fn a_lease_lost_while_waiting_ends_the_reading() {
        let store = MemoryLeaseStore::new();
        let key = lease();
        let gate = AtomicU64::new(0);
        assert!(
            store
                .acquire(&key, "a", Duration::ZERO)
                .await
                .expect("acquire")
        );
        assert!(store.acquire(&key, "b", LEASE_TTL).await.expect("steal"));
        let (out, _rx) = mpsc::channel(1);
        out.send(0).await.expect("room for the first item");
        let mut keeper = LeaseKeeper::new(&store, &key, "a", &gate);

        assert!(matches!(
            keeper.send(&out, 1, &mut silent()).await,
            Err(Halt::Lost)
        ));
        assert_eq!(
            gate.load(Ordering::Acquire),
            1,
            "the queued deliveries are stale"
        );
    }

    /// A closed subscription ends the send at once, whether the channel had room or not.
    #[tokio::test(start_paused = true)]
    async fn a_closed_channel_ends_the_send() {
        let store = MemoryLeaseStore::new();
        let key = lease();
        let gate = AtomicU64::new(0);
        let mut keeper = LeaseKeeper::new(&store, &key, "a", &gate);
        let (out, rx) = mpsc::channel(1);
        out.send(0).await.expect("room for the first item");

        let mut none = silent();
        let closing = async move {
            tokio::time::sleep(RENEW_EVERY / 2).await;
            drop(rx);
        };
        let (full, ()) = tokio::join!(keeper.send(&out, 1, &mut none), closing);
        assert!(
            matches!(full, Err(Halt::Closed)),
            "a wait ends when the channel closes"
        );
        assert!(matches!(
            keeper.send(&out, 2, &mut silent()).await,
            Err(Halt::Closed)
        ));
    }

    /// The cadence renews a held lease and reports a lost one.
    #[tokio::test(start_paused = true)]
    async fn the_cadence_renews_a_held_lease_and_reports_a_lost_one() {
        let store = MemoryLeaseStore::new();
        let key = lease();
        let gate = AtomicU64::new(0);
        assert!(store.acquire(&key, "a", LEASE_TTL).await.expect("acquire"));
        let mut keeper = LeaseKeeper::new(&store, &key, "a", &gate);
        let before = keeper.renewed;

        assert!(keeper.renew_if_due().await.is_ok());
        assert_eq!(
            keeper.renewed, before,
            "nothing is renewed before it is due"
        );
        tokio::time::advance(RENEW_EVERY).await;
        assert!(keeper.renew_if_due().await.is_ok());
        assert!(keeper.renewed > before, "a due lease is renewed");

        store.release(&key, "a").await.expect("release");
        tokio::time::advance(RENEW_EVERY).await;
        assert!(
            keeper.renew_if_due().await.is_err(),
            "a released lease is lost"
        );
        assert_eq!(gate.load(Ordering::Acquire), 1);
    }
}
