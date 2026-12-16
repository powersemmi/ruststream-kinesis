//! The imports a service on Kinesis writes every time, in one glob.
//!
//! The framework's own prelude, the broker, its subscription descriptor and the settings that
//! chain onto a mount site, its positions and seeker, the delivery context with the keys that
//! read it, and its publish policy with the settings that chain onto that and the per-message
//! steps that ride the publish builder.
//!
//! A service writes two kinds of file, and they import different things. A handler body names
//! only what it needs of the framework (`use ruststream::prelude::*`) and bounds an injected
//! publisher with a capability trait, so it never learns which broker it runs on. The file that
//! mounts those handlers imports this glob, where the broker's policies and context keys carry
//! their concept name with the prefix stripped - [`Publish`] here - so a mount site reads the
//! same on every broker; each prefixed original stays at the crate root, for a file that mounts
//! two brokers and has to say which [`Publish`] it means.
//!
//! The one handler body that imports this glob is the one that names a per-message setting: it
//! takes [`partition_key`](KinesisPublishSteps::partition_key) from here and bounds its slot as
//! `Out<impl Publisher<Options = KinesisPublishOptions>, Marker>`, which says in the signature
//! that the body runs on Kinesis.
//!
//! # Examples
//!
//! ```
//! # mod demo {
//! use std::time::Duration;
//!
//! use ruststream_kinesis::prelude::*;
//! use serde::{Deserialize, Serialize};
//!
//! #[derive(Deserialize)]
//! struct Order {
//!     id: u64,
//! }
//!
//! #[derive(Serialize, Outgoing)]
//! #[outgoing(name = "receipts")]
//! struct Receipt {
//!     order: u64,
//! }
//!
//! #[subscriber(KinesisStream::new("orders").poll_interval(Duration::from_millis(500)), reply)]
//! async fn confirm(order: &Order, Ctx(at): Ctx<Position>) -> Receipt {
//!     tracing::info!(order.id, position = ?at, "confirmed");
//!     Receipt { order: order.id }
//! }
//!
//! #[ruststream::app]
//! fn app() -> impl App {
//!     RustStream::new(AppInfo::new("orders", "0.1.0")).with_broker(KinesisBroker::new(), |b| {
//!         b.include(confirm).out_reply(Publish::default())
//!     })
//! }
//! # }
//! # fn main() {}
//! ```

pub use ruststream::prelude::*;

// `Partitioned` is implemented here but stays out: the core surfaces `partition_key` through
// `IncomingMessage`'s defaulted method, so re-exporting the trait makes the natural call ambiguous.
pub use ruststream::{Positioned, Seeker};

pub use crate::broker::KinesisBroker;
pub use crate::context::{KinesisBatchContext, KinesisContext, Position, SeekHandle};
#[cfg(feature = "dynamodb-lease")]
pub use crate::dynamo::DynamoLeaseStore;
pub use crate::fan_out::{ConsumerName, KinesisFanOut};
pub use crate::message::KinesisPosition;
// The options type keeps its prefix: it is not a policy or a context key but the name a handler
// body writes in its own bound (`Out<impl Publisher<Options = KinesisPublishOptions>, Marker>`),
// and that body says which broker it is tied to.
pub use crate::envelope::{Envelope, Framed, NoOp, Rsk};
pub use crate::publisher::{
    KinesisPublish as Publish, KinesisPublishOptions, KinesisPublishSettings, KinesisPublishSteps,
};
pub use crate::stream::{KinesisEnvelopeExt, KinesisStream, KinesisSubscriberExt};
pub use crate::subscriber::KinesisSeeker;
