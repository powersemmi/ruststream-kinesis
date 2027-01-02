//! An envelope as the broker's table of read streams holds it, beside envelopes of other types.
//!
//! The default publisher writes each stream the way the subscription reading it reads, and which
//! envelope that is depends on a subscription that opens at runtime, so the table holds a value
//! that names the envelope instead of its type. The broker's own envelope is written through the
//! publisher's type parameter and each built-in one by its variant, by a direct call. An envelope
//! of the service's own is held by the subscription's value of it, behind a pointer.

use std::any::{Any, TypeId};
use std::fmt;

use ruststream::BytesMut;
#[cfg(feature = "testing")]
use ruststream::HeaderMap;

#[cfg(feature = "cbor")]
use ruststream::codec::CborCodec;
#[cfg(feature = "json")]
use ruststream::codec::JsonCodec;
#[cfg(feature = "msgpack")]
use ruststream::codec::MsgpackCodec;

#[cfg(any(feature = "json", feature = "cbor", feature = "msgpack"))]
use super::Framed;
#[cfg(feature = "testing")]
use super::{Body, MalformedHeaders};
use super::{ChooseEnvelope, Envelope, EnvelopeError, EnvelopeHeaders, NoOp, Rsk};

/// [`Envelope`] without the parts a pointer cannot hold: its value writes a stream whose type the
/// broker's table does not name.
pub(crate) trait Wire: Send + Sync {
    /// [`Envelope::seal`].
    fn seal(
        &self,
        headers: EnvelopeHeaders<'_>,
        payload: BytesMut,
    ) -> Result<Vec<u8>, EnvelopeError>;

    /// [`Envelope::CARRIES_HEADERS`].
    fn carries_headers(&self) -> bool;

    /// [`Envelope::body`], which the in-process log reads a record back with.
    #[cfg(feature = "testing")]
    fn body(&self, record: &[u8]) -> Body;

    /// [`Envelope::read_headers`], which the in-process log reads a record back with.
    #[cfg(feature = "testing")]
    fn read_headers(
        &self,
        record: &[u8],
        body: &Body,
        headers: &mut HeaderMap,
    ) -> Result<(), MalformedHeaders>;
}

impl<Env: Envelope> Wire for Env {
    fn seal(
        &self,
        headers: EnvelopeHeaders<'_>,
        payload: BytesMut,
    ) -> Result<Vec<u8>, EnvelopeError> {
        Envelope::seal(self, headers, payload)
    }

    fn carries_headers(&self) -> bool {
        Env::CARRIES_HEADERS
    }

    #[cfg(feature = "testing")]
    fn body(&self, record: &[u8]) -> Body {
        Envelope::body(self, record)
    }

    #[cfg(feature = "testing")]
    fn read_headers(
        &self,
        record: &[u8],
        body: &Body,
        headers: &mut HeaderMap,
    ) -> Result<(), MalformedHeaders> {
        Envelope::read_headers(self, record, body, headers)
    }
}

/// The envelope a subscription recorded for the stream it reads.
#[derive(Clone, Copy)]
pub(crate) enum Framing {
    /// The broker's own envelope, whatever its type.
    Own,
    Rsk,
    NoOp,
    #[cfg(feature = "json")]
    FramedJson,
    #[cfg(feature = "cbor")]
    FramedCbor,
    #[cfg(feature = "msgpack")]
    FramedMsgpack,
    /// An envelope of the service's own, with the subscription's value of it.
    Service(&'static dyn Wire),
}

impl fmt::Debug for Framing {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(match self {
            Self::Own => "Own",
            Self::Rsk => "Rsk",
            Self::NoOp => "NoOp",
            #[cfg(feature = "json")]
            Self::FramedJson => "FramedJson",
            #[cfg(feature = "cbor")]
            Self::FramedCbor => "FramedCbor",
            #[cfg(feature = "msgpack")]
            Self::FramedMsgpack => "FramedMsgpack",
            Self::Service(_) => "Service",
        })
    }
}

/// Runs `$call` on the envelope behind `$framing`, the broker's own being `$own`: by type, and
/// through [`Wire`] for one of the service's own.
macro_rules! dispatch {
    ($framing:expr, $own:expr, $envelope:ident => $call:expr) => {
        match $framing {
            $crate::envelope::Framing::Own => {
                let $envelope = $own;
                $call
            }
            $crate::envelope::Framing::Rsk => {
                let $envelope = &$crate::envelope::Rsk;
                $call
            }
            $crate::envelope::Framing::NoOp => {
                let $envelope = &$crate::envelope::NoOp;
                $call
            }
            #[cfg(feature = "json")]
            $crate::envelope::Framing::FramedJson => {
                let $envelope = &$crate::envelope::Framed::new(::ruststream::codec::JsonCodec);
                $call
            }
            #[cfg(feature = "cbor")]
            $crate::envelope::Framing::FramedCbor => {
                let $envelope = &$crate::envelope::Framed::new(::ruststream::codec::CborCodec);
                $call
            }
            #[cfg(feature = "msgpack")]
            $crate::envelope::Framing::FramedMsgpack => {
                let $envelope = &$crate::envelope::Framed::new(::ruststream::codec::MsgpackCodec);
                $call
            }
            $crate::envelope::Framing::Service(service) => {
                let $envelope = service;
                $call
            }
        }
    };
}

pub(crate) use dispatch;

impl Framing {
    /// How the table holds `envelope`, which a subscription naming `Named` reads in on a broker
    /// whose own envelope is `Own`.
    ///
    /// A subscription that names none reads the broker's value. A service's own envelope is held
    /// by the subscription's value even when the broker has one of the same type: two values of
    /// one type may write differently.
    pub(crate) fn of<Own: Envelope, Named: ChooseEnvelope<Own>>(envelope: &Named::Chosen) -> Self {
        if Named::declared().is_none() {
            return Self::Own;
        }
        let any: &dyn Any = envelope;
        let built_in = if any.is::<Rsk>() {
            Some(Self::Rsk)
        } else if any.is::<NoOp>() {
            Some(Self::NoOp)
        } else {
            Self::framed(any)
        };
        match built_in {
            Some(_) if TypeId::of::<Named::Chosen>() == TypeId::of::<Own>() => Self::Own,
            Some(framing) => framing,
            // Leaked so `Framing` is `Copy`: one value for every opening of a subscription with
            // an envelope of its own, which lives as long as the process. An opening that failed
            // leaves its value too.
            None => Self::Service(Box::leak(Box::new(envelope.clone()))),
        }
    }

    /// The variant of a framed envelope over one of the framework's codecs.
    // Without a codec feature there is no such variant, and nothing reads the value.
    #[cfg_attr(
        not(any(feature = "json", feature = "cbor", feature = "msgpack")),
        allow(unused_variables)
    )]
    fn framed(any: &dyn Any) -> Option<Self> {
        #[cfg(feature = "json")]
        if any.is::<Framed<JsonCodec>>() {
            return Some(Self::FramedJson);
        }
        #[cfg(feature = "cbor")]
        if any.is::<Framed<CborCodec>>() {
            return Some(Self::FramedCbor);
        }
        #[cfg(feature = "msgpack")]
        if any.is::<Framed<MsgpackCodec>>() {
            return Some(Self::FramedMsgpack);
        }
        None
    }

    /// Whether the envelope behind this framing, the broker's own being `own`, carries headers.
    pub(crate) fn carries_headers<Own: Envelope>(self, own: &Own) -> bool {
        dispatch!(self, own, envelope => Wire::carries_headers(envelope))
    }
}

#[cfg(test)]
mod tests {
    use ruststream::HeaderMap;

    use super::super::{Body, Inherit, MalformedHeaders};
    use super::*;

    #[derive(Clone)]
    struct Custom;

    impl Envelope for Custom {
        const NAME: &'static str = "custom";

        fn seal(
            &self,
            headers: EnvelopeHeaders<'_>,
            payload: BytesMut,
        ) -> Result<Vec<u8>, EnvelopeError> {
            Envelope::seal(&NoOp, headers, payload)
        }

        fn body(&self, record: &[u8]) -> Body {
            Envelope::body(&NoOp, record)
        }

        fn read_headers(
            &self,
            record: &[u8],
            body: &Body,
            headers: &mut HeaderMap,
        ) -> Result<(), MalformedHeaders> {
            Envelope::read_headers(&NoOp, record, body, headers)
        }
    }

    #[test]
    fn a_table_entry_names_the_envelope_and_answers_for_it() {
        use Framing as F;

        assert!(matches!(F::of::<Rsk, Rsk>(&Rsk), F::Own));
        assert!(matches!(F::of::<NoOp, NoOp>(&NoOp), F::Own));
        assert!(matches!(F::of::<Rsk, NoOp>(&NoOp), F::NoOp));
        assert!(matches!(F::of::<NoOp, Rsk>(&Rsk), F::Rsk));
        assert!(matches!(F::of::<Custom, Inherit>(&Custom), F::Own));
        assert!(matches!(F::of::<Custom, Custom>(&Custom), F::Service(_)));
        assert!(matches!(F::of::<Rsk, Custom>(&Custom), F::Service(_)));
        assert!(!F::NoOp.carries_headers(&Rsk));
        assert!(F::Rsk.carries_headers(&NoOp));
        assert!(!F::Own.carries_headers(&NoOp));
        assert!(F::of::<Rsk, Custom>(&Custom).carries_headers(&NoOp));
    }

    #[cfg(feature = "json")]
    #[test]
    fn a_framed_envelope_is_held_by_its_codec() {
        let framing = Framing::of::<Rsk, Framed<JsonCodec>>(&Framed::new(JsonCodec));
        assert!(matches!(framing, Framing::FramedJson));
        assert!(framing.carries_headers(&NoOp));
    }
}
