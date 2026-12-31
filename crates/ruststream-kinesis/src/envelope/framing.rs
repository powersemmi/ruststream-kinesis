//! An envelope as the broker's table of read streams holds it, beside envelopes of other types.
//!
//! The default publisher writes each stream the way the subscription reading it reads, and which
//! envelope that is depends on a subscription that opens at runtime, so the table holds a value
//! that names the envelope instead of its type. Every value it can hold is written by a direct
//! call: the broker's own envelope through the publisher's type parameter, and each built-in
//! envelope by its variant. An envelope that is neither, a service's own type on a subscription
//! of a broker with another envelope, is written only through a policy that names it.

use std::any::{Any, TypeId, type_name};

#[cfg(feature = "cbor")]
use ruststream::codec::CborCodec;
#[cfg(feature = "json")]
use ruststream::codec::JsonCodec;
#[cfg(feature = "msgpack")]
use ruststream::codec::MsgpackCodec;

#[cfg(any(feature = "json", feature = "cbor", feature = "msgpack"))]
use super::Framed;
use super::{Envelope, NoOp, Rsk};

/// The envelope a subscription recorded for the stream it reads.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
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
    /// A service's own envelope, by its type name, on a subscription of a broker with another
    /// one: the default publisher has no type to write it with.
    Unrouted(&'static str),
}

/// Runs `$call` on the envelope behind `$framing`, by type, the broker's own being `$own`; an
/// unrouted envelope answers `$refusal`.
macro_rules! dispatch {
    ($framing:expr, $own:expr, $envelope:ident => $call:expr, $unrouted:ident => $refusal:expr) => {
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
            $crate::envelope::Framing::Unrouted($unrouted) => $refusal,
        }
    };
}

pub(crate) use dispatch;

impl Framing {
    /// How the table holds `envelope` on a broker whose own envelope is `Own`.
    pub(crate) fn of<Own: Envelope, Env: Envelope>(envelope: &Env) -> Self {
        if TypeId::of::<Env>() == TypeId::of::<Own>() {
            return Self::Own;
        }
        let any: &dyn Any = envelope;
        if any.is::<Rsk>() {
            return Self::Rsk;
        }
        if any.is::<NoOp>() {
            return Self::NoOp;
        }
        #[cfg(feature = "json")]
        if any.is::<Framed<JsonCodec>>() {
            return Self::FramedJson;
        }
        #[cfg(feature = "cbor")]
        if any.is::<Framed<CborCodec>>() {
            return Self::FramedCbor;
        }
        #[cfg(feature = "msgpack")]
        if any.is::<Framed<MsgpackCodec>>() {
            return Self::FramedMsgpack;
        }
        Self::Unrouted(type_name::<Env>())
    }

    /// Whether the envelope behind this framing, the broker's own being `own`, carries headers.
    /// An unrouted one answers `true`: the default publisher refuses to write it.
    pub(crate) fn carries_headers<Own: Envelope>(self, own: &Own) -> bool {
        const fn answer<Env: Envelope>(_: &Env) -> bool {
            Env::CARRIES_HEADERS
        }
        dispatch!(self, own, envelope => answer(envelope), _unrouted => true)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[derive(Clone)]
    struct Custom;

    impl Envelope for Custom {
        const NAME: &'static str = "custom";

        fn seal(
            &self,
            headers: super::super::EnvelopeHeaders<'_>,
            payload: ruststream::BytesMut,
        ) -> Result<Vec<u8>, super::super::EnvelopeError> {
            NoOp.seal(headers, payload)
        }

        fn body(&self, record: &[u8]) -> super::super::Body {
            NoOp.body(record)
        }

        fn read_headers(
            &self,
            record: &[u8],
            body: &super::super::Body,
            headers: &mut ruststream::HeaderMap,
        ) -> Result<(), super::super::MalformedHeaders> {
            NoOp.read_headers(record, body, headers)
        }
    }

    #[test]
    fn a_table_entry_names_the_envelope_and_answers_for_it() {
        assert_eq!(Framing::of::<Rsk, _>(&Rsk), Framing::Own);
        assert_eq!(Framing::of::<NoOp, _>(&NoOp), Framing::Own);
        assert_eq!(Framing::of::<Rsk, _>(&NoOp), Framing::NoOp);
        assert_eq!(Framing::of::<NoOp, _>(&Rsk), Framing::Rsk);
        assert_eq!(Framing::of::<Custom, _>(&Custom), Framing::Own);
        assert!(matches!(
            Framing::of::<Rsk, _>(&Custom),
            Framing::Unrouted(name) if name.ends_with("Custom")
        ));
        assert!(!Framing::NoOp.carries_headers(&Rsk));
        assert!(Framing::Rsk.carries_headers(&NoOp));
        assert!(!Framing::Own.carries_headers(&NoOp));
    }

    #[cfg(feature = "json")]
    #[test]
    fn a_framed_envelope_is_held_by_its_codec() {
        assert_eq!(
            Framing::of::<Rsk, _>(&Framed::new(JsonCodec)),
            Framing::FramedJson
        );
        assert!(Framing::FramedJson.carries_headers(&NoOp));
    }
}
