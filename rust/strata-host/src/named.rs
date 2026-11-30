//! Settings that name one of a set of values (a thread state, a memory
//! index's kind), read in any case, as .NET's configuration binds an enum:
//! `completed`, `Completed` and `COMPLETED` are one state. An unknown name
//! fails when the settings are read, with the field and the names it takes.

use std::fmt;

use datalium_strata::store::ThreadState;
use datalium_strata_memory::TlsMode;
use serde::de::{self, Deserializer, SeqAccess, Visitor};

use crate::settings::MemoryIndexKind;

/// `#[serde(deserialize_with = "named::thread_states")]`, for
/// `retention.states`: a list of thread state names.
pub(crate) fn thread_states<'de, D: Deserializer<'de>>(
    deserializer: D,
) -> Result<Vec<ThreadState>, D::Error> {
    struct States;

    impl<'de> Visitor<'de> for States {
        type Value = Vec<ThreadState>;

        fn expecting(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
            formatter.write_str("a list of thread states, such as [\"completed\", \"ended\"]")
        }

        fn visit_seq<A: SeqAccess<'de>>(self, mut names: A) -> Result<Self::Value, A::Error> {
            let mut states = Vec::new();
            while let Some(name) = names.next_element::<String>()? {
                states.push(thread_state(&name).map_err(de::Error::custom)?);
            }
            Ok(states)
        }
    }

    deserializer.deserialize_seq(States)
}

/// The state `name` names, in any case.
pub(crate) fn thread_state(name: &str) -> Result<ThreadState, String> {
    ThreadState::ALL
        .into_iter()
        .find(|state| state.as_str().eq_ignore_ascii_case(name.trim()))
        .ok_or_else(|| {
            let known: Vec<&str> = ThreadState::ALL
                .iter()
                .map(|state| state.as_str())
                .collect();
            format!(
                "retention.states: '{name}' is not a thread state: use {}",
                known.join(", ")
            )
        })
}

/// `#[serde(deserialize_with = "named::memory_index_kind")]`, for
/// `memory.index.kind`.
pub(crate) fn memory_index_kind<'de, D: Deserializer<'de>>(
    deserializer: D,
) -> Result<MemoryIndexKind, D::Error> {
    struct Kind;

    impl Visitor<'_> for Kind {
        type Value = MemoryIndexKind;

        fn expecting(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
            formatter.write_str("a memory index kind: none or hnsw")
        }

        fn visit_str<E: de::Error>(self, name: &str) -> Result<Self::Value, E> {
            MemoryIndexKind::parse(name).ok_or_else(|| {
                E::custom(format!(
                    "memory.index.kind: '{name}' is not a memory index kind: use none or hnsw"
                ))
            })
        }
    }

    deserializer.deserialize_str(Kind)
}

/// `#[serde(deserialize_with = "named::tls_mode")]`, for `postgres.tls.mode`
/// and `redis.tls.mode`: `require`, `verify-ca` or `verify-full`, in any case,
/// with or without the dash (`VerifyFull`, as .NET writes Npgsql's modes).
pub(crate) fn tls_mode<'de, D: Deserializer<'de>>(deserializer: D) -> Result<TlsMode, D::Error> {
    struct Mode;

    impl Visitor<'_> for Mode {
        type Value = TlsMode;

        fn expecting(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
            formatter.write_str("a TLS mode: require, verify-ca or verify-full")
        }

        fn visit_str<E: de::Error>(self, name: &str) -> Result<Self::Value, E> {
            tls_mode_named(name).ok_or_else(|| {
                E::custom(format!(
                    "tls.mode: '{name}' is not a TLS mode: use require, verify-ca or verify-full"
                ))
            })
        }
    }

    deserializer.deserialize_str(Mode)
}

/// The mode `name` names, in any case, with or without its dash.
pub(crate) fn tls_mode_named(name: &str) -> Option<TlsMode> {
    let plain: String = name
        .trim()
        .chars()
        .filter(|c| !matches!(c, '-' | '_'))
        .collect::<String>()
        .to_ascii_lowercase();
    match plain.as_str() {
        "require" => Some(TlsMode::Require),
        "verifyca" => Some(TlsMode::VerifyCa),
        "verifyfull" => Some(TlsMode::VerifyFull),
        _ => None,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_thread_state_is_read_in_any_case() {
        assert_eq!(thread_state("completed"), Ok(ThreadState::Completed));
        assert_eq!(thread_state("Completed"), Ok(ThreadState::Completed));
        assert_eq!(thread_state(" ENDED "), Ok(ThreadState::Ended));
        assert_eq!(
            thread_state("finished"),
            Err("retention.states: 'finished' is not a thread state: use interrupted, failed, cancelled, resumed, completed, ended, running".to_string())
        );
    }

    #[test]
    fn a_tls_mode_is_read_in_any_case_with_or_without_its_dash() {
        assert_eq!(tls_mode_named("verify-full"), Some(TlsMode::VerifyFull));
        assert_eq!(tls_mode_named("VerifyCA"), Some(TlsMode::VerifyCa));
        assert_eq!(tls_mode_named(" REQUIRE "), Some(TlsMode::Require));
        assert_eq!(tls_mode_named("prefer"), None);
        assert_eq!(tls_mode_named("disable"), None);
    }
}
