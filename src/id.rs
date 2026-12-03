//! Identity types: [`RunId`], [`Seq`] and [`IdempotencyKey`] (design note, section 3).

use std::fmt;

use serde::{Deserialize, Serialize};

/// Names one run. Chosen by the caller, so that a retried "start" finds the same run.
///
/// 1 to 128 bytes, no `/` and no control character. The rule is checked when the id is
/// built and when it is deserialised.
///
/// ```
/// use rig_durable::RunId;
///
/// let id = RunId::new("chat-7/run-2").unwrap_err();
/// assert_eq!(id, rig_durable::RunIdError::ContainsSlash);
/// assert_eq!(RunId::new("r1").unwrap().as_str(), "r1");
/// ```
#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
#[serde(try_from = "String", into = "String")]
pub struct RunId(String);

/// Why a string is not a [`RunId`].
#[derive(Clone, Copy, Debug, PartialEq, Eq, thiserror::Error)]
#[non_exhaustive]
pub enum RunIdError {
    /// The id is empty.
    #[error("a run id cannot be empty")]
    Empty,
    /// The id is longer than [`RunId::MAX_LEN`] bytes.
    #[error("a run id is at most 128 bytes, this one is {0}")]
    TooLong(usize),
    /// The id contains `/`, which separates the parts of an [`IdempotencyKey`].
    #[error("a run id cannot contain '/'")]
    ContainsSlash,
    /// The id contains a control character, such as a line break: it is the head of an
    /// [`IdempotencyKey`], which tools put into headers and logs.
    #[error("a run id cannot contain a control character")]
    ControlCharacter,
}

impl RunId {
    /// The longest id, in bytes.
    pub const MAX_LEN: usize = 128;

    /// Checks `id` and wraps it.
    pub fn new(id: impl Into<String>) -> Result<Self, RunIdError> {
        let id = id.into();
        if id.is_empty() {
            Err(RunIdError::Empty)
        } else if id.len() > Self::MAX_LEN {
            Err(RunIdError::TooLong(id.len()))
        } else if id.contains('/') {
            Err(RunIdError::ContainsSlash)
        } else if id.chars().any(char::is_control) {
            Err(RunIdError::ControlCharacter)
        } else {
            Ok(Self(id))
        }
    }

    /// The id as a string slice.
    pub fn as_str(&self) -> &str {
        &self.0
    }
}

impl TryFrom<String> for RunId {
    type Error = RunIdError;

    fn try_from(id: String) -> Result<Self, Self::Error> {
        Self::new(id)
    }
}

impl From<RunId> for String {
    fn from(id: RunId) -> Self {
        id.0
    }
}

impl AsRef<str> for RunId {
    fn as_ref(&self) -> &str {
        &self.0
    }
}

impl fmt::Display for RunId {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.0)
    }
}

/// Position of an event in its run's log: 1, 2, 3, ... with no gaps.
/// [`Seq::ZERO`] means "before the first event".
#[derive(
    Clone, Copy, Debug, Default, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize,
)]
#[serde(transparent)]
pub struct Seq(u64);

impl Seq {
    /// Before the first event.
    pub const ZERO: Seq = Seq(0);

    /// The seq with number `n`.
    pub const fn new(n: u64) -> Self {
        Self(n)
    }

    /// The number of this seq.
    pub const fn get(self) -> u64 {
        self.0
    }

    /// The seq after this one.
    ///
    /// # Panics
    /// When the number overflows `u64`.
    #[must_use]
    pub const fn next(self) -> Self {
        Self(self.0 + 1)
    }
}

impl fmt::Display for Seq {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        self.0.fmt(f)
    }
}

/// Given to every tool call, and the same for every attempt of that call.
///
/// Display form: `{run}/{start}/{turn}/{index}`, at most 183 bytes. `start` is the run's
/// random start id from its `RunStarted`, so keys are unique across logs that use the
/// same run id and across a run id started again after `delete`. A tool finds it in its
/// [`ToolContext`](rig_core::tool::ToolContext) under
/// [`KEY`](rig_core::tool::ContextValue::KEY), `rig_durable.idempotency_key`.
///
/// **Stable.** The Display form, the context key and the JSON form do not change across
/// versions, so a newer build that runs a call again gives the key the first attempt
/// had. Fields are only ever added, and unknown fields are ignored when the key is read
/// from a context, so a tool built against an older version still reads it.
///
/// A key whose run id is not ASCII is not a valid HTTP header value
/// (`http::HeaderValue::from_str` refuses it), and some services cap idempotency keys at
/// 64 characters; a tool may then pass a hash of the Display form.
///
/// The key names one call, and two attempts of a call that is safe to repeat may run
/// at the same time: a worker frozen while it ran one can wake after another worker ran
/// the next. A call the model makes again after it was told that the first "may or may
/// not have taken effect" is a new call, with a new key, and may also meet a late first
/// call from a frozen worker (design note, section 26). The call's [`FencingToken`] lets
/// the outside system refuse that late call.
#[derive(Clone, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[non_exhaustive]
pub struct IdempotencyKey {
    /// The run of the call.
    pub run: RunId,
    /// The run's start id: 32 lowercase hex digits, from its
    /// [`RunStarted`](crate::RunStarted).
    pub start: String,
    /// `AgentRunStep::CallModel.turn` of the reply that made the call.
    pub turn: u32,
    /// Position of the call in the `CallTools` list of one `next_step()`.
    pub index: u32,
}

impl IdempotencyKey {
    /// The key of call `index` of the reply of `turn`, in the run `run` started as
    /// `start`. For tests of tools: the driver gives every call its key. `start` is not
    /// checked; the driver's is always 32 lowercase hex digits.
    pub fn new(run: RunId, start: impl Into<String>, turn: u32, index: u32) -> Self {
        Self {
            run,
            start: start.into(),
            turn,
            index,
        }
    }
}

impl rig_core::tool::ContextValue for IdempotencyKey {
    const KEY: &'static str = "rig_durable.idempotency_key";
}

/// The take of a run's lease that runs a tool call: the run, its start id and the take's
/// epoch. Given to every tool call beside its [`IdempotencyKey`], under
/// [`KEY`](rig_core::tool::ContextValue::KEY), `rig_durable.fencing_token`. It is never
/// recorded.
///
/// **What it promises.** Within one run start, every take of the run's lease has a
/// higher epoch than every earlier take, also across a release and a reclaim by the same
/// owner. Nothing is promised across a `delete`: a run id started again has a new
/// `start`. The key is the same on every attempt of a call; the token is the same for
/// every call of one take, and higher in a later take.
///
/// **What a tool does with it.** A worker frozen between a call's intent and its effect
/// can start the effect late, after a newer take told the model that the call "may or
/// may not have taken effect"; if the model checks, finds nothing and calls the tool
/// again, both calls can take effect (design note, section 26.6). To make the late
/// effect refusable, a tool passes the token to the outside system with every request,
/// reads included. The system keeps, for each `(run, start)`, the highest epoch it has
/// seen, and refuses an effect whose epoch is lower; it compares and stores the epoch
/// atomically with the effect. Once any request of the newer take has reached it, the
/// model's check after an "interrupted" answer for example, no late effect of an older
/// take is accepted there. A check that goes to another system does not protect this
/// one. Compare the epochs of one `(run, start)` only.
///
/// Its limits:
///
/// - If the run's storage is restored from an older backup, epochs go back, and the
///   system refuses the run's legitimate effects until the epoch passes its high-water
///   mark. A wiped storage gives the run a new `start`, which is harmless.
/// - [`abandon`](crate::DurableAgent::abandon) of a run whose worker is frozen runs no
///   tool, so nothing newer reaches the system, and a late effect of the frozen worker
///   is not refused.
/// - A tool that cannot reach such a system gains nothing from the token and may ignore
///   it.
///
/// **Stable**, as the key is: the context key and the JSON form do not change; fields
/// are only ever added, and unknown fields are ignored when the token is read.
#[derive(Clone, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[non_exhaustive]
pub struct FencingToken {
    /// The run of the call.
    pub run: RunId,
    /// The run's start id, as in its [`IdempotencyKey`].
    pub start: String,
    /// The epoch of the take: higher than that of every earlier take of this run start.
    pub epoch: u64,
}

impl FencingToken {
    /// The token of the take at `epoch` of the run `run` started as `start`. For tests of
    /// tools: the driver gives every call its token. `start` is not checked; the
    /// driver's is always 32 lowercase hex digits.
    pub fn new(run: RunId, start: impl Into<String>, epoch: u64) -> Self {
        Self {
            run,
            start: start.into(),
            epoch,
        }
    }
}

impl rig_core::tool::ContextValue for FencingToken {
    const KEY: &'static str = "rig_durable.fencing_token";
}

impl fmt::Display for IdempotencyKey {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(
            f,
            "{}/{}/{}/{}",
            self.run, self.start, self.turn, self.index
        )
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn run_id_rules() {
        assert_eq!(RunId::new(""), Err(RunIdError::Empty));
        assert_eq!(RunId::new("a/b"), Err(RunIdError::ContainsSlash));
        assert_eq!(RunId::new("a\nb"), Err(RunIdError::ControlCharacter));
        assert_eq!(RunId::new("a\u{7f}"), Err(RunIdError::ControlCharacter));
        assert!(RunId::new("chat é 1").is_ok());
        assert_eq!(RunId::new("x".repeat(129)), Err(RunIdError::TooLong(129)));
        assert!(RunId::new("x".repeat(128)).is_ok());
    }

    #[test]
    fn run_id_is_checked_when_deserialised() {
        let id: RunId = serde_json::from_str("\"r1\"").unwrap();
        assert_eq!(id.as_str(), "r1");
        assert_eq!(serde_json::to_string(&id).unwrap(), "\"r1\"");
        assert!(serde_json::from_str::<RunId>("\"a/b\"").is_err());
        assert!(serde_json::from_str::<RunId>("\"\"").is_err());
        assert!(serde_json::from_str::<RunId>("\"a\\tb\"").is_err());
    }

    #[test]
    fn seq_is_a_bare_number() {
        assert_eq!(serde_json::to_string(&Seq::new(7)).unwrap(), "7");
        assert_eq!(Seq::ZERO.next(), Seq::new(1));
        assert!(Seq::ZERO < Seq::new(1));
    }

    #[test]
    fn idempotency_key_round_trips_and_displays() {
        let start = "0123456789abcdef0123456789abcdef";
        let key = IdempotencyKey::new(RunId::new("r1").unwrap(), start, 1, 0);
        assert_eq!(key.to_string(), format!("r1/{start}/1/0"));
        let json = serde_json::to_string(&key).unwrap();
        assert_eq!(
            json,
            format!(r#"{{"run":"r1","start":"{start}","turn":1,"index":0}}"#)
        );
        assert_eq!(serde_json::from_str::<IdempotencyKey>(&json).unwrap(), key);
        // A field added by a later version is ignored by this one.
        let later = format!(r#"{{"run":"r1","start":"{start}","turn":1,"index":0,"x":1}}"#);
        assert_eq!(serde_json::from_str::<IdempotencyKey>(&later).unwrap(), key);
        // The longest key.
        let longest = IdempotencyKey::new(
            RunId::new("x".repeat(128)).unwrap(),
            start,
            u32::MAX,
            u32::MAX,
        );
        assert_eq!(longest.to_string().len(), 128 + 1 + 32 + 1 + 10 + 1 + 10);

        let mut context = rig_core::tool::ToolContext::default();
        context.insert(key.clone()).unwrap();
        assert_eq!(context.get::<IdempotencyKey>().unwrap(), Some(key));
    }

    #[test]
    fn fencing_token_round_trips_beside_the_key() {
        let start = "0123456789abcdef0123456789abcdef";
        let token = FencingToken::new(RunId::new("r1").unwrap(), start, 3);
        let json = serde_json::to_string(&token).unwrap();
        assert_eq!(
            json,
            format!(r#"{{"run":"r1","start":"{start}","epoch":3}}"#)
        );
        let later = format!(r#"{{"run":"r1","start":"{start}","epoch":3,"x":1}}"#);
        assert_eq!(serde_json::from_str::<FencingToken>(&later).unwrap(), token);

        let key = IdempotencyKey::new(RunId::new("r1").unwrap(), start, 1, 0);
        let mut context = rig_core::tool::ToolContext::default();
        context.insert(key.clone()).unwrap();
        context.insert(token.clone()).unwrap();
        assert_eq!(context.get::<FencingToken>().unwrap(), Some(token));
        assert_eq!(context.get::<IdempotencyKey>().unwrap(), Some(key));
    }
}
