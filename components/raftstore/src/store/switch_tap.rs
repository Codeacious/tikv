// Copyright 2026 TiKV Project Authors. Licensed under Apache-2.0.

//! Leader-side plumbing of the UDP sidechannel to the in-path P4 switch
//! ("assist" read mode, raftstore v1 only).
//!
//! Each region's [`Peer`](crate::store::Peer) owns a [`RegionSwitchTap`], made
//! by the process-global [`SwitchSidechannel`] factory that the sidechannel
//! (`tikv::server::udp_sidechannel`) publishes at startup. Everything the tap
//! keeps is per region: the high-water mark, its term, and one slot per switch
//! behind the region's followers. It runs only on the raftstore thread that
//! owns the region, so none of it needs a lock.
//!
//! * **Tap:** `Peer::send_raft_messages` hands the tap each batch of the
//!   region's outgoing raft messages once (one Ready). It stages at most one
//!   datagram per switch: a write when a `MsgAppend` carrying entries advances
//!   the (term, mark) that switch last got, otherwise one mirrored ask if the
//!   batch asks a lease holder behind it. The poller sends what was staged,
//!   non-blocking, right after the round's transport flush
//!   (`RaftPoller::light_end` / `pause`), so no channel or send thread sits on
//!   the write path.
//! * **Replies:** a sidechannel reader thread routes each switch reply or NACK
//!   to the region's mailbox as one [`SwitchReply`] (`PeerMsg::SwitchReply`),
//!   through its own router clone. The FSM hands it to the tap, which checks
//!   the switch's boot ID and caps the credit; the FSM then steps one Term-0
//!   `MsgAskAckIndexResp` per lease holder behind that switch straight into the
//!   raft group ([`switch_credit_message`]).
//! * **Idle refresh:** `PeerTick::SwitchRegisterRefresh` asks the tap to write
//!   every switch that has said nothing about the region since the last pass.
//!
//! The SAFE-1 rules (TIKV.md "Wire format") are the tap implementation's; this
//! module only carries the data between raftstore and it.

use std::{
    net::{SocketAddr, UdpSocket},
    sync::{Arc, OnceLock},
};

use kvproto::{metapb, raft_serverpb::RaftMessage};
use raft::eraftpb::{self, MessageType};

/// Length of every sidechannel datagram (TIKV.md "Wire format"). The one
/// encoder and decoder live in `tikv::server::udp_sidechannel`.
pub const SWITCH_WIRE_LEN: usize = 51;

/// What a staged datagram is, for the sent counters
/// (`tikv_raftstore_sidechannel_msg_sent_total{msg_type}`).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum SwitchPacketKind {
    /// A write carrying the mark of a `MsgAppend` copy (`MsgAppend`).
    Write,
    /// A mirrored `MsgAskAckIndex` (`MsgAskAckIndex`).
    Ask,
    /// An idle refresh (`SwitchRegisterRefresh`).
    Refresh,
    /// A re-seed after a NACK (`SwitchReseed`).
    Reseed,
}

/// One sidechannel datagram a region's tap staged during a poll round. The
/// poller sends it after the round's transport flush (see
/// [`SwitchSidechannel::send_staged`]).
pub struct StagedSwitchPacket {
    pub kind: SwitchPacketKind,
    pub bytes: [u8; SWITCH_WIRE_LEN],
    /// The socket to send it on: a path's connected socket (`dest` is `None`),
    /// or the listener when that path has none (`dest` is the peer's address).
    pub socket: Arc<UdpSocket>,
    pub dest: Option<SocketAddr>,
}

/// Whether a [`SwitchReply`] is a reflected reply or a NACK.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum SwitchReplyKind {
    /// Type 22: the switch's register for the region, answering a write or an
    /// ask on one of this leader's paths.
    Reply,
    /// Type 0x80: the switch refused a write carrying another boot ID.
    Nack,
}

/// A switch's reply or NACK on one of this store's paths, for one region,
/// routed by the sidechannel reader that received it to the region's mailbox
/// (`PeerMsg::SwitchReply`). The region is the mailbox's address. The reader
/// has already checked the magic against its path's and dropped NACKs naming
/// boot ID 0.
///
/// 24 bytes, so `PeerMsg` stays 32 (`msg::tests::test_msg_size`).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct SwitchReply {
    /// The reply's value field: the switch's register for the region (only
    /// the low 32 bits are the switch's promise), 0 on a NACK.
    pub value: u64,
    /// A NACK's echoed marker, the boot ID its write was sent under; valid
    /// only if `marker_fits`.
    pub marker: u32,
    /// The switch's boot ID.
    pub boot_id: u32,
    /// The slot's stored term (0 on a tag miss).
    pub term: u32,
    /// The magic of the switch that answered: names the slot.
    pub magic: u16,
    pub kind: SwitchReplyKind,
    /// Whether the wire marker fits in 32 bits. One that doesn't can't name a
    /// boot ID, so a NACK carrying it never adopts.
    pub marker_fits: bool,
}

/// A credit a switch reply earned for a region: every lease holder of the
/// region behind the replying switch may be credited `index`, a Term-0
/// `MsgAskAckIndexResp` carrying `term` (see [`switch_credit_message`]).
pub struct SwitchCredit<'a> {
    /// The capped credit (non-zero).
    pub index: u64,
    /// The term the switch reported with it; raft-rs credits it only in that
    /// term (LIVE-3 Part B).
    pub term: u32,
    /// The follower whose path carried the write
    /// (`credit_total{holder="path"}`).
    pub path_peer: u64,
    /// The region's followers behind that switch, by peer id.
    pub followers: &'a [u64],
}

/// The per-region sidechannel state owned by a leader's `Peer`. All calls come
/// from the raftstore thread that is handling the region, one at a time.
pub trait RegionSwitchTap: Send {
    /// Called once with each batch of the region's outgoing raft messages (a
    /// Ready's, or a light ready's), before any of them is sent. Stages at most
    /// one datagram per switch behind the region's followers.
    fn on_outgoing(
        &mut self,
        region: &metapb::Region,
        msgs: &[RaftMessage],
        out: &mut Vec<StagedSwitchPacket>,
    );

    /// A switch reply or NACK routed to this region. Returns the credit for the
    /// followers behind that switch if the reply earns one. A NACK may adopt
    /// the switch's new boot ID and stage a re-seed.
    fn on_reply(
        &mut self,
        region: &metapb::Region,
        reply: &SwitchReply,
        out: &mut Vec<StagedSwitchPacket>,
    ) -> Option<SwitchCredit<'_>>;

    /// The idle refresh (`PeerTick::SwitchRegisterRefresh`): stages a write for
    /// every switch that has said nothing about the region since the last pass.
    fn on_refresh(&mut self, region: &metapb::Region, out: &mut Vec<StagedSwitchPacket>);
}

/// Makes the per-region taps and sends what they staged. Implemented by the
/// sidechannel in the `tikv` crate and published at startup (assist only).
pub trait SwitchSidechannel: Send + Sync + 'static {
    /// A tap for one region, for its `Peer` to own.
    fn new_region_tap(&self, region_id: u64) -> Box<dyn RegionSwitchTap>;

    /// Sends (non-blocking) and drains `packets`, counting what went out and
    /// what was dropped.
    fn send_staged(&self, packets: &mut Vec<StagedSwitchPacket>);
}

/// Hands a switch reply to a region's mailbox. Each sidechannel reader thread
/// owns its own clone, so the reply path takes no shared lock.
pub trait SwitchReplyRouter: Send {
    /// Routes `reply` to `region_id`'s mailbox; `false` if the region is not on
    /// this store or its mailbox is full (the reply is then dropped).
    fn route_switch_reply(&self, region_id: u64, reply: SwitchReply) -> bool;

    fn clone_router(&self) -> Box<dyn SwitchReplyRouter>;
}

/// Process-global tap factory, set by the sidechannel at startup when
/// `read_mode == "assist"`; `None` in every other mode (no `Peer` gets a tap).
static GLOBAL_SWITCH_SIDECHANNEL: OnceLock<Arc<dyn SwitchSidechannel>> = OnceLock::new();

/// Publishes the process-global tap factory. Idempotent: a second call is
/// ignored (a store hosts one sidechannel).
pub fn set_global_switch_sidechannel(sc: Arc<dyn SwitchSidechannel>) {
    let _ = GLOBAL_SWITCH_SIDECHANNEL.set(sc);
}

/// Returns the process-global tap factory, or `None` outside assist mode.
pub fn global_switch_sidechannel() -> Option<&'static Arc<dyn SwitchSidechannel>> {
    GLOBAL_SWITCH_SIDECHANNEL.get()
}

/// The switch credit for `follower`, as the leader `leader` steps it into raft:
/// a Term-0 `MsgAskAckIndexResp` (raft-rs credits Term 0 without an incarnation
/// check) whose `log_term` is the term the switch reported, which raft-rs
/// requires to be its own (LIVE-3 Part B).
pub fn switch_credit_message(
    leader: u64,
    follower: u64,
    index: u64,
    term: u32,
) -> eraftpb::Message {
    let mut m = eraftpb::Message::default();
    m.set_msg_type(MessageType::MsgAskAckIndexResp);
    m.set_to(leader);
    m.set_from(follower);
    m.set_index(index);
    m.set_log_term(u64::from(term));
    m
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_switch_reply_fits_peer_msg() {
        assert_eq!(std::mem::size_of::<SwitchReply>(), 24);
    }

    #[test]
    fn test_switch_credit_message_is_term_zero_in_the_reply_term() {
        let m = switch_credit_message(101, 103, 42, 9);
        assert_eq!(m.get_msg_type(), MessageType::MsgAskAckIndexResp);
        assert_eq!((m.get_to(), m.get_from()), (101, 103));
        assert_eq!(m.get_index(), 42);
        assert_eq!(m.get_term(), 0, "switch credits are Term 0");
        assert_eq!(m.get_log_term(), 9, "credited only in the switch's term");
        assert!(m.get_entries().is_empty());
        assert!(!m.get_reject());
    }
}
