// Copyright 2026 TiKV Project Authors. Licensed under Apache-2.0.

//! UDP sidechannel to the in-path P4 switch — the in-repo half of the "assist"
//! read mode. Ported closely from etcd's
//! `server/etcdserver/api/rafthttp/udp_sidechannel.go`, made per region.
//!
//! **Flow 1 — write acceleration (leader <-> switch).** Every region's `Peer`
//! owns a `UdpRegionTap` (raftstore's `RegionSwitchTap`, made through the
//! `SwitchSidechannel` factory this module publishes). raftstore hands it each
//! batch of the region's outgoing raft messages once
//! (`Peer::send_raft_messages`), on the raftstore thread that owns the region,
//! so none of its state needs a lock:
//! * A batch whose `MsgAppend`s carry entries raises the region's high-water
//!   mark and is a *write*, staged at most once per switch behind the region's
//!   followers. It carries the mark, the `MsgAppend`s' term and the boot ID
//!   this store knows for that switch, and goes out only if it is newer than
//!   what that (switch, region) was last written, keyed on (boot ID, term,
//!   mark). `MsgAppend`s without entries (commit notifications) never write.
//! * A batch asking lease holders for their acked index (`MsgAskAckIndex`) is
//!   mirrored once per switch behind them, unless a write to that switch went
//!   out in the same batch (its reply carries the register anyway).
//!
//! raftstore sends the staged datagrams non-blocking right after the poll
//! round's transport flush. The switch applies a write only under its own boot
//! ID, and reflects a `MsgAskAckIndexResp` carrying its saved index for the
//! region. The reader thread of the path it returns on routes it, as one
//! `PeerMsg::SwitchReply`, to the region's mailbox through its own router
//! clone. There the tap checks the switch's boot ID and caps the credit, and
//! raftstore steps a Term-0 `MsgAskAckIndexResp` for every lease holder of the
//! region behind that switch into raft ("credit-all").
//!
//! **SAFE-1 (switch reboots).** A reply carrying V promises that every later
//! stamp that switch gives the region is at least V; a reboot empties the
//! register and breaks that promise. So:
//! * the switch picks a fresh boot ID on boot and NACKs (type 0x80) any write
//!   carrying another one;
//! * the boot ID is tracked per switch (keyed by its magic), shared by every
//!   path and region behind it; each write puts the ID it was sent under in
//!   `marker`, which the switch echoes, and a NACK is adopted only if it
//!   answers a write sent under the current ID, so a delayed NACK cannot roll
//!   back to a dead boot. The write dedupe is keyed on the boot ID, so after an
//!   adoption every region's next write goes out under the new ID;
//! * every write carries the region's high-water mark (this store's highest
//!   copied index), loaded after the boot ID it carries, and a credit is capped
//!   at that mark as read before the boot check, so whichever write lands first
//!   after a reboot covers every credit this store gave. Both happen on the
//!   region's raftstore thread, so no credit can fall between them;
//! * replies are credited only under the switch's current boot ID;
//! * the switch stamps reads with the highest term it accepted a write in,
//!   which followers use only in that term.
//!
//! **Flow 2 — follower read gate (client -> switch -> follower).** A client
//! reading from this follower also fires a `MsgReadIndex` UDP packet at this
//! store's `:7700` listener; the switch tags it in flight with the region's
//! saved index and term. The listener resolves the request's read-gate marker
//! via the shared [`SwitchReadGate`] (defined in `raftstore`, where the read
//! path can reach it). Marker-less reads are gated via the batched query loop
//! instead.
//!
//! Wire format: fixed 51-byte UDP payload, all big-endian (TIKV.md
//! "Wire format" is the contract)
//! ```text
//!   off 0  size 2  magic     (u16, default 0xFEED)
//!   off 2  size 1  type      (raft-rs eraftpb::MessageType value, or 0x80 NACK)
//!   off 3  size 8  to        (store id)
//!   off 11 size 8  from      (store id)
//!   off 19 size 8  marker    (per-request read-gate marker, or batch id;
//!                             writes: the boot ID they were sent under,
//!                             echoed by the switch)
//!   off 27 size 8  value     (writes: the region's high-water mark; replies
//!                             and stamps: the register; 0 = no information)
//!   off 35 size 8  region_id (the raft region this message concerns)
//!   off 43 size 4  boot_id   (writes: the boot ID known for the switch, 0
//!                             if none; replies, NACKs, stamps: the switch's)
//!   off 47 size 4  term      (writes: low 32 bits of the MsgAppend's term;
//!                             replies, NACKs, stamps: the slot's stored term)
//! ```
//! The switch indexes its ack table by `region_id % table_size`, so every
//! packet carries its region and both flows are region-scoped. Encode/decode
//! stays in one [`encode`]/[`decode`] pair.

use std::{
    collections::{HashMap, HashSet},
    io,
    net::{SocketAddr, UdpSocket},
    os::unix::io::AsRawFd,
    sync::{
        atomic::{AtomicBool, AtomicU32, AtomicU64, Ordering},
        Arc, Mutex, OnceLock,
    },
    thread::{self, JoinHandle},
    time::Duration,
};

use crossbeam::channel::Receiver;
use kvproto::{metapb, raft_serverpb::RaftMessage};
use raft::eraftpb::MessageType;
use raftstore::store::{
    is_client_marker,
    metrics::{SIDECHANNEL_COUNTERS, SIDECHANNEL_SEND_DROPPED_TOTAL},
    RegionSwitchTap, StagedSwitchPacket, SwitchCredit, SwitchPacketKind, SwitchReadGate,
    SwitchReply, SwitchReplyKind, SwitchReplyRouter, SwitchSidechannel, SwitchStamp,
    SWITCH_WIRE_LEN,
};
use smallvec::SmallVec;

/// Process-global sidechannel handle. Set once in the store bootstrap when
/// `read_mode == "assist"`; read by peer discovery (`KvService::raft` /
/// `batch_raft`) and the raft client's stream metadata. `None` in every other
/// mode, so those paths stay untouched.
static GLOBAL_UDP_SIDECHANNEL: OnceLock<Arc<UdpSidechannel>> = OnceLock::new();

/// Publishes the process-global sidechannel handle. Idempotent.
pub fn set_global_udp_sidechannel(sc: Arc<UdpSidechannel>) {
    let _ = GLOBAL_UDP_SIDECHANNEL.set(sc);
}

/// Returns the process-global sidechannel handle, or `None` if disabled.
pub fn global_udp_sidechannel() -> Option<&'static Arc<UdpSidechannel>> {
    GLOBAL_UDP_SIDECHANNEL.get()
}

/// Builds the sidechannel from config, publishing it, its read gate and its
/// tap factory as process-globals. `router` routes switch replies to region
/// mailboxes; each reader thread gets its own clone. Returns `None` if the
/// listen socket can't be bound (logged).
pub fn init_global(
    store_id: u64,
    ip: &str,
    port: u16,
    magic: u16,
    router: Box<dyn SwitchReplyRouter>,
) -> Option<Arc<UdpSidechannel>> {
    let (gate, gate_rx) = SwitchReadGate::new();
    let sc = UdpSidechannel::new(store_id, ip, port, magic, router, gate, gate_rx)?;
    set_global_udp_sidechannel(sc.clone());
    Some(sc)
}

/// Default IP the UDP sidechannel listens on.
pub const DEFAULT_UDP_SIDECHANNEL_IP: &str = "0.0.0.0";
/// Default UDP sidechannel port.
pub const DEFAULT_UDP_SIDECHANNEL_PORT: u16 = 7700;
/// Default 16-bit magic in the sidechannel header.
pub const DEFAULT_UDP_SIDECHANNEL_MAGIC: u16 = 0xFEED;
/// gRPC raft-stream metadata key advertising this store's sidechannel port.
pub const RAFT_SIDECHANNEL_PORT_KEY: &str = "raft-sidechannel-port";
/// gRPC raft-stream metadata key advertising this store's sidechannel magic
/// (hex).
pub const RAFT_SIDECHANNEL_MAGIC_KEY: &str = "raft-sidechannel-magic";
/// Reads the client-minted per-request read-gate marker off a request's
/// `kvrpcpb::Context`, where it rides `Context::txn_source` — a repurposed
/// carrier, NOT that field's real meaning (TiKV reads it only in the txn
/// prewrite path, `storage/txn/commands/prewrite.rs`, never on any read path).
/// Keep in sync with client-go's `rawkv.SetReadGateMarker`. `0` = no client
/// marker; the read then waits on a server-minted one
/// (`raftkv::switch_stamp_wait`). A value outside the client namespace (zero
/// upper 32 bits) is treated as none (SAFE-7).
pub fn read_gate_marker_from_ctx(ctx: &kvproto::kvrpcpb::Context) -> u64 {
    let marker = ctx.get_txn_source();
    if is_client_marker(marker) { marker } else { 0 }
}
/// After the first pending marker arrives, wait this long to batch more before
/// issuing a single local switch query (mirrors etcd's
/// `ReadGateAskTimeoutMillis`).
const READ_GATE_ASK_TIMEOUT: Duration = Duration::from_millis(3);
/// If a marker is still pending this long after its last switch query, re-issue
/// it. The query or its reflected `MsgAskAckIndexResp` can be dropped, or no
/// peer may have been attached when it first fired; a server-minted marker has
/// no other resolution path, so without the retry the gated read never
/// resolves.
const READ_GATE_QUERY_RETRY: Duration = Duration::from_millis(250);
/// Read timeout on the sockets so the blocking loops periodically observe the
/// stop flag.
const SOCKET_READ_TIMEOUT: Duration = Duration::from_millis(200);
/// The 51-byte fixed wire payload length: the 43-byte layout (35-byte base +
/// 8-byte region_id) plus the 4-byte boot_id and 4-byte term (SAFE-1).
const WIRE_LEN: usize = SWITCH_WIRE_LEN;
/// Sidechannel-only type a switch reflects instead of applying a write whose
/// boot ID is not its own (SAFE-1). It carries the switch's boot ID and value
/// 0. It sits outside raft-rs's `MessageType` range, so it can never be
/// mistaken for a raft message.
const MSG_SWITCH_NACK: u8 = 0x80;

/// The wire byte for a raft-rs message type.
fn wire_type(t: MessageType) -> u8 {
    t as i32 as u8
}

/// Per-peer sidechannel state, keyed by store id. Refcounted because multiple
/// raft gRPC streams can exist per peer (`grpc_raft_conn_num`).
struct PeerEntry {
    remote: SocketAddr,
    magic: u16,
    /// Connected socket dialed to `remote`; sends via it skip the per-call FIB
    /// lookup an unconnected send pays. `None` if the dial failed (sends then
    /// go out on the listener socket). Its `peer_read_loop` consumes the
    /// switch's reflected replies, which return to this socket's ephemeral
    /// source port.
    conn: Option<Arc<UdpSocket>>,
    refcount: usize,
    /// Current boot ID of the switch on this path, learned from its NACK; 0
    /// until then (SAFE-1). Shared by every path with this `magic`
    /// (`UdpSidechannel::switch_boot`), since the magic names the switch.
    boot: Arc<AtomicU32>,
    /// Stops this peer's `peer_read_loop`.
    reader_stop: Arc<AtomicBool>,
    reader_handle: Option<JoinHandle<()>>,
}

/// What a path's reader knows about its path: the peer it is dialed to and the
/// magic its switch answers in. Fixed for the reader's life (a changed path
/// gets a new reader).
#[derive(Clone, Copy, Debug)]
struct ReaderPath {
    store_id: u64,
    magic: u16,
}

pub struct UdpSidechannel {
    store_id: u64,
    magic: u16,
    listener: Arc<UdpSocket>,
    /// Count of switch answers carrying no information (a 0 value or term), for
    /// the rate-limited warning in `warn_zero_switch_index`.
    zero_stamps: AtomicU64,
    /// Count of switch replies dropped for carrying a boot ID other than their
    /// switch's current one (SAFE-1), for a rate-limited log line.
    other_boot_replies: AtomicU64,
    /// Count of NACKs ignored as stale (SAFE-1), for a rate-limited log line.
    stale_nacks: AtomicU64,
    /// Count of datagrams the socket refused, for a rate-limited log line.
    send_errors: AtomicU64,
    peers: Mutex<HashMap<u64, PeerEntry>>,
    /// Bumped (under `peers`) whenever an entry is added, replaced or removed,
    /// so a region's tap rebuilds its switch slots only when paths changed.
    paths_version: AtomicU64,
    /// Current boot ID per switch, keyed by its magic (unique per switch by
    /// configuration), shared by every path behind it (SAFE-1). Entries are
    /// never removed, so a reconnecting peer keeps its switch's ID. Lock
    /// order: may be taken while holding `peers`, never the other way round.
    switch_boots: Mutex<HashMap<u16, Arc<AtomicU32>>>,
    gate: Arc<SwitchReadGate>,
    /// The router each reader thread clones when it starts. Never used on the
    /// reply path itself, so readers share no lock there.
    reply_router: Mutex<Box<dyn SwitchReplyRouter>>,
    stopped: Arc<AtomicBool>,
    loop_handles: Mutex<Vec<JoinHandle<()>>>,
    /// Test-only hooks, run once at a named point between two steps whose
    /// order SAFE-1 depends on: "credit" (between the high-water read and the
    /// boot check), "tap", "refresh" and "reseed" (between the boot-ID load and
    /// the high-water read).
    #[cfg(test)]
    test_hooks: Mutex<HashMap<&'static str, Box<dyn FnOnce(&UdpSidechannel) + Send>>>,
}

/// One sidechannel datagram, decoded or about to be encoded.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
struct WireMsg {
    magic: u16,
    msg_type: u8,
    /// The destination store. Parsed for wire completeness, but the receiver is
    /// always this store; routing uses `from`.
    to: u64,
    from: u64,
    marker: u64,
    value: u64,
    region_id: u64,
    boot_id: u32,
    term: u32,
}

/// Encodes a 51-byte sidechannel payload. The single wire encoder.
fn encode(m: &WireMsg) -> [u8; WIRE_LEN] {
    let mut buf = [0u8; WIRE_LEN];
    buf[0..2].copy_from_slice(&m.magic.to_be_bytes());
    buf[2] = m.msg_type;
    buf[3..11].copy_from_slice(&m.to.to_be_bytes());
    buf[11..19].copy_from_slice(&m.from.to_be_bytes());
    buf[19..27].copy_from_slice(&m.marker.to_be_bytes());
    buf[27..35].copy_from_slice(&m.value.to_be_bytes());
    buf[35..43].copy_from_slice(&m.region_id.to_be_bytes());
    buf[43..47].copy_from_slice(&m.boot_id.to_be_bytes());
    buf[47..51].copy_from_slice(&m.term.to_be_bytes());
    buf
}

/// Decodes a sidechannel payload of at least `WIRE_LEN` bytes (any tail is
/// ignored). The single wire decoder.
fn decode(buf: &[u8]) -> WireMsg {
    WireMsg {
        magic: u16::from_be_bytes(buf[0..2].try_into().unwrap()),
        msg_type: buf[2],
        to: u64::from_be_bytes(buf[3..11].try_into().unwrap()),
        from: u64::from_be_bytes(buf[11..19].try_into().unwrap()),
        marker: u64::from_be_bytes(buf[19..27].try_into().unwrap()),
        value: u64::from_be_bytes(buf[27..35].try_into().unwrap()),
        region_id: u64::from_be_bytes(buf[35..43].try_into().unwrap()),
        boot_id: u32::from_be_bytes(buf[43..47].try_into().unwrap()),
        term: u32::from_be_bytes(buf[47..51].try_into().unwrap()),
    }
}

/// The credit a switch reply of `value` gives, for a region whose high-water
/// mark (read before the boot check) is `high_water`: no more than the switch
/// promised, and no more than this store's own proposals (SAFE-1).
///
/// The switch's register keeps only the low 32 bits, so its promise is at most
/// `value`'s low 32 bits, taken as an index; this is deliberately not widened
/// back to 64 bits. A lower credit is always safe: it is only permission for
/// the leader to commit without the holder's own ack. 0 means no credit.
fn capped_credit(value: u64, high_water: u64) -> u64 {
    (value & u64::from(u32::MAX)).min(high_water)
}

/// The sent counter (`tikv_raftstore_sidechannel_msg_sent_total`) for a kind
/// of staged datagram.
fn sent_counter(kind: SwitchPacketKind) -> &'static prometheus::IntCounter {
    let c: &'static raftstore::store::metrics::SidechannelCounters = &SIDECHANNEL_COUNTERS;
    match kind {
        SwitchPacketKind::Write => &c.sent_write,
        SwitchPacketKind::Ask => &c.sent_ask,
        SwitchPacketKind::Refresh => &c.sent_refresh,
        SwitchPacketKind::Reseed => &c.sent_reseed,
    }
}

/// Sends `buf` without blocking: on `socket` if it is connected (`dest` is
/// `None`), else to `dest`. The sockets are shared with reader threads that
/// block in `recv`, so the flag goes on the call, not on the socket.
fn send_nonblocking(socket: &UdpSocket, buf: &[u8], dest: Option<SocketAddr>) -> io::Result<usize> {
    let fd = socket.as_raw_fd();
    let n = match dest {
        // SAFETY: `buf` is valid for `buf.len()` bytes for the call.
        None => unsafe { libc::send(fd, buf.as_ptr().cast(), buf.len(), libc::MSG_DONTWAIT) },
        Some(addr) => {
            let (storage, len) = sockaddr_of(&addr);
            // SAFETY: `buf` is valid for `buf.len()` bytes, and `storage` holds
            // a socket address of `len` bytes, for the call.
            unsafe {
                libc::sendto(
                    fd,
                    buf.as_ptr().cast(),
                    buf.len(),
                    libc::MSG_DONTWAIT,
                    (&storage as *const libc::sockaddr_storage).cast(),
                    len,
                )
            }
        }
    };
    if n < 0 {
        Err(io::Error::last_os_error())
    } else {
        Ok(n as usize)
    }
}

/// `addr` as a C socket address, for `sendto`.
fn sockaddr_of(addr: &SocketAddr) -> (libc::sockaddr_storage, libc::socklen_t) {
    // SAFETY: an all-zero `sockaddr_storage` is a valid value, and it is large
    // and aligned enough to hold either address family's struct.
    let mut storage: libc::sockaddr_storage = unsafe { std::mem::zeroed() };
    let len = match addr {
        SocketAddr::V4(a) => {
            // SAFETY: see above.
            let sin = unsafe {
                &mut *(&mut storage as *mut libc::sockaddr_storage).cast::<libc::sockaddr_in>()
            };
            sin.sin_family = libc::AF_INET as libc::sa_family_t;
            sin.sin_port = a.port().to_be();
            sin.sin_addr = libc::in_addr {
                s_addr: u32::from_ne_bytes(a.ip().octets()),
            };
            std::mem::size_of::<libc::sockaddr_in>()
        }
        SocketAddr::V6(a) => {
            // SAFETY: see above.
            let sin6 = unsafe {
                &mut *(&mut storage as *mut libc::sockaddr_storage).cast::<libc::sockaddr_in6>()
            };
            sin6.sin6_family = libc::AF_INET6 as libc::sa_family_t;
            sin6.sin6_port = a.port().to_be();
            sin6.sin6_flowinfo = a.flowinfo();
            sin6.sin6_addr = libc::in6_addr {
                s6_addr: a.ip().octets(),
            };
            sin6.sin6_scope_id = a.scope_id();
            std::mem::size_of::<libc::sockaddr_in6>()
        }
    };
    (storage, len as libc::socklen_t)
}

impl UdpSidechannel {
    /// Creates the sidechannel (binds the `:port` listener), spawns the
    /// listener and batched-query loops, and publishes the shared read gate and
    /// the tap factory as raftstore process-globals. Returns `None` if the
    /// listen socket can't be bound.
    pub fn new(
        store_id: u64,
        ip: &str,
        port: u16,
        magic: u16,
        router: Box<dyn SwitchReplyRouter>,
        gate: Arc<SwitchReadGate>,
        gate_rx: Receiver<(u64, u64)>,
    ) -> Option<Arc<UdpSidechannel>> {
        let listen_addr: SocketAddr = match format!("{}:{}", ip, port).parse() {
            Ok(a) => a,
            Err(e) => {
                warn!("failed to parse UDP sidechannel listen addr"; "ip" => ip, "port" => port, "err" => ?e);
                return None;
            }
        };
        let listener = match UdpSocket::bind(listen_addr) {
            Ok(s) => s,
            Err(e) => {
                warn!("failed to bind UDP sidechannel listener"; "addr" => %listen_addr, "err" => ?e);
                return None;
            }
        };
        if let Err(e) = listener.set_read_timeout(Some(SOCKET_READ_TIMEOUT)) {
            warn!("failed to set UDP sidechannel read timeout"; "err" => ?e);
        }

        let sc = Self::with_listener(store_id, magic, listener, router, gate);

        let mut handles = Vec::new();
        {
            let sc = sc.clone();
            let router = sc.clone_router();
            handles.push(
                thread::Builder::new()
                    .name("udp-sc-listen".to_owned())
                    .spawn(move || sc.read_loop(router))
                    .unwrap(),
            );
        }
        {
            let sc = sc.clone();
            handles.push(
                thread::Builder::new()
                    .name("udp-sc-query".to_owned())
                    .spawn(move || sc.query_switch_index_loop(gate_rx))
                    .unwrap(),
            );
        }
        *sc.loop_handles.lock().unwrap() = handles;

        // Publish the shared gate so the read path (the stamp wait in `raftkv`,
        // the hint in raftstore) can reach it, and the tap factory so every
        // `Peer` raftstore creates from now on gets a tap.
        raftstore::store::set_global_switch_read_gate(sc.gate.clone());
        raftstore::store::set_global_switch_sidechannel(Arc::new(UdpSwitchTaps(sc.clone())));

        info!("UDP sidechannel started"; "store_id" => store_id, "addr" => %listen_addr, "magic" => format!("{:04x}", sc.magic));
        Some(sc)
    }

    /// Builds the sidechannel around a bound listener without starting any
    /// loop or publishing anything. `new` wraps it; unit tests drive it
    /// directly.
    fn with_listener(
        store_id: u64,
        magic: u16,
        listener: UdpSocket,
        router: Box<dyn SwitchReplyRouter>,
        gate: Arc<SwitchReadGate>,
    ) -> Arc<UdpSidechannel> {
        let magic = if magic == 0 {
            DEFAULT_UDP_SIDECHANNEL_MAGIC
        } else {
            magic
        };
        Arc::new(UdpSidechannel {
            store_id,
            magic,
            listener: Arc::new(listener),
            zero_stamps: AtomicU64::new(0),
            other_boot_replies: AtomicU64::new(0),
            stale_nacks: AtomicU64::new(0),
            send_errors: AtomicU64::new(0),
            peers: Mutex::new(HashMap::new()),
            paths_version: AtomicU64::new(0),
            switch_boots: Mutex::new(HashMap::new()),
            gate,
            reply_router: Mutex::new(router),
            stopped: Arc::new(AtomicBool::new(false)),
            loop_handles: Mutex::new(Vec::new()),
            #[cfg(test)]
            test_hooks: Mutex::new(HashMap::new()),
        })
    }

    pub fn magic(&self) -> u16 {
        self.magic
    }

    pub fn magic_as_str(&self) -> String {
        format!("{:04x}", self.magic)
    }

    /// The port the listener is bound to (advertised to peers via metadata).
    pub fn listen_port(&self) -> u16 {
        self.listener
            .local_addr()
            .map(|a| a.port())
            .unwrap_or(DEFAULT_UDP_SIDECHANNEL_PORT)
    }

    /// Parses a magic value from its hex string metadata form.
    pub fn magic_from_str(s: &str) -> Option<u16> {
        u16::from_str_radix(s, 16).ok()
    }

    /// A router for a thread that is starting to read replies.
    fn clone_router(&self) -> Box<dyn SwitchReplyRouter> {
        self.reply_router.lock().unwrap().clone_router()
    }

    /// Runs (once) the test hook registered for `point`, if any.
    #[cfg(test)]
    fn run_test_hook(&self, point: &'static str) {
        let hook = self.test_hooks.lock().unwrap().remove(point);
        if let Some(hook) = hook {
            hook(self);
        }
    }

    /// The current boot-ID cell of the switch with this `magic`, created (at 0,
    /// unknown) on first sight.
    fn switch_boot(&self, magic: u16) -> Arc<AtomicU32> {
        self.switch_boots
            .lock()
            .unwrap()
            .entry(magic)
            .or_insert_with(|| Arc::new(AtomicU32::new(0)))
            .clone()
    }

    /// Sends what the regions' taps staged in a poll round, without blocking,
    /// and drains `packets`. Each datagram is counted as sent once the socket
    /// took it, or as dropped if it refused it (a full buffer or an error):
    /// switch hints are best-effort, and the next write, ask reflection or idle
    /// refresh makes up for a lost one.
    fn send_staged(&self, packets: &mut Vec<StagedSwitchPacket>) {
        for p in packets.drain(..) {
            match send_nonblocking(&p.socket, &p.bytes, p.dest) {
                Ok(_) => sent_counter(p.kind).inc(),
                Err(e) => {
                    SIDECHANNEL_SEND_DROPPED_TOTAL.inc();
                    let n = self.send_errors.fetch_add(1, Ordering::Relaxed) + 1;
                    if n % 128 == 1 {
                        warn!("UDP sidechannel send failed, dropping switch hint"; "kind" => ?p.kind, "err" => ?e, "total_dropped" => n);
                    }
                }
            }
        }
    }

    /// The `:7700` listener loop. Handles inbound client `MsgReadIndex`
    /// (switch-tagged) and any reply or NACK that lands here.
    fn read_loop(&self, router: Box<dyn SwitchReplyRouter>) {
        let mut buf = [0u8; 9000];
        while !self.stopped.load(Ordering::Relaxed) {
            match self.listener.recv_from(&mut buf) {
                Ok((n, _)) => {
                    if n < WIRE_LEN {
                        warn!("received UDP sidechannel message with invalid length"; "length" => n);
                        continue;
                    }
                    self.handle_msg(&buf[..WIRE_LEN], None, &*router);
                }
                Err(ref e)
                    if e.kind() == std::io::ErrorKind::WouldBlock
                        || e.kind() == std::io::ErrorKind::TimedOut =>
                {
                    continue;
                }
                Err(e) => {
                    warn!("error reading from UDP sidechannel listener"; "err" => ?e);
                }
            }
        }
    }

    /// Per-peer read loop on a connected socket, consuming the switch's
    /// reflected replies and NACKs (which return to this socket's ephemeral
    /// source port, not the `:7700` listener). Exits when `reader_stop` is set.
    fn peer_read_loop(
        &self,
        conn: Arc<UdpSocket>,
        reader_stop: Arc<AtomicBool>,
        path: ReaderPath,
        router: Box<dyn SwitchReplyRouter>,
    ) {
        let mut buf = [0u8; 9000];
        while !reader_stop.load(Ordering::Relaxed) && !self.stopped.load(Ordering::Relaxed) {
            match conn.recv(&mut buf) {
                Ok(n) => {
                    if n < WIRE_LEN {
                        warn!("received UDP sidechannel message with invalid length"; "length" => n);
                        continue;
                    }
                    self.handle_msg(&buf[..WIRE_LEN], Some(path), &*router);
                }
                Err(ref e)
                    if e.kind() == std::io::ErrorKind::WouldBlock
                        || e.kind() == std::io::ErrorKind::TimedOut =>
                {
                    continue;
                }
                Err(e) => {
                    // Connected UDP sockets surface ICMP errors (e.g. port
                    // unreachable) on recv; keep going rather than tearing down.
                    warn!("error reading from connected UDP sidechannel socket"; "store_id" => path.store_id, "err" => ?e);
                }
            }
        }
    }

    /// Handles one datagram. `path` is the path the datagram arrived on, or
    /// `None` for the listener. Switch replies and NACKs are routed, one
    /// message each, to their region's mailbox through `router`; everything
    /// else is read-gate traffic.
    fn handle_msg(&self, buf: &[u8], path: Option<ReaderPath>, router: &dyn SwitchReplyRouter) {
        let d = decode(buf);

        // MsgReadIndex is sent by the client (not a cluster peer) and tagged by
        // the switch. Handle it before the peer lookup since the client is not
        // in the peer table.
        if d.msg_type == wire_type(MessageType::MsgReadIndex) {
            if d.magic != self.magic {
                warn!("received MsgReadIndex with invalid magic"; "magic" => format!("{:04x}", d.magic));
                return;
            }
            // SAFE-7: a zero-upper-32 marker aliases this store's server-minted
            // read markers. Resolving one could hand a marker-less read a stamp
            // taken before that read began, so the packet is dropped whole.
            if !is_client_marker(d.marker) {
                debug!("dropped MsgReadIndex with a marker outside the client namespace"; "marker" => d.marker);
                return;
            }
            let stamp = SwitchStamp::new(d.value, d.term);
            if !stamp.is_usable() {
                // Either the switch has nothing saved for this region in this
                // boot (or its slot holds another region), or no switch touched
                // the packet; indistinguishable and handled identically —
                // `resolve_marker` drops it rather than resolving the
                // marker on it.
                self.warn_zero_switch_index("MsgReadIndex", d.region_id);
            }
            self.gate.resolve_marker(d.marker, d.region_id, stamp);
            return;
        }

        if d.msg_type == wire_type(MessageType::MsgAppend)
            || d.msg_type == wire_type(MessageType::MsgAskAckIndex)
        {
            // These are purely for the switch (one reaches us only on a path
            // without one); nothing to do on receipt.
            return;
        }

        // A reply to this store's own read-gate query: to == from == self. It
        // feeds only the gate, which needs no switch boot check: a stamp is
        // usable only in its own term (SAFE-1). It does need this instance's
        // batch incarnation (SAFE-3).
        if d.from == self.store_id {
            if d.magic != self.magic {
                warn!("received UDP sidechannel query reply with invalid magic"; "magic" => format!("{:04x}", d.magic));
                return;
            }
            if d.msg_type == wire_type(MessageType::MsgAskAckIndexResp) {
                // SAFE-3: an answer to a query a previous instance of this
                // store sent. Its value may predate every read now waiting,
                // so it must release none of them.
                if !self.gate.is_own_batch_marker(d.marker) {
                    debug!("dropped UDP sidechannel query reply from another incarnation"; "marker" => d.marker, "region_id" => d.region_id);
                    return;
                }
                // The marker may identify a batched local query; the batch
                // release is scoped to `region_id`.
                let stamp = SwitchStamp::new(d.value, d.term);
                if !stamp.is_usable() {
                    self.warn_zero_switch_index("MsgAskAckIndexResp", d.region_id);
                }
                self.gate
                    .release_pending_batches(d.marker, d.region_id, stamp);
            }
            return;
        }

        // Everything else answers a write or ask this store sent on a peer's
        // path; the reflection swapped to/from, so `from` names the peer.
        let kind = if d.msg_type == MSG_SWITCH_NACK {
            SwitchReplyKind::Nack
        } else if d.msg_type == wire_type(MessageType::MsgAskAckIndexResp) {
            SwitchReplyKind::Reply
        } else {
            warn!("received UDP sidechannel message with unknown type"; "type" => d.msg_type);
            return;
        };
        let unknown_path = || match kind {
            SwitchReplyKind::Nack => SIDECHANNEL_COUNTERS.nack_unknown_path.inc(),
            SwitchReplyKind::Reply => SIDECHANNEL_COUNTERS.reply_unknown_path.inc(),
        };
        // The switch on a peer's path answers in that peer's magic, not
        // necessarily ours. A path's reader knows its own; the listener (a
        // path whose dial failed) looks the peer up.
        let path_magic = match path {
            Some(p) if p.store_id == d.from => Some(p.magic),
            Some(_) => None,
            None => self.peers.lock().unwrap().get(&d.from).map(|e| e.magic),
        };
        match path_magic {
            None => return unknown_path(),
            Some(magic) if magic != d.magic => {
                warn!("received UDP sidechannel reply with invalid magic";
                    "magic" => format!("{:04x}", d.magic), "want" => format!("{:04x}", magic));
                return unknown_path();
            }
            Some(_) => {}
        }
        if kind == SwitchReplyKind::Nack && d.boot_id == 0 {
            // Never reported by a switch; nothing to adopt.
            SIDECHANNEL_COUNTERS.nack_invalid.inc();
            return;
        }
        let reply = SwitchReply {
            value: d.value,
            marker: d.marker as u32,
            boot_id: d.boot_id,
            term: d.term,
            magic: d.magic,
            kind,
            marker_fits: d.marker >> 32 == 0,
        };
        if !router.route_switch_reply(d.region_id, reply) {
            // The region is not on this store, or its mailbox is full.
            match kind {
                SwitchReplyKind::Nack => SIDECHANNEL_COUNTERS.nack_unknown_path.inc(),
                SwitchReplyKind::Reply => SIDECHANNEL_COUNTERS.reply_no_route.inc(),
            }
        }
    }

    /// Rate-limited warning for a switch answer carrying no information (a 0
    /// value or term). Expected for a region the leader has never written in
    /// this switch boot; a persistent stream for a region under write load is
    /// the visible symptom of a switch that lost its register.
    fn warn_zero_switch_index(&self, kind: &str, region_id: u64) {
        let n = self.zero_stamps.fetch_add(1, Ordering::Relaxed) + 1;
        if n % 128 == 1 {
            warn!("switch reported no saved index (value or term 0) for region";
                "msg_type" => kind, "region_id" => region_id, "total" => n);
        }
    }

    /// Batches newly-pending read-gate markers and issues one local switch
    /// query per region after a short window (mirrors etcd's
    /// `querySwitchIndexLoop`); the switch's per-region ack table answers a
    /// `MsgAskAckIndex` for exactly the region it names.
    ///
    /// Markers still pending past `READ_GATE_QUERY_RETRY` are re-queried. Each
    /// retry records a fresh batch under a higher `local_marker`, so a later
    /// response for the same region releases its earlier batches too
    /// (`release_pending_batches` uses `<=` within a region).
    fn query_switch_index_loop(&self, gate_rx: Receiver<(u64, u64)>) {
        // (marker, region) pairs queried but not yet resolved, pruned to the
        // still-pending subset each pass via `retain_pending`.
        let mut outstanding: Vec<(u64, u64)> = Vec::new();
        let mut last_query = std::time::Instant::now();
        while !self.stopped.load(Ordering::Relaxed) {
            // Wait for the first newly-pending marker, waking at least every
            // SOCKET_READ_TIMEOUT to observe the stop flag and the retry
            // deadline.
            let mut current_batch: Vec<(u64, u64)> = Vec::new();
            match gate_rx.recv_timeout(SOCKET_READ_TIMEOUT) {
                Ok(first) => current_batch.push(first),
                Err(crossbeam::channel::RecvTimeoutError::Timeout) => {}
                Err(crossbeam::channel::RecvTimeoutError::Disconnected) => return,
            }
            // On a fresh marker, greedily drain a short window to batch more
            // before querying.
            if !current_batch.is_empty() {
                let deadline = std::time::Instant::now() + READ_GATE_ASK_TIMEOUT;
                loop {
                    let now = std::time::Instant::now();
                    if now >= deadline {
                        break;
                    }
                    match gate_rx.recv_timeout(deadline - now) {
                        Ok(m) => current_batch.push(m),
                        Err(_) => break,
                    }
                }
            }

            // Query when there are fresh markers, or when the retry interval has
            // elapsed for markers still awaiting a (possibly lost) response.
            let retry_due = last_query.elapsed() >= READ_GATE_QUERY_RETRY;
            if current_batch.is_empty() && !retry_due {
                continue;
            }

            // Fold fresh pairs in, then keep only still-pending markers.
            // Resetting the timer even when nothing remains keeps an idle loop
            // from re-querying every wake.
            outstanding.extend(current_batch.drain(..));
            let still: HashSet<(u64, u64)> =
                self.gate.retain_pending(&outstanding).into_iter().collect();
            outstanding.retain(|k| still.contains(k));
            last_query = std::time::Instant::now();
            if outstanding.is_empty() {
                continue;
            }

            // One query per region: group still-pending markers by region.
            let mut by_region: HashMap<u64, Vec<u64>> = HashMap::new();
            for (marker, region_id) in &outstanding {
                by_region.entry(*region_id).or_default().push(*marker);
            }
            for (region_id, markers) in by_region {
                let batch_marker = self.gate.next_marker();
                self.gate
                    .record_pending_batch(batch_marker, region_id, markers);
                if let Err(e) = self.query_switch_index(region_id, batch_marker) {
                    warn!("failed to issue switch index query"; "region_id" => region_id, "err" => %e);
                }
            }
        }
    }

    /// Sends a `MsgAskAckIndex` for `region_id` tagged with `marker` through
    /// any connected peer's path (some destination is needed); the switch
    /// reflects it back as a `MsgAskAckIndexResp` carrying that region's
    /// ack index and term. Sent from the query loop's own thread.
    fn query_switch_index(&self, region_id: u64, marker: u64) -> Result<(), String> {
        let (socket, dest) = {
            let peers = self.peers.lock().unwrap();
            match peers.values().next() {
                Some(p) => match &p.conn {
                    Some(conn) => (conn.clone(), None),
                    None => (self.listener.clone(), Some(p.remote)),
                },
                None => return Err("no connected peers for switch index query".to_owned()),
            }
        };
        // Use our own magic + id: we want our own switch to answer.
        let bytes = encode(&WireMsg {
            magic: self.magic,
            msg_type: wire_type(MessageType::MsgAskAckIndex),
            to: self.store_id,
            from: self.store_id,
            marker,
            region_id,
            ..Default::default()
        });
        send_nonblocking(&socket, &bytes, dest)
            .map(|_| ())
            .map_err(|e| format!("send failed: {}", e))
    }

    /// Refcounted peer attach. Learns a peer's `(ip, udp_port, magic)` from the
    /// raft-stream metadata handshake, opens a connected socket + per-peer read
    /// loop, and on a peer-info change republishes a fresh entry and tears the
    /// old one down. The socket is opened and the reader started without
    /// holding `peers`. Returns whether the peer was counted: the caller
    /// **must** only pair a `detach_peer` with a `true` return — the early bail
    /// below counts nothing.
    pub fn attach_peer(self: &Arc<Self>, store_id: u64, ip: &str, port: u16, magic: u16) -> bool {
        let remote: SocketAddr = match format!("{}:{}", ip, port).parse() {
            Ok(a) => a,
            Err(e) => {
                warn!("failed to parse UDP sidechannel peer addr"; "store_id" => store_id, "ip" => ip, "port" => port, "err" => ?e);
                return false;
            }
        };

        {
            let mut peers = self.peers.lock().unwrap();
            if let Some(existing) = peers.get_mut(&store_id) {
                if existing.remote == remote && existing.magic == magic {
                    existing.refcount += 1;
                    return true;
                }
            }
        }

        // A new path (or a changed one): dial it and start its reader with
        // `peers` released, then publish it.
        let mut entry = self.build_peer_entry(store_id, remote, magic);
        let mut peers = self.peers.lock().unwrap();
        let (same, refcount) = match peers.get(&store_id) {
            Some(e) => (e.remote == remote && e.magic == magic, e.refcount),
            None => (false, 0),
        };
        if same {
            // Another attach for the same path got there first: count this
            // stream on its entry and drop ours. Our reader exits by itself
            // within `SOCKET_READ_TIMEOUT`; don't wait for it on this thread.
            peers.get_mut(&store_id).unwrap().refcount += 1;
            drop(peers);
            entry.reader_stop.store(true, Ordering::Relaxed);
            drop(entry.reader_handle.take());
            return true;
        }
        entry.refcount = refcount + 1;
        let old = peers.insert(store_id, entry);
        self.paths_version.fetch_add(1, Ordering::Release);
        drop(peers);
        if let Some(mut old) = old {
            warn!("UDP sidechannel peer info changed, updating";
                "store_id" => store_id,
                "old_remote" => %old.remote, "new_remote" => %remote,
                "old_magic" => format!("{:04x}", old.magic), "new_magic" => format!("{:04x}", magic));
            // Never join a reader while holding `peers`.
            old.reader_stop.store(true, Ordering::Relaxed);
            if let Some(h) = old.reader_handle.take() {
                let _ = h.join();
            }
        }
        true
    }

    /// Dials `remote` and starts the path's reader (if the dial worked), with
    /// a refcount of 1. Takes no lock beyond `switch_boots` and the router
    /// prototype.
    fn build_peer_entry(
        self: &Arc<Self>,
        store_id: u64,
        remote: SocketAddr,
        magic: u16,
    ) -> PeerEntry {
        let conn = self.dial_peer(store_id, remote);
        let reader_stop = Arc::new(AtomicBool::new(false));
        let reader_handle = conn.as_ref().map(|conn| {
            let conn = conn.clone();
            let reader_stop = reader_stop.clone();
            let sc = self.clone();
            let router = self.clone_router();
            let path = ReaderPath { store_id, magic };
            thread::Builder::new()
                .name("udp-sc-peer".to_owned())
                .spawn(move || sc.peer_read_loop(conn, reader_stop, path, router))
                .unwrap()
        });
        PeerEntry {
            remote,
            magic,
            conn,
            refcount: 1,
            boot: self.switch_boot(magic),
            reader_stop,
            reader_handle,
        }
    }

    /// Opens a connected UDP socket to `remote` so sends skip the per-call
    /// route lookup. Returns `None` on failure (the caller then falls back
    /// to the listener socket).
    fn dial_peer(&self, store_id: u64, remote: SocketAddr) -> Option<Arc<UdpSocket>> {
        let bind_ip = if remote.is_ipv4() {
            "0.0.0.0:0"
        } else {
            "[::]:0"
        };
        let sock = match UdpSocket::bind(bind_ip) {
            Ok(s) => s,
            Err(e) => {
                warn!("failed to bind connected UDP sidechannel socket; falling back to listener"; "store_id" => store_id, "err" => ?e);
                return None;
            }
        };
        if let Err(e) = sock.connect(remote) {
            warn!("failed to connect UDP sidechannel socket; falling back to listener"; "store_id" => store_id, "remote" => %remote, "err" => ?e);
            return None;
        }
        if let Err(e) = sock.set_read_timeout(Some(SOCKET_READ_TIMEOUT)) {
            warn!("failed to set connected UDP sidechannel read timeout"; "err" => ?e);
        }
        Some(Arc::new(sock))
    }

    /// Refcounted peer detach. Tears the connected socket + read loop down when
    /// the last stream to the peer goes away.
    pub fn detach_peer(&self, store_id: u64) {
        let removed = {
            let mut peers = self.peers.lock().unwrap();
            match peers.get_mut(&store_id) {
                Some(entry) => {
                    // Saturate: a wrapped `usize` would pin the entry forever,
                    // leaking its socket and `peer_read_loop` thread.
                    entry.refcount = entry.refcount.saturating_sub(1);
                    if entry.refcount == 0 {
                        self.paths_version.fetch_add(1, Ordering::Release);
                        peers.remove(&store_id)
                    } else {
                        None
                    }
                }
                // Expected only after `stop()` drained the map; anywhere else it
                // means an attach/detach pairing bug.
                None => {
                    warn!("UDP sidechannel detach for an unattached peer"; "store_id" => store_id);
                    None
                }
            }
        };
        // Tear down with `self.peers` released (see `attach_peer`).
        if let Some(mut entry) = removed {
            entry.reader_stop.store(true, Ordering::Relaxed);
            if let Some(h) = entry.reader_handle.take() {
                let _ = h.join();
            }
        }
    }

    /// Stops all loops and connected sockets. Best-effort.
    pub fn stop(&self) {
        self.stopped.store(true, Ordering::Relaxed);
        // Drain under the lock, join with it released (see `detach_peer`).
        let drained: Vec<PeerEntry> = {
            let mut peers = self.peers.lock().unwrap();
            self.paths_version.fetch_add(1, Ordering::Release);
            peers.drain().map(|(_, entry)| entry).collect()
        };
        for mut entry in drained {
            entry.reader_stop.store(true, Ordering::Relaxed);
            if let Some(h) = entry.reader_handle.take() {
                let _ = h.join();
            }
        }
        for h in self.loop_handles.lock().unwrap().drain(..) {
            let _ = h.join();
        }
    }
}

/// raftstore's tap factory: what `UdpSidechannel::new` publishes as the
/// `SwitchSidechannel` process-global.
struct UdpSwitchTaps(Arc<UdpSidechannel>);

impl SwitchSidechannel for UdpSwitchTaps {
    fn new_region_tap(&self, region_id: u64) -> Box<dyn RegionSwitchTap> {
        Box::new(UdpRegionTap::new(self.0.clone(), region_id))
    }

    fn send_staged(&self, packets: &mut Vec<StagedSwitchPacket>) {
        self.0.send_staged(packets)
    }
}

/// One switch behind a region's followers, as the region's tap knows it.
struct SwitchSlot {
    magic: u16,
    /// The switch's boot-ID cell, shared by every path and region behind it.
    boot: Arc<AtomicU32>,
    /// The path this slot's writes and asks take: the first follower behind
    /// the switch, by store id, preferring one with a connected socket. The
    /// switch reflects to the sender, so the replies come back on this path.
    path_store: u64,
    path_peer: u64,
    socket: Arc<UdpSocket>,
    dest: Option<SocketAddr>,
    /// The region's followers behind this switch, by peer id and store id.
    follower_peers: Vec<u64>,
    follower_stores: Vec<u64>,
    /// The (boot ID, term, mark) last written to this (switch, region) by a
    /// `MsgAppend` copy: the write dedupe. Keyed on the term too, so a
    /// re-elected leader writes in its new term even if its mark has not moved
    /// (otherwise the switch keeps the old term and followers reject every
    /// stamp for the whole term), and on the boot ID, so the first copy after
    /// an adoption writes under the new ID.
    last_boot: u32,
    last_term: u64,
    last_high_water: u64,
    /// Set by any nonzero, boot-matching reply from this switch for the region;
    /// cleared by each refresh pass. A flag rather than a timestamp, so the
    /// reply path pays one store and no clock read.
    live: bool,
}

impl SwitchSlot {
    /// Records a `MsgAppend` copy of `(term, high_water)` under `boot_id` and
    /// reports whether it is to be written: it is under another boot ID than
    /// the last write, or newer, lexicographically, than the last write.
    fn record_last_sent(&mut self, boot_id: u32, term: u64, high_water: u64) -> bool {
        if boot_id == self.last_boot && (term, high_water) <= (self.last_term, self.last_high_water)
        {
            return false;
        }
        self.last_boot = boot_id;
        self.last_term = term;
        self.last_high_water = high_water;
        true
    }

    /// Takes the dedupe and liveness state of the slot this one replaces.
    fn inherit(&mut self, old: &SwitchSlot) {
        self.last_boot = old.last_boot;
        self.last_term = old.last_term;
        self.last_high_water = old.last_high_water;
        self.live = old.live;
    }
}

/// The region's sidechannel state on its leader (raftstore's
/// `RegionSwitchTap`), owned by the region's `Peer` and used only on the
/// raftstore thread handling it.
struct UdpRegionTap {
    sc: Arc<UdpSidechannel>,
    region_id: u64,
    /// The highest end index of any `MsgAppend` this store has copied for the
    /// region in `leader_term`: its own proposals only, never a credited reply
    /// value (a deposed leader's stale-high register must not outlive a
    /// reboot). Every write carries it, and every credit is capped at it (read
    /// before the boot check), so whichever write reaches a freshly booted
    /// switch first covers every credit this store has given for the region in
    /// the term. It starts over when `leader_term` rises: the switch keeps one
    /// (term, index) pair per slot, and an earlier term's mark would hold this
    /// term's reads back until commit passed it (LIVE-3 Part B).
    high_water: u64,
    /// The highest term of any `MsgAppend` copied for the region, i.e. a term
    /// in which this store led it. Refreshes and re-seeds, which no raft
    /// message carries a term for, write with it.
    leader_term: u64,
    /// One slot per switch behind the region's followers.
    slots: Vec<SwitchSlot>,
    /// The (paths version, conf version) `slots` were built for.
    built: Option<(u64, u64)>,
}

impl UdpRegionTap {
    fn new(sc: Arc<UdpSidechannel>, region_id: u64) -> UdpRegionTap {
        UdpRegionTap {
            sc,
            region_id,
            high_water: 0,
            leader_term: 0,
            slots: Vec::new(),
            built: None,
        }
    }

    /// Rebuilds the switch slots from the region's followers and the attached
    /// paths, if either changed since they were built. Slots of a switch that
    /// stays keep their dedupe and liveness state: the switch's register for
    /// the region does not move with a path.
    fn ensure_slots(&mut self, region: &metapb::Region) {
        let conf_ver = region.get_region_epoch().get_conf_ver();
        if let Some((version, built_conf_ver)) = self.built {
            if built_conf_ver == conf_ver
                && version == self.sc.paths_version.load(Ordering::Acquire)
            {
                return;
            }
        }
        let peers = self.sc.peers.lock().unwrap();
        let version = self.sc.paths_version.load(Ordering::Acquire);
        let mut followers: Vec<(u64, u64)> = region
            .get_peers()
            .iter()
            .filter(|p| p.get_store_id() != self.sc.store_id)
            .map(|p| (p.get_store_id(), p.get_id()))
            .collect();
        followers.sort_unstable();
        let mut slots: Vec<SwitchSlot> = Vec::new();
        for (store_id, peer_id) in followers {
            let Some(entry) = peers.get(&store_id) else {
                continue;
            };
            let (socket, dest) = match &entry.conn {
                Some(conn) => (conn.clone(), None),
                None => (self.sc.listener.clone(), Some(entry.remote)),
            };
            match slots.iter_mut().find(|s| s.magic == entry.magic) {
                Some(slot) => {
                    slot.follower_peers.push(peer_id);
                    slot.follower_stores.push(store_id);
                    if slot.dest.is_some() && dest.is_none() {
                        (slot.path_store, slot.path_peer) = (store_id, peer_id);
                        (slot.socket, slot.dest) = (socket, dest);
                    }
                }
                None => {
                    let mut slot = SwitchSlot {
                        magic: entry.magic,
                        boot: entry.boot.clone(),
                        path_store: store_id,
                        path_peer: peer_id,
                        socket,
                        dest,
                        follower_peers: vec![peer_id],
                        follower_stores: vec![store_id],
                        last_boot: 0,
                        last_term: 0,
                        last_high_water: 0,
                        live: false,
                    };
                    if let Some(old) = self.slots.iter().find(|s| s.magic == entry.magic) {
                        slot.inherit(old);
                    }
                    slots.push(slot);
                }
            }
        }
        drop(peers);
        self.slots = slots;
        self.built = Some((version, conf_ver));
    }

    /// Records `MsgAppend`s for the region copied at `term` and ending at
    /// `end`; returns the high-water mark to write. A copy from a newer term
    /// starts the mark over at `end`; one from an older term (a copy delayed
    /// past this store's next term as leader) is not written at all (`None`)
    /// and leaves the mark alone.
    fn raise_on_copy(&mut self, end: u64, term: u64) -> Option<u64> {
        match term.cmp(&self.leader_term) {
            std::cmp::Ordering::Less => return None,
            std::cmp::Ordering::Greater => {
                self.high_water = end;
                self.leader_term = term;
            }
            std::cmp::Ordering::Equal => self.high_water = self.high_water.max(end),
        }
        Some(self.high_water)
    }

    /// Handles a NACK from the switch `slot` names (or, if no follower of the
    /// region is behind it any more, from the switch `reply.magic` names): it
    /// refused a write because it carried another boot ID, and reported its
    /// own.
    ///
    /// * **Adoption.** If the NACK answers a write sent under the switch's
    ///   current boot ID (its echoed marker), the switch has rebooted since:
    ///   the current ID becomes the NACK's (compare-and-swap). The write dedupe
    ///   is keyed on the boot ID, so every region's next copy behind that
    ///   switch then goes out under the new ID.
    /// * **Re-seed.** Then, if the NACK's boot ID is current (just adopted, or
    ///   adopted earlier while this write was in flight), the region is
    ///   re-seeded on that switch: its high-water mark, at the last term this
    ///   store led it in, under that ID. A switch accepts no write for the
    ///   region, and so stamps nothing usable for it, until one arrives
    ///   carrying its boot ID; this is what brings assist back after a reboot.
    ///   Other regions recover through their next copied `MsgAppend` or idle
    ///   refresh. A lost re-seed is retried the same way.
    /// * **Stale.** A NACK whose marker is not the current ID and whose boot ID
    ///   is not current either answers an older write and names an older boot
    ///   (e.g. delayed across a second reboot). It is ignored: adopting it
    ///   would roll the switch back to a dead boot.
    fn handle_nack(
        &mut self,
        slot: Option<usize>,
        reply: &SwitchReply,
        out: &mut Vec<StagedSwitchPacket>,
    ) {
        if reply.boot_id == 0 {
            SIDECHANNEL_COUNTERS.nack_invalid.inc();
            return; // never reported by a switch; nothing to adopt
        }
        let boot = match slot {
            Some(i) => self.slots[i].boot.clone(),
            None => self.sc.switch_boot(reply.magic),
        };
        let current = boot.load(Ordering::SeqCst);
        let mut adopted = false;
        if reply.marker_fits
            && reply.marker == current
            && reply.boot_id != current
            && boot
                .compare_exchange(current, reply.boot_id, Ordering::SeqCst, Ordering::SeqCst)
                .is_ok()
        {
            adopted = true;
            info!("UDP sidechannel switch boot ID changed; re-seeding";
                "magic" => format!("{:04x}", reply.magic), "region_id" => self.region_id,
                "old_boot_id" => current, "boot_id" => reply.boot_id);
        }
        // The boot ID first, then the mark (see `switch_write`).
        let boot_id = boot.load(Ordering::SeqCst);
        #[cfg(test)]
        self.sc.run_test_hook("reseed");
        if reply.boot_id != boot_id {
            SIDECHANNEL_COUNTERS.nack_stale.inc();
            let n = self.sc.stale_nacks.fetch_add(1, Ordering::Relaxed) + 1;
            if n % 128 == 1 {
                info!("ignoring stale switch NACK";
                    "magic" => format!("{:04x}", reply.magic), "region_id" => self.region_id,
                    "boot_id" => reply.boot_id, "marker" => reply.marker, "total" => n);
            }
            return;
        }
        if adopted {
            SIDECHANNEL_COUNTERS.nack_adopted.inc();
        } else {
            SIDECHANNEL_COUNTERS.nack_current.inc();
        }
        let (Some(i), high_water) = (slot, self.high_water) else {
            return;
        };
        if high_water == 0 {
            return;
        }
        out.push(switch_write(
            self.sc.store_id,
            self.region_id,
            &self.slots[i],
            boot_id,
            high_water,
            self.leader_term,
            SwitchPacketKind::Reseed,
        ));
    }
}

impl RegionSwitchTap for UdpRegionTap {
    /// The tap. Stages, per switch behind the region's followers, at most one
    /// datagram for this batch of outgoing raft messages:
    ///
    /// * A write, if the batch copies entries to a follower behind the switch
    ///   and the (boot ID, term, mark) is newer than the last write to it. It
    ///   writes the region's high-water mark, not the `MsgAppend`s' own end
    ///   index: a lagging peer's `MsgAppend`s end below indexes the switch has
    ///   already reflected, and after a reboot whichever write lands first must
    ///   cover all of them (SAFE-1). Its term is the `MsgAppend`s' own, a term
    ///   in which this store led the region; never the store's current term.
    ///   `MsgAppend`s without entries (commit notifications) never write.
    /// * Otherwise a mirrored `MsgAskAckIndex`, if the batch asks a lease
    ///   holder behind the switch: its reflection carries the register,
    ///   credited to every lease holder behind the switch.
    fn on_outgoing(
        &mut self,
        region: &metapb::Region,
        msgs: &[RaftMessage],
        out: &mut Vec<StagedSwitchPacket>,
    ) {
        // The batch's highest (term, end index) copied, the stores it copies
        // entries to, and the stores it asks.
        let mut copy: Option<(u64, u64)> = None;
        let mut copied_to: SmallVec<[u64; 8]> = SmallVec::new();
        let mut asked: SmallVec<[u64; 4]> = SmallVec::new();
        for m in msgs {
            let inner = m.get_message();
            match inner.get_msg_type() {
                MessageType::MsgAppend => {
                    let n = inner.get_entries().len() as u64;
                    if n == 0 {
                        continue;
                    }
                    let copied = (inner.get_term(), inner.get_index() + n);
                    if copy.map_or(true, |c| copied > c) {
                        copy = Some(copied);
                    }
                    copied_to.push(m.get_to_peer().get_store_id());
                }
                MessageType::MsgAskAckIndex => asked.push(m.get_to_peer().get_store_id()),
                _ => {}
            }
        }
        if copy.is_none() && asked.is_empty() {
            return;
        }
        self.ensure_slots(region);
        // The boot IDs first, then the mark (see `switch_write`).
        let boots: SmallVec<[u32; 2]> = self
            .slots
            .iter()
            .map(|s| s.boot.load(Ordering::SeqCst))
            .collect();
        #[cfg(test)]
        self.sc.run_test_hook("tap");
        let write = copy.and_then(|(term, end)| Some((term, self.raise_on_copy(end, term)?)));
        for (slot, boot_id) in self.slots.iter_mut().zip(boots) {
            let behind = |stores: &[u64]| stores.iter().any(|s| slot.follower_stores.contains(s));
            let (copied_behind, asked_behind) = (behind(&copied_to), behind(&asked));
            if let Some((term, high_water)) = write
                && copied_behind
            {
                if slot.record_last_sent(boot_id, term, high_water) {
                    out.push(switch_write(
                        self.sc.store_id,
                        self.region_id,
                        slot,
                        boot_id,
                        high_water,
                        term,
                        SwitchPacketKind::Write,
                    ));
                    // Its reply carries the register: no ask on top.
                    continue;
                }
            }
            if asked_behind {
                // Not a write: no value, boot ID or term, and never NACKed.
                let bytes = encode(&WireMsg {
                    magic: slot.magic,
                    msg_type: wire_type(MessageType::MsgAskAckIndex),
                    to: slot.path_store,
                    from: self.sc.store_id,
                    region_id: self.region_id,
                    ..Default::default()
                });
                out.push(StagedSwitchPacket {
                    kind: SwitchPacketKind::Ask,
                    bytes,
                    socket: slot.socket.clone(),
                    dest: slot.dest,
                });
            }
        }
    }

    /// Hands back the credit in a switch's reply to a write or ask on the path
    /// of the switch `reply.magic` names: a promise that every later stamp
    /// that switch gives the region is at least the reply's value, which
    /// covers the reads of every lease holder of the region behind it.
    ///
    /// The promise only holds within one switch boot, so a reply is credited
    /// only if it carries the switch's current boot ID, shared by every path
    /// behind that switch. A reply from any other boot (one sent before a
    /// reboot and delivered late, or an ask answered by a switch that rebooted
    /// since) is dropped. It does not adopt that boot ID: only a NACK does
    /// (`handle_nack`). A reboot seen only here is still found, because the
    /// switch then reports nothing nonzero and the idle refresh writes, which
    /// the switch NACKs.
    ///
    /// The credit is capped at this store's high-water mark for the region
    /// (`capped_credit`), read *before* the boot check.
    fn on_reply(
        &mut self,
        region: &metapb::Region,
        reply: &SwitchReply,
        out: &mut Vec<StagedSwitchPacket>,
    ) -> Option<SwitchCredit<'_>> {
        self.ensure_slots(region);
        let slot = self.slots.iter().position(|s| s.magic == reply.magic);
        if reply.kind == SwitchReplyKind::Nack {
            self.handle_nack(slot, reply, out);
            return None;
        }
        let Some(i) = slot else {
            // No follower of this region behind that switch (any more).
            SIDECHANNEL_COUNTERS.reply_no_route.inc();
            return None;
        };
        // Order matters: the high-water mark first, then the boot check.
        let high_water = self.high_water;
        #[cfg(test)]
        self.sc.run_test_hook("credit");
        let slot = &mut self.slots[i];
        let current = slot.boot.load(Ordering::SeqCst);
        if reply.boot_id != current {
            SIDECHANNEL_COUNTERS.reply_stale_boot.inc();
            let n = self.sc.other_boot_replies.fetch_add(1, Ordering::Relaxed) + 1;
            if n % 128 == 1 {
                info!("dropping switch reply from another boot";
                    "magic" => format!("{:04x}", reply.magic), "region_id" => self.region_id,
                    "boot_id" => reply.boot_id, "switch_boot_id" => current, "total" => n);
            }
            return None;
        }
        if reply.value == 0 {
            // Nothing written for this region in this boot (or its slot holds
            // another region): no information, and no credit.
            self.sc
                .warn_zero_switch_index("MsgAskAckIndexResp", self.region_id);
            SIDECHANNEL_COUNTERS.reply_no_value.inc();
            return None;
        }
        // The switch holds this boot's state for the region: the idle refresh
        // skips it.
        slot.live = true;
        let credit = capped_credit(reply.value, high_water);
        if credit == 0 {
            SIDECHANNEL_COUNTERS.reply_no_mark.inc();
            return None;
        }
        SIDECHANNEL_COUNTERS.reply_credited.inc();
        Some(SwitchCredit {
            index: credit,
            term: reply.term,
            path_peer: slot.path_peer,
            followers: &slot.follower_peers,
        })
    }

    /// Writes the region's high-water mark, at the last term this store led
    /// it in and under each switch's known boot ID, to every switch that has
    /// said nothing nonzero about the region since the previous call. Driven
    /// by raftstore's leader-only `PeerTick::SwitchRegisterRefresh`.
    ///
    /// This restores a register a reboot emptied: the write is NACKed, and the
    /// NACK adopts the new boot ID and re-seeds (`handle_nack`). One write per
    /// (switch, region): each switch holds one register and one boot ID for
    /// every path behind it. It bypasses the write dedupe on purpose: it is a
    /// retransmission.
    fn on_refresh(&mut self, region: &metapb::Region, out: &mut Vec<StagedSwitchPacket>) {
        if self.high_water == 0 {
            // Never tapped anything for this region; nothing to restore.
            return;
        }
        self.ensure_slots(region);
        for slot in self.slots.iter_mut() {
            // Swap-and-test: a real answer since the last pass means the switch
            // is live. The refresh's own reflection sets the flag, so a fully
            // idle switch is refreshed every OTHER tick.
            if std::mem::replace(&mut slot.live, false) {
                continue;
            }
            // The boot ID first, then the mark (see `switch_write`).
            let boot_id = slot.boot.load(Ordering::SeqCst);
            #[cfg(test)]
            self.sc.run_test_hook("refresh");
            out.push(switch_write(
                self.sc.store_id,
                self.region_id,
                slot,
                boot_id,
                self.high_water,
                self.leader_term,
                SwitchPacketKind::Refresh,
            ));
        }
    }
}

/// Stages a write (`MsgAppend`) of `high_water` at `term` for `region_id` to
/// the switch of `slot`, under `boot_id`. The switch applies it only if the
/// boot ID is its own and NACKs it otherwise; either way it echoes `marker`,
/// which names the ID the write was sent under, so a NACK can be matched to it
/// (`handle_nack`). The switch keeps only the low 32 bits of the term.
///
/// **Ordering (SAFE-1):** callers load `boot_id` from the switch's cell
/// *before* they read `high_water`. A credit is capped at a mark read before
/// its own boot check passed, and an adoption happens after that check; so a
/// write that carries the adopted ID read its mark after the adoption, and
/// covers the credit. A region's writes and credits all run on its raftstore
/// thread, so none of its credits can fall between the two steps; the order
/// is kept so that the argument does not depend on that.
fn switch_write(
    local_store: u64,
    region_id: u64,
    slot: &SwitchSlot,
    boot_id: u32,
    high_water: u64,
    term: u64,
    kind: SwitchPacketKind,
) -> StagedSwitchPacket {
    let bytes = encode(&WireMsg {
        magic: slot.magic,
        msg_type: wire_type(MessageType::MsgAppend),
        to: slot.path_store,
        from: local_store,
        marker: u64::from(boot_id),
        value: high_water,
        region_id,
        boot_id,
        term: term as u32,
    });
    StagedSwitchPacket {
        kind,
        bytes,
        socket: slot.socket.clone(),
        dest: slot.dest,
    }
}

#[cfg(test)]
mod tests {
    use std::cell::RefCell;

    use crossbeam::channel::{unbounded, Sender};
    use futures::executor::block_on;
    use raft::eraftpb::{Entry, Message};
    use raftstore::store::StampWait;

    use super::*;

    // SAFE-1: a switch's reply carrying V promises that every later stamp it
    // gives the region is at least V. A reboot empties the register, so the
    // switch must not stamp anything usable until a write that covers every
    // earlier credit lands, and only a write carrying its new boot ID may land.
    // Ported from etcd's `rafthttp/udp_sidechannel_safe1_test.go`, per region,
    // and to one write per (switch, region).

    /// This store: the region's leader.
    const LEADER: u64 = 1;
    /// Switch slot 7, tag 2.
    const REGION: u64 = 2 * 1024 + 7;
    const OTHER_REGION: u64 = 3 * 1024 + 9;
    const TEST_BOOT: u32 = 0xB007_0001;
    const MAGIC: u16 = DEFAULT_UDP_SIDECHANNEL_MAGIC;
    const OTHER_MAGIC: u16 = 0xBEEF;
    const T_APPEND: u8 = MessageType::MsgAppend as i32 as u8;
    const T_READ_INDEX: u8 = MessageType::MsgReadIndex as i32 as u8;
    const T_ASK: u8 = MessageType::MsgAskAckIndex as i32 as u8;
    const T_REPLY: u8 = MessageType::MsgAskAckIndexResp as i32 as u8;

    /// Records each reply a reader routed to a region's mailbox, and refuses
    /// regions this store does not have, as raftstore's router does.
    #[derive(Clone)]
    struct RecRouter {
        tx: Sender<(u64, SwitchReply)>,
        regions: Arc<Mutex<HashSet<u64>>>,
    }

    impl SwitchReplyRouter for RecRouter {
        fn route_switch_reply(&self, region_id: u64, reply: SwitchReply) -> bool {
            self.regions.lock().unwrap().contains(&region_id)
                && self.tx.send((region_id, reply)).is_ok()
        }

        fn clone_router(&self) -> Box<dyn SwitchReplyRouter> {
            Box::new(self.clone())
        }
    }

    /// A region this store leads, with the tap its `Peer` would own.
    struct LedRegion {
        region: metapb::Region,
        tap: UdpRegionTap,
    }

    /// The sidechannel of store `LEADER` with no loops running, plus what
    /// raftstore does with it: tests stage datagrams through the regions' taps
    /// and take them off `out`, and deliver switch answers through the reader
    /// path, which routes them to the taps the way the region's FSM does.
    struct Harness {
        sc: Arc<UdpSidechannel>,
        router: RecRouter,
        routed: Receiver<(u64, SwitchReply)>,
        regions: RefCell<HashMap<u64, LedRegion>>,
        out: RefCell<Vec<StagedSwitchPacket>>,
        /// Credits the FSM would step into raft: (store, index, term, the
        /// region's mark when the reply arrived).
        credited: RefCell<Vec<(u64, u64, u32, u64)>>,
    }

    fn new_peer(store_id: u64) -> metapb::Peer {
        let mut p = metapb::Peer::default();
        p.set_id(100 + store_id);
        p.set_store_id(store_id);
        p
    }

    /// A `MsgAppend` from `LEADER` to `to_store` carrying entries
    /// `prev + 1 ..= prev + n` (none: a commit notification).
    fn append(region_id: u64, to_store: u64, term: u64, prev: u64, n: usize) -> RaftMessage {
        let mut m = Message::default();
        m.set_msg_type(MessageType::MsgAppend);
        m.set_term(term);
        m.set_index(prev);
        m.set_entries(vec![Entry::default(); n].into());
        wrap(region_id, to_store, m)
    }

    /// A `MsgAskAckIndex` to `to_store`, marked redundant if `redundant`.
    fn ask(region_id: u64, to_store: u64, redundant: bool) -> RaftMessage {
        let mut m = Message::default();
        m.set_msg_type(MessageType::MsgAskAckIndex);
        m.set_reject(redundant);
        wrap(region_id, to_store, m)
    }

    fn wrap(region_id: u64, to_store: u64, mut m: Message) -> RaftMessage {
        m.set_from(100 + LEADER);
        m.set_to(100 + to_store);
        let mut rm = RaftMessage::default();
        rm.set_region_id(region_id);
        rm.mut_region_epoch().set_conf_ver(1);
        rm.mut_region_epoch().set_version(1);
        rm.set_from_peer(new_peer(LEADER));
        rm.set_to_peer(new_peer(to_store));
        rm.set_message(m);
        rm
    }

    fn reply(from: u64, region_id: u64, value: u64, boot_id: u32, term: u32) -> WireMsg {
        WireMsg {
            magic: MAGIC,
            msg_type: T_REPLY,
            to: LEADER,
            from,
            value,
            region_id,
            boot_id,
            term,
            ..Default::default()
        }
    }

    /// A NACK naming `boot_id`, answering a write sent under `sent_under`
    /// (the echoed marker).
    fn nack(from: u64, region_id: u64, boot_id: u32, sent_under: u32) -> WireMsg {
        WireMsg {
            magic: MAGIC,
            msg_type: MSG_SWITCH_NACK,
            to: LEADER,
            from,
            marker: u64::from(sent_under),
            region_id,
            boot_id,
            ..Default::default()
        }
    }

    impl Harness {
        fn new() -> Harness {
            let listener = UdpSocket::bind("127.0.0.1:0").unwrap();
            let (gate, _gate_rx) = SwitchReadGate::new();
            let (tx, routed) = unbounded();
            let router = RecRouter {
                tx,
                regions: Arc::new(Mutex::new(HashSet::new())),
            };
            let sc =
                UdpSidechannel::with_listener(LEADER, 0, listener, Box::new(router.clone()), gate);
            Harness {
                sc,
                router,
                routed,
                regions: RefCell::default(),
                out: RefCell::default(),
                credited: RefCell::default(),
            }
        }

        /// Attaches `store_id` behind the `MAGIC` switch, without a socket or
        /// reader thread, and sets that switch's known boot ID to `boot_id`.
        fn add_peer(&self, store_id: u64, boot_id: u32) {
            self.add_peer_behind(store_id, MAGIC);
            self.set_boot(MAGIC, boot_id);
        }

        /// Attaches `store_id` behind the switch with `magic` (replacing any
        /// path it had).
        fn add_peer_behind(&self, store_id: u64, magic: u16) {
            self.add_unconnected_peer(store_id, magic, "127.0.0.1:9".parse().unwrap());
        }

        fn add_unconnected_peer(&self, store_id: u64, magic: u16, remote: SocketAddr) {
            let boot = self.sc.switch_boot(magic);
            self.sc.peers.lock().unwrap().insert(
                store_id,
                PeerEntry {
                    remote,
                    magic,
                    conn: None,
                    refcount: 1,
                    boot,
                    reader_stop: Arc::new(AtomicBool::new(false)),
                    reader_handle: None,
                },
            );
            self.sc.paths_version.fetch_add(1, Ordering::Release);
        }

        fn detach(&self, store_id: u64) {
            self.sc.peers.lock().unwrap().remove(&store_id);
            self.sc.paths_version.fetch_add(1, Ordering::Release);
        }

        /// Registers a one-shot hook at a named point (see `test_hooks`).
        fn hook(&self, point: &'static str, f: impl FnOnce(&UdpSidechannel) + Send + 'static) {
            self.sc
                .test_hooks
                .lock()
                .unwrap()
                .insert(point, Box::new(f));
        }

        fn set_boot(&self, magic: u16, boot_id: u32) {
            self.sc.switch_boot(magic).store(boot_id, Ordering::SeqCst);
        }

        fn boot(&self, magic: u16) -> u32 {
            self.sc.switch_boot(magic).load(Ordering::SeqCst)
        }

        /// This store leads `region_id`, whose followers are `followers`.
        fn lead(&self, region_id: u64, followers: &[u64]) {
            let mut region = metapb::Region::default();
            region.set_id(region_id);
            region.mut_region_epoch().set_conf_ver(1);
            region.mut_region_epoch().set_version(1);
            region.mut_peers().push(new_peer(LEADER));
            for &store in followers {
                region.mut_peers().push(new_peer(store));
            }
            self.router.regions.lock().unwrap().insert(region_id);
            self.regions.borrow_mut().insert(
                region_id,
                LedRegion {
                    region,
                    tap: UdpRegionTap::new(self.sc.clone(), region_id),
                },
            );
        }

        /// A conf change: the region's followers become `followers`.
        fn set_followers(&self, region_id: u64, followers: &[u64]) {
            let mut regions = self.regions.borrow_mut();
            let region = &mut regions.get_mut(&region_id).unwrap().region;
            let conf_ver = region.get_region_epoch().get_conf_ver() + 1;
            region.mut_region_epoch().set_conf_ver(conf_ver);
            region.clear_peers();
            region.mut_peers().push(new_peer(LEADER));
            for &store in followers {
                region.mut_peers().push(new_peer(store));
            }
        }

        /// One batch of the region's outgoing raft messages, as
        /// `Peer::send_raft_messages` hands it to the tap.
        fn send(&self, region_id: u64, msgs: Vec<RaftMessage>) {
            let mut regions = self.regions.borrow_mut();
            let r = regions.get_mut(&region_id).expect("not leading the region");
            r.tap
                .on_outgoing(&r.region, &msgs, &mut self.out.borrow_mut());
        }

        /// A batch copying one `MsgAppend` to `to_store` (entries
        /// `prev + 1 ..= prev + n`).
        fn tap(&self, region_id: u64, to_store: u64, term: u64, prev: u64, n: usize) {
            self.send(region_id, vec![append(region_id, to_store, term, prev, n)]);
        }

        /// The region's idle-refresh tick.
        fn refresh(&self, region_id: u64) {
            let mut regions = self.regions.borrow_mut();
            let r = regions.get_mut(&region_id).unwrap();
            r.tap.on_refresh(&r.region, &mut self.out.borrow_mut());
        }

        /// Everything staged so far, decoded.
        fn drain(&self) -> Vec<WireMsg> {
            self.out
                .borrow_mut()
                .drain(..)
                .map(|p| decode(&p.bytes))
                .collect()
        }

        /// Delivers `m` the way the reader of the path it arrives on would (the
        /// listener's, for a store with no path), then hands what it routed to
        /// the regions' taps, as their FSMs would.
        fn handle(&self, m: &WireMsg) {
            let path = self
                .sc
                .peers
                .lock()
                .unwrap()
                .get(&m.from)
                .map(|e| ReaderPath {
                    store_id: m.from,
                    magic: e.magic,
                });
            self.sc.handle_msg(&encode(m), path, &self.router);
            for (region_id, reply) in self.routed.try_iter() {
                let mut regions = self.regions.borrow_mut();
                let r = regions.get_mut(&region_id).unwrap();
                let high_water = r.tap.high_water;
                let credit = r
                    .tap
                    .on_reply(&r.region, &reply, &mut self.out.borrow_mut());
                if let Some(c) = credit {
                    let mut credited = self.credited.borrow_mut();
                    for &peer in c.followers {
                        credited.push((peer - 100, c.index, c.term, high_water));
                    }
                }
            }
        }

        /// Every credit since the last call: `(store, index, mark)`.
        fn credits(&self) -> Vec<(u64, u64, u64)> {
            self.credited
                .borrow_mut()
                .drain(..)
                .map(|(store, index, _, high_water)| (store, index, high_water))
                .collect()
        }

        fn high_water(&self, region_id: u64) -> u64 {
            self.regions.borrow()[&region_id].tap.high_water
        }

        fn leader_term(&self, region_id: u64) -> u64 {
            self.regions.borrow()[&region_id].tap.leader_term
        }

        /// Whether the switch with `magic` answered for the region since the
        /// last refresh pass.
        fn live(&self, region_id: u64, magic: u16) -> bool {
            self.regions.borrow()[&region_id]
                .tap
                .slots
                .iter()
                .find(|s| s.magic == magic)
                .map_or(false, |s| s.live)
        }

        /// Delivers `pkts` through `sw`, hands its reflections back, and keeps
        /// going until nothing more is staged (NACKs stage re-seeds).
        fn deliver(&self, sw: &mut FakeSwitch, pkts: Vec<WireMsg>) {
            let mut pkts = pkts;
            for _ in 0..100 {
                if pkts.is_empty() {
                    return;
                }
                for p in pkts {
                    if let Some(r) = sw.process(&encode(&p)) {
                        if r.msg_type == T_REPLY || r.msg_type == MSG_SWITCH_NACK {
                            self.handle(&r);
                        }
                    }
                }
                pkts = self.drain();
            }
            panic!("sidechannel never settled");
        }

        fn pump(&self, sw: &mut FakeSwitch) {
            let pkts = self.drain();
            self.deliver(sw, pkts);
        }
    }

    /// `tack-switch-tikv-multiregion.p4`'s sidechannel contract (TIKV.md
    /// "Wire format"), in memory. Boot IDs are deterministic so tests can name
    /// them.
    struct FakeSwitch {
        boots: u32,
        boot_id: u32,
        slots: HashMap<u64, Slot>,
    }

    #[derive(Clone, Copy, Default)]
    struct Slot {
        value: u32,
        tag: u32,
        term: u32,
    }

    /// RFC 1982 compare on the 32 bits the register keeps.
    fn wrap_gt(a: u32, b: u32) -> bool {
        (a.wrapping_sub(b) as i32) > 0
    }

    impl FakeSwitch {
        fn new() -> FakeSwitch {
            FakeSwitch {
                boots: 0,
                boot_id: 0,
                slots: HashMap::new(),
            }
        }

        fn reboot(&mut self) {
            self.boots += 1;
            self.boot_id = 0;
            self.slots.clear();
        }

        fn hit(&self, region_id: u64) -> Option<Slot> {
            self.slots
                .get(&(region_id % 1024))
                .copied()
                .filter(|s| s.tag == (region_id >> 10) as u32)
        }

        /// What the switch would stamp on a read for `region_id` right now.
        fn stamp(&self, region_id: u64) -> SwitchStamp {
            self.hit(region_id).map_or_else(SwitchStamp::default, |s| {
                SwitchStamp::new(u64::from(s.value), s.term)
            })
        }

        /// Processes one packet; returns what it sends on (a reflection, or a
        /// stamped read), or `None` if it forwards the packet unchanged.
        fn process(&mut self, pkt: &[u8]) -> Option<WireMsg> {
            let mut m = decode(pkt);
            if m.magic != MAGIC {
                return None;
            }
            if self.boot_id == 0 {
                self.boot_id = 0xB007_0000 | ((self.boots + 1) << 1) | 1;
            }
            let (idx, tag) = (m.region_id % 1024, (m.region_id >> 10) as u32);
            let hit = self.hit(m.region_id);
            let reflect = match m.msg_type {
                T_APPEND if m.boot_id == self.boot_id => {
                    let v = m.value as u32;
                    let s = self.slots.entry(idx).or_default();
                    if hit.is_some() {
                        // One (term, index) pair, compared term first.
                        if m.term > s.term {
                            (s.value, s.term) = (v, m.term);
                        } else if m.term == s.term && wrap_gt(v, s.value) {
                            s.value = v;
                        }
                    } else {
                        *s = Slot {
                            value: v,
                            tag,
                            term: m.term,
                        };
                    }
                    m.msg_type = T_REPLY;
                    m.value = u64::from(s.value);
                    m.term = s.term;
                    true
                }
                T_APPEND => {
                    m.msg_type = MSG_SWITCH_NACK;
                    m.value = 0;
                    m.term = hit.map_or(0, |s| s.term);
                    true
                }
                T_ASK => {
                    m.msg_type = T_REPLY;
                    m.value = hit.map_or(0, |s| u64::from(s.value));
                    m.term = hit.map_or(0, |s| s.term);
                    true
                }
                T_READ_INDEX => {
                    m.value = hit.map_or(0, |s| u64::from(s.value));
                    m.term = hit.map_or(0, |s| s.term);
                    false
                }
                _ => return None,
            };
            m.boot_id = self.boot_id;
            if reflect {
                std::mem::swap(&mut m.to, &mut m.from);
            }
            Some(m)
        }
    }

    #[test]
    fn test_wire_round_trip() {
        let m = WireMsg {
            magic: 0xBEEF,
            msg_type: MSG_SWITCH_NACK,
            to: 1,
            from: 2,
            marker: 3,
            value: 4,
            region_id: 5,
            boot_id: 6,
            term: 7,
        };
        let buf = encode(&m);
        assert_eq!(buf.len(), 51);
        assert_eq!(&buf[43..47], &6u32.to_be_bytes());
        assert_eq!(&buf[47..51], &7u32.to_be_bytes());
        assert_eq!(decode(&buf), m);
        // A longer payload decodes the same; the tail is ignored.
        let mut long = buf.to_vec();
        long.extend_from_slice(&[0xFF; 9]);
        assert_eq!(decode(&long), m);
    }

    /// The SAFE-1 sequence. Up-to-date A (2) and lagging B (3) get the same
    /// batch; its one write takes the register to 100 and both are credited
    /// with it. The switch reboots. Whatever write reaches it next (a new
    /// entry, the idle refresh, or B's catch-up copy after a lost re-seed),
    /// nothing may be stamped below 100: a stale write is NACKed, and the
    /// re-seed carries the high-water mark under the new boot ID.
    #[test]
    fn test_switch_reboot_reseed_covers_credit() {
        for variant in ["next-append", "idle-refresh", "reseed-lost"] {
            let h = Harness::new();
            h.add_peer(2, 0);
            h.add_peer(3, 0);
            h.lead(REGION, &[2, 3]);
            let mut sw = FakeSwitch::new();

            // B lags: its MsgAppend ends at 50, but the batch's one write carries
            // the high-water mark. It draws a NACK (no boot ID known yet); the
            // re-seed is then credited to both followers behind the switch.
            h.send(
                REGION,
                vec![append(REGION, 2, 5, 99, 1), append(REGION, 3, 5, 49, 1)],
            );
            h.pump(&mut sw);
            assert_eq!(
                h.credits(),
                vec![(2, 100, 100), (3, 100, 100)],
                "{}",
                variant
            );
            // Re-seeds are retransmissions and don't record the dedupe, so the
            // first copy after the adoption (B's next) writes the mark once
            // more, now under the adopted ID.
            h.tap(REGION, 3, 5, 50, 1);
            h.pump(&mut sw);
            assert_eq!(
                h.credits(),
                vec![(2, 100, 100), (3, 100, 100)],
                "{}",
                variant
            );

            sw.reboot();
            assert_eq!(sw.stamp(REGION), SwitchStamp::default());

            match variant {
                "next-append" => {
                    // B's next catch-up MsgAppend does not raise the high-water
                    // mark, so it writes nothing; a new entry for A does, and
                    // its write is NACKed and re-seeds.
                    h.tap(REGION, 3, 5, 51, 1);
                    assert!(h.drain().is_empty(), "a catch-up below the mark wrote");
                    h.tap(REGION, 2, 5, 100, 1);
                }
                "idle-refresh" => {
                    // The first pass clears the flag the credit set.
                    h.refresh(REGION);
                    assert!(h.drain().is_empty(), "refreshed a live switch");
                    h.refresh(REGION);
                }
                "reseed-lost" => {
                    // The refresh learns the new boot ID from its NACK, but the
                    // re-seed that NACK triggers is lost.
                    h.refresh(REGION);
                    h.refresh(REGION);
                    let w = h.drain();
                    assert_eq!(w.len(), 1);
                    let r = sw.process(&encode(&w[0])).unwrap();
                    assert_eq!(r.msg_type, MSG_SWITCH_NACK);
                    h.handle(&r);
                    assert_eq!(h.drain().len(), 1, "want the re-seed (dropped)");
                    // The dedupe is keyed on the boot ID, so B's catch-up copy
                    // (ending at 60) writes the mark under the new ID: the
                    // first write the new boot accepts.
                    h.tap(REGION, 3, 5, 59, 1);
                }
                _ => unreachable!(),
            }
            h.pump(&mut sw);
            let credits = h.credits();
            assert!(!credits.is_empty(), "{}: no re-seed credited", variant);
            for (store, index, _) in credits {
                assert!(
                    index >= 100,
                    "{}: post-reboot credit {} to {} is below the pre-reboot credit 100",
                    variant,
                    index,
                    store
                );
            }
            let st = sw.stamp(REGION);
            assert!(
                st.index >= 100 && st.term == 5,
                "{}: post-reboot stamp {:?}",
                variant,
                st
            );
        }
    }

    /// A write sent before a reboot and delivered after it carries the old boot
    /// ID. The new switch must not apply it, and stamps nothing until a write
    /// with its own boot ID lands; the NACK the stale write draws makes the
    /// leader re-seed with its high-water mark, not the stale value.
    #[test]
    fn test_delayed_pre_reboot_write_rejected() {
        let h = Harness::new();
        h.add_peer(2, 0);
        h.lead(REGION, &[2]);
        let mut sw = FakeSwitch::new();
        h.tap(REGION, 2, 5, 99, 1);
        h.pump(&mut sw);
        assert_eq!(h.credits().len(), 1);
        let old_boot = sw.boot_id;
        assert_eq!(h.boot(MAGIC), old_boot);

        sw.reboot();

        // The delayed write: an older, lower value under the old boot.
        let stale = WireMsg {
            magic: MAGIC,
            msg_type: T_APPEND,
            to: 2,
            from: LEADER,
            value: 50,
            marker: u64::from(old_boot),
            region_id: REGION,
            boot_id: old_boot,
            term: 5,
        };
        let r = sw.process(&encode(&stale)).unwrap();
        assert_eq!(
            r.marker,
            u64::from(old_boot),
            "the switch echoes the marker"
        );
        assert!(
            r.msg_type == MSG_SWITCH_NACK
                && r.value == 0
                && r.boot_id != old_boot
                && r.boot_id != 0,
            "stale write answered {:?}, want a NACK carrying the new boot ID",
            r
        );
        assert_eq!(
            sw.stamp(REGION),
            SwitchStamp::default(),
            "the stale write landed"
        );

        h.handle(&r);
        assert_eq!(h.boot(MAGIC), r.boot_id);
        let reseed = h.drain();
        assert_eq!(reseed.len(), 1);
        let w = reseed[0];
        assert_eq!(
            (
                w.msg_type,
                w.value,
                w.boot_id,
                w.marker,
                w.term,
                w.region_id,
                w.to
            ),
            (T_APPEND, 100, r.boot_id, u64::from(r.boot_id), 5, REGION, 2)
        );
        h.deliver(&mut sw, reseed);
        assert_eq!(h.credits(), vec![(2, 100, 100)]);
        assert_eq!(sw.stamp(REGION), SwitchStamp::new(100, 5));
    }

    /// A reply that does not carry the switch's current boot ID (a pre-reboot
    /// reply delivered late) is dropped. It credits nothing, does not mark the
    /// switch live, and does not adopt its boot ID, which would roll the
    /// switch back to a dead boot.
    #[test]
    fn test_reply_from_other_boot_not_credited() {
        let h = Harness::new();
        h.add_peer(2, TEST_BOOT);
        h.lead(REGION, &[2]);
        h.tap(REGION, 2, 5, 99, 1);
        assert_eq!(h.drain().len(), 1);

        h.handle(&reply(2, REGION, 900, TEST_BOOT + 2, 5));

        assert!(h.credits().is_empty());
        assert_eq!(h.high_water(REGION), 100);
        assert!(!h.live(REGION, MAGIC));
        assert_eq!(h.boot(MAGIC), TEST_BOOT);
        assert!(
            h.drain().is_empty(),
            "a reply from another boot triggered writes"
        );
    }

    /// SAFE-1: a credit is capped at this store's own high-water mark for the
    /// region, and at the 32 bits the switch's register keeps. A reply above
    /// the mark (a deposed leader's stale-high register) never raises the
    /// mark, so it cannot outlive a reboot through this store's re-seeds.
    #[test]
    fn test_credit_capped_at_high_water() {
        let h = Harness::new();
        h.add_peer(2, TEST_BOOT);
        h.lead(REGION, &[2]);
        h.lead(OTHER_REGION, &[2]);
        h.tap(REGION, 2, 5, 99, 1);
        h.drain();

        h.handle(&reply(2, REGION, 900, TEST_BOOT, 5));
        assert_eq!(h.credits(), vec![(2, 100, 100)]);
        assert_eq!(h.high_water(REGION), 100, "a credit raised the mark");
        assert!(h.live(REGION, MAGIC));
        // Below the mark, the reply's own value.
        h.handle(&reply(2, REGION, 60, TEST_BOOT, 5));
        assert_eq!(h.credits(), vec![(2, 60, 100)]);
        // Only the low 32 bits are the switch's promise.
        h.handle(&reply(2, REGION, (1 << 32) + 50, TEST_BOOT, 5));
        assert_eq!(h.credits(), vec![(2, 50, 100)]);
        // Refreshes carry the mark, not the reply.
        h.refresh(REGION); // clears the flag
        h.refresh(REGION);
        assert_eq!(h.drain()[0].value, 100);

        // A reply of 0 (nothing written for the region in this boot) is no
        // information and no credit; neither is any reply for a region this
        // store never copied an index for (mark 0).
        h.handle(&reply(2, REGION, 0, TEST_BOOT, 0));
        h.handle(&reply(2, OTHER_REGION, 900, TEST_BOOT, 5));
        assert!(h.credits().is_empty());

        assert_eq!(capped_credit(900, 100), 100);
        assert_eq!(capped_credit(60, 100), 60);
        assert_eq!(capped_credit((7 << 32) + 5, 1 << 40), 5);
        assert_eq!(capped_credit(0, 100), 0);
    }

    /// SAFE-1: a reply's boot check comes after the mark its credit is capped
    /// at is read. An adoption landing between the two (a NACK handled for
    /// another region on another raftstore thread) makes the check fail, so
    /// the reply is dropped rather than credited at a mark read before the
    /// adoption.
    #[test]
    fn test_credit_boot_check_follows_the_mark_read() {
        const B1: u32 = 0xB007_0003;
        const B2: u32 = 0xB007_0005;
        let h = Harness::new();
        h.add_peer(2, B1);
        h.lead(REGION, &[2]);
        h.tap(REGION, 2, 5, 99, 1);
        h.drain();

        h.hook("credit", |sc| {
            sc.switch_boot(MAGIC).store(B2, Ordering::SeqCst)
        });
        h.handle(&reply(2, REGION, 100, B1, 5));
        assert!(
            h.credits().is_empty(),
            "credited under a boot ID superseded after the mark was read"
        );
        h.handle(&reply(2, REGION, 100, B2, 5));
        assert_eq!(h.credits(), vec![(2, 100, 100)]);
    }

    /// Credit-all: a reply from a switch is credited, at the same capped value,
    /// to every follower of that region behind that switch (raftstore then
    /// steps it for the lease holders among them), and to nobody else: not a
    /// follower behind another switch, not another region's follower.
    #[test]
    fn test_reply_credits_every_follower_behind_that_switch() {
        let h = Harness::new();
        for store in [2, 3, 5, 6] {
            h.add_peer(store, TEST_BOOT);
        }
        h.add_peer_behind(4, OTHER_MAGIC);
        h.set_boot(OTHER_MAGIC, TEST_BOOT);
        // REGION: 2, 3 and 5 behind MAGIC, 4 behind OTHER_MAGIC. 6 follows
        // only OTHER_REGION.
        h.lead(REGION, &[2, 3, 4, 5]);
        h.lead(OTHER_REGION, &[6]);
        h.tap(REGION, 2, 5, 99, 1);
        h.tap(OTHER_REGION, 6, 5, 9, 1);
        h.drain();

        h.handle(&reply(2, REGION, 900, TEST_BOOT, 5));
        assert_eq!(
            h.credits(),
            vec![(2, 100, 100), (3, 100, 100), (5, 100, 100)]
        );
        // The same from another path behind that switch.
        h.handle(&reply(3, REGION, 50, TEST_BOOT, 5));
        assert_eq!(h.credits(), vec![(2, 50, 100), (3, 50, 100), (5, 50, 100)]);
        // The other switch's reply credits only the follower behind it.
        let mut theirs = reply(4, REGION, 80, TEST_BOOT, 5);
        theirs.magic = OTHER_MAGIC;
        h.handle(&theirs);
        assert_eq!(h.credits(), vec![(4, 80, 100)]);

        // A reply that earns no credit (another boot, value 0) credits nobody.
        h.handle(&reply(2, REGION, 900, TEST_BOOT + 2, 5));
        h.handle(&reply(2, REGION, 0, TEST_BOOT, 5));
        assert!(h.credits().is_empty());
    }

    /// SAFE-1: every write loads the boot ID it carries before it reads the
    /// region's high-water mark. An adoption landing between the two leaves
    /// the write under the ID loaded first, which a rebooted switch NACKs
    /// rather than applies: the tap, the idle refresh and the re-seed alike.
    #[test]
    fn test_writes_load_boot_id_before_the_mark() {
        const B1: u32 = 0xB007_0003;
        const B2: u32 = 0xB007_0005;
        const B3: u32 = 0xB007_0007;
        const B4: u32 = 0xB007_0009;
        let h = Harness::new();
        h.add_peer(2, B1);
        h.lead(REGION, &[2]);

        h.hook("tap", |sc| {
            sc.switch_boot(MAGIC).store(B2, Ordering::SeqCst)
        });
        h.tap(REGION, 2, 5, 99, 1);
        let w = h.drain();
        assert_eq!(
            (w.len(), w[0].boot_id, w[0].marker, w[0].value),
            (1, B1, u64::from(B1), 100)
        );

        h.hook("refresh", |sc| {
            sc.switch_boot(MAGIC).store(B3, Ordering::SeqCst)
        });
        h.refresh(REGION);
        let w = h.drain();
        assert_eq!((w.len(), w[0].boot_id, w[0].value), (1, B2, 100));

        // A NACK naming the current ID (B3) re-seeds under it, even if another
        // adoption lands right after the re-seed loaded it.
        h.hook("reseed", |sc| {
            sc.switch_boot(MAGIC).store(B4, Ordering::SeqCst)
        });
        h.handle(&nack(2, REGION, B3, B2));
        let w = h.drain();
        assert_eq!((w.len(), w[0].boot_id, w[0].value), (1, B3, 100));
    }

    /// A NACK answering a write sent under the switch's current boot ID names
    /// its new one; the switch's ID is adopted and the NACK's region re-seeded
    /// with its high-water mark, at the region's leader term, under it. A NACK
    /// naming the already-adopted ID (another region's write was in flight)
    /// re-seeds its region too.
    #[test]
    fn test_nack_adopts_boot_and_reseeds() {
        let h = Harness::new();
        h.add_peer(2, 0);
        h.lead(REGION, &[2]);
        h.lead(OTHER_REGION, &[2]);
        h.lead(REGION + 1, &[2]);
        h.tap(REGION, 2, 6, 699, 1);
        h.tap(OTHER_REGION, 2, 4, 9, 1);
        assert_eq!(h.drain().len(), 2);
        const NEW_BOOT: u32 = 0xB007_0005;

        h.handle(&nack(2, REGION, NEW_BOOT, 0));
        assert_eq!(h.boot(MAGIC), NEW_BOOT);
        let w = h.drain();
        assert_eq!(w.len(), 1, "want one re-seed: {:?}", w);
        assert_eq!(
            (
                w[0].msg_type,
                w[0].value,
                w[0].boot_id,
                w[0].marker,
                w[0].term,
                w[0].region_id,
                w[0].to
            ),
            (T_APPEND, 700, NEW_BOOT, u64::from(NEW_BOOT), 6, REGION, 2)
        );

        // The other region's write, sent under the old ID, is NACKed with the
        // ID already adopted: that region is re-seeded too.
        h.handle(&nack(2, OTHER_REGION, NEW_BOOT, 0));
        let w = h.drain();
        assert_eq!(w.len(), 1);
        assert_eq!(
            (w[0].value, w[0].boot_id, w[0].term, w[0].region_id),
            (10, NEW_BOOT, 4, OTHER_REGION)
        );

        // A region this store never wrote has nothing to re-seed.
        h.handle(&nack(2, REGION + 1, NEW_BOOT, NEW_BOOT));
        assert!(h.drain().is_empty());

        // A boot ID of 0 is never a switch's; ignore it.
        h.handle(&nack(2, REGION, 0, NEW_BOOT));
        assert_eq!(h.boot(MAGIC), NEW_BOOT);
        assert!(h.drain().is_empty());

        // Subsequent copies write under the adopted ID.
        h.tap(REGION, 2, 6, 700, 1);
        let w = h.drain();
        assert_eq!(
            (w[0].value, w[0].boot_id, w[0].marker),
            (701, NEW_BOOT, u64::from(NEW_BOOT))
        );
    }

    /// SAFE-1: a NACK delayed across a second reboot answers a write sent
    /// under an older ID and names an older boot. It is ignored: no rollback to
    /// the dead boot, no re-seed. Writes keep going out under the current ID.
    #[test]
    fn test_delayed_stale_nack_ignored() {
        const B1: u32 = 0xB007_0003;
        const B2: u32 = 0xB007_0005;
        let h = Harness::new();
        h.add_peer(2, 0);
        h.lead(REGION, &[2]);
        h.tap(REGION, 2, 5, 99, 1);
        h.drain();
        // Boot 0 -> B1 -> B2, each adopted from a NACK of a current write.
        h.handle(&nack(2, REGION, B1, 0));
        h.handle(&nack(2, REGION, B2, B1));
        assert_eq!(h.boot(MAGIC), B2);
        assert_eq!(h.drain().len(), 2, "one re-seed per adoption");

        // B1's NACK of the original boot-0 write, delivered last.
        h.handle(&nack(2, REGION, B1, 0));
        assert_eq!(h.boot(MAGIC), B2, "a stale NACK rolled the switch back");
        assert!(h.drain().is_empty(), "a stale NACK re-seeded");
        // A NACK from the current boot of an old write still re-seeds.
        h.handle(&nack(2, REGION, B2, B1));
        assert_eq!(h.drain()[0].boot_id, B2);

        h.tap(REGION, 2, 5, 100, 1);
        assert_eq!(h.drain()[0].boot_id, B2);
    }

    /// SAFE-1: the boot ID belongs to the switch, not the path. Once a NACK on
    /// any path behind a switch adopts its new ID, a pre-reboot reply arriving
    /// late on another path behind it is dropped, not credited.
    #[test]
    fn test_cross_path_late_reply_dropped_after_adoption() {
        const B1: u32 = 0xB007_0003;
        const B2: u32 = 0xB007_0005;
        let h = Harness::new();
        h.add_peer(2, B1);
        h.add_peer(3, B1);
        h.lead(REGION, &[2, 3]);
        h.tap(REGION, 2, 5, 99, 1);
        h.drain();

        // The switch reboots; path 2's next write draws a NACK naming B2.
        h.handle(&nack(2, REGION, B2, B1));
        assert_eq!(h.boot(MAGIC), B2);
        h.drain();

        // A reply from before the reboot, delivered late on path 3.
        h.handle(&reply(3, REGION, 100, B1, 5));
        assert!(
            h.credits().is_empty(),
            "a late pre-reboot reply was credited"
        );
        assert!(!h.live(REGION, MAGIC));
        // Replies under the new ID are credited.
        h.handle(&reply(3, REGION, 100, B2, 5));
        assert_eq!(h.credits(), vec![(2, 100, 100), (3, 100, 100)]);
    }

    /// SAFE-1: the write dedupe is keyed on the boot ID, so adopting a
    /// switch's new ID makes the next copy write again in every region behind
    /// that switch, under the new ID; switches whose ID did not change stay
    /// deduped.
    #[test]
    fn test_adoption_rewrites_every_region_behind_that_switch() {
        const B1: u32 = 0xB007_0003;
        const B2: u32 = 0xB007_0005;
        const OTHER_BOOT: u32 = 0xB007_0101;
        let h = Harness::new();
        h.add_peer(2, B1);
        h.add_peer(3, B1);
        h.add_peer_behind(4, OTHER_MAGIC);
        h.set_boot(OTHER_MAGIC, OTHER_BOOT);
        for region in [REGION, OTHER_REGION] {
            h.lead(region, &[2, 3, 4]);
        }
        let to = |region: u64, stores: &[u64], prev: u64| -> Vec<RaftMessage> {
            stores
                .iter()
                .map(|&s| append(region, s, 5, prev, 1))
                .collect()
        };
        h.send(REGION, to(REGION, &[2, 3, 4], 99));
        h.send(OTHER_REGION, to(OTHER_REGION, &[2, 3, 4], 9));
        let got: Vec<_> = h
            .drain()
            .iter()
            .map(|m| (m.to, m.region_id, m.boot_id))
            .collect();
        assert_eq!(
            got,
            vec![
                (2, REGION, B1),
                (4, REGION, OTHER_BOOT),
                (2, OTHER_REGION, B1),
                (4, OTHER_REGION, OTHER_BOOT)
            ]
        );

        h.handle(&nack(2, REGION, B2, B1));
        assert_eq!(h.drain().len(), 1, "the re-seed");

        // Copies that advance nothing: written again behind the rebooted
        // switch, in every region, under the new ID; deduped behind the other.
        h.send(REGION, to(REGION, &[3, 4], 99));
        h.send(OTHER_REGION, to(OTHER_REGION, &[3, 4], 9));
        let got: Vec<_> = h
            .drain()
            .iter()
            .map(|m| (m.to, m.region_id, m.boot_id))
            .collect();
        assert_eq!(got, vec![(2, REGION, B2), (2, OTHER_REGION, B2)]);
        // And deduped again after that.
        h.send(REGION, to(REGION, &[3], 99));
        assert!(h.drain().is_empty());
    }

    /// One write per switch per batch, carrying the region's high-water mark
    /// (the batch's highest copied end index), not each `MsgAppend`'s own end:
    /// a lagging peer's copy ends below what the switch already reflected. A
    /// switch is written only when the batch copies entries to a follower
    /// behind it. The mark is per region.
    #[test]
    fn test_tap_writes_once_per_switch_with_the_high_water_mark() {
        let h = Harness::new();
        h.add_peer(2, TEST_BOOT);
        h.add_peer(3, TEST_BOOT);
        h.add_peer_behind(4, OTHER_MAGIC);
        h.set_boot(OTHER_MAGIC, TEST_BOOT);
        h.lead(REGION, &[2, 3, 4]);
        h.lead(OTHER_REGION, &[3]);

        // Up to date 2 (ends at 900), lagging 3 (ends at 500), and 4 behind
        // another switch (ends at 700).
        h.send(
            REGION,
            vec![
                append(REGION, 2, 5, 899, 1),
                append(REGION, 3, 5, 499, 1),
                append(REGION, 4, 5, 699, 1),
            ],
        );
        let w = h.drain();
        assert_eq!(w.len(), 2, "want one write per switch: {:?}", w);
        for m in &w {
            assert_eq!(
                (
                    m.msg_type,
                    m.value,
                    m.term,
                    m.boot_id,
                    m.marker,
                    m.region_id
                ),
                (T_APPEND, 900, 5, TEST_BOOT, u64::from(TEST_BOOT), REGION),
                "{:?}",
                m
            );
        }
        assert_eq!(
            (w[0].magic, w[0].to, w[1].magic, w[1].to),
            (MAGIC, 2, OTHER_MAGIC, 4)
        );

        // A batch with a new entry for 2 only writes 2's switch.
        h.tap(REGION, 2, 5, 900, 1);
        let got: Vec<_> = h.drain().iter().map(|m| (m.magic, m.value)).collect();
        assert_eq!(got, vec![(MAGIC, 901)]);
        // The lagging follower's next copy ends below the mark: nothing new.
        h.tap(REGION, 3, 5, 500, 1);
        assert!(h.drain().is_empty());
        // ...but behind the other switch the same copy carries the mark there
        // for the first time.
        h.tap(REGION, 4, 5, 700, 1);
        let got: Vec<_> = h.drain().iter().map(|m| (m.magic, m.value)).collect();
        assert_eq!(got, vec![(OTHER_MAGIC, 901)]);

        // Another region has its own mark.
        h.tap(OTHER_REGION, 3, 5, 9, 1);
        let w = h.drain();
        assert_eq!(
            (w.len(), w[0].value, w[0].region_id, w[0].to),
            (1, 10, OTHER_REGION, 3)
        );
    }

    /// A write goes out when the term or the high-water mark advances for the
    /// (switch, region). A re-elected leader whose mark is left over from an
    /// earlier term must still write in its new term, or the switch keeps the
    /// old term and followers reject every stamp for the whole term.
    #[test]
    fn test_tap_dedupes_on_term_and_high_water() {
        let h = Harness::new();
        h.add_peer(2, TEST_BOOT);
        h.lead(REGION, &[2]);
        h.lead(OTHER_REGION, &[2]);

        let steps: [(u64, u64, bool); 6] = [
            (5, 899, true),  // first write
            (5, 899, false), // nothing new
            (5, 499, false), // a catch-up MsgAppend below the high-water mark
            (7, 499, true),  // new term (the mark starts over at 500)
            (6, 999, false), // an older term never writes, even with a higher index
            (7, 999, true),  // higher index in the current term
        ];
        for (i, (term, prev, want)) in steps.iter().enumerate() {
            h.tap(REGION, 2, *term, *prev, 1);
            let w = h.drain();
            assert_eq!(
                w.len() == 1,
                *want,
                "step {} (term {}, end {})",
                i,
                term,
                prev + 1
            );
            if *want {
                assert_eq!(w[0].term, *term as u32, "step {}: write term", i);
            }
        }
        // The dedupe is per region.
        h.tap(OTHER_REGION, 2, 5, 9, 1);
        assert_eq!(h.drain().len(), 1);
        // Refreshes use the highest term copied, never an older MsgAppend's.
        assert_eq!((h.high_water(REGION), h.leader_term(REGION)), (1000, 7));
        h.refresh(REGION);
        let w = h.drain();
        assert_eq!(
            (w.len(), w[0].value, w[0].term, w[0].boot_id),
            (1, 1000, 7, TEST_BOOT)
        );
    }

    /// LIVE-3 Part B: the high-water mark belongs to the term it was copied
    /// in. A copy from a newer term starts it over, even below the old mark, so
    /// this term's writes no longer carry an earlier term's tail that may never
    /// commit. A copy delayed from an older term is not written and leaves the
    /// mark alone, behind a switch that took the newer term's write and behind
    /// one that took nothing yet (where the dedupe would not catch it).
    /// Refreshes write the current pair.
    #[test]
    fn test_high_water_starts_over_on_new_term() {
        let h = Harness::new();
        h.add_peer(2, TEST_BOOT);
        h.add_peer(3, TEST_BOOT);
        h.add_peer_behind(4, OTHER_MAGIC);
        h.set_boot(OTHER_MAGIC, TEST_BOOT);
        h.lead(REGION, &[2, 3, 4]);
        let writes = |h: &Harness| -> Vec<(u64, u64, u32)> {
            h.drain().iter().map(|w| (w.to, w.value, w.term)).collect()
        };

        h.tap(REGION, 2, 5, 899, 1);
        assert_eq!(writes(&h), vec![(2, 900, 5)]);
        h.tap(REGION, 2, 7, 119, 1);
        assert_eq!(writes(&h), vec![(2, 120, 7)]);

        h.send(
            REGION,
            vec![
                append(REGION, 2, 5, 949, 1),
                append(REGION, 3, 5, 949, 1),
                append(REGION, 4, 5, 949, 1),
            ],
        );
        assert_eq!(writes(&h), vec![], "an older term's copy was written");
        assert_eq!((h.high_water(REGION), h.leader_term(REGION)), (120, 7));

        h.refresh(REGION);
        assert_eq!(writes(&h), vec![(2, 120, 7), (4, 120, 7)]);
    }

    /// `MsgAppend`s without entries are commit notifications (EXP-3 sends one
    /// to every follower per commit advance). They never write the switch and
    /// never move the mark, even right after an adoption, which makes the next
    /// copy carrying entries write.
    #[test]
    fn test_commit_only_appends_never_write() {
        const B1: u32 = 0xB007_0003;
        const B2: u32 = 0xB007_0005;
        let h = Harness::new();
        h.add_peer(2, B1);
        h.add_peer(3, B1);
        h.lead(REGION, &[2, 3]);
        h.tap(REGION, 2, 5, 99, 1);
        assert_eq!(h.drain().len(), 1);

        let notify = |h: &Harness, term: u64, index: u64| {
            h.send(
                REGION,
                vec![
                    append(REGION, 2, term, index, 0),
                    append(REGION, 3, term, index, 0),
                ],
            )
        };
        notify(&h, 5, 100);
        assert!(h.drain().is_empty());
        h.handle(&nack(2, REGION, B2, B1));
        assert_eq!(h.drain().len(), 1, "the re-seed");
        notify(&h, 5, 100);
        assert!(h.drain().is_empty(), "a commit notification wrote");
        notify(&h, 6, 150);
        assert!(h.drain().is_empty(), "a commit notification wrote");
        assert_eq!((h.high_water(REGION), h.leader_term(REGION)), (100, 5));

        h.tap(REGION, 3, 5, 99, 1);
        let w = h.drain();
        assert_eq!((w.len(), w[0].boot_id, w[0].value), (1, B2, 100));
    }

    /// The mirrored ack asks: once per switch per batch, through that switch's
    /// path, whatever number of lease holders behind it are asked (a redundant
    /// ask too: raft-rs marks it for the transport to drop after the mirror),
    /// and not at all to a switch the batch also writes, since the write's
    /// reply carries the register.
    #[test]
    fn test_asks_mirrored_once_per_switch_per_batch() {
        let h = Harness::new();
        for store in [2, 3, 5] {
            h.add_peer(store, TEST_BOOT);
        }
        h.add_peer_behind(4, OTHER_MAGIC);
        h.set_boot(OTHER_MAGIC, TEST_BOOT);
        h.lead(REGION, &[2, 3, 4, 5]);
        h.send(
            REGION,
            vec![append(REGION, 2, 5, 99, 1), append(REGION, 4, 5, 99, 1)],
        );
        assert_eq!(h.drain().len(), 2);

        h.send(
            REGION,
            vec![
                ask(REGION, 3, false),
                ask(REGION, 5, true),
                ask(REGION, 2, false),
                ask(REGION, 4, false),
            ],
        );
        let got: Vec<_> = h
            .drain()
            .iter()
            .map(|m| {
                (
                    m.msg_type,
                    m.magic,
                    m.to,
                    m.region_id,
                    m.value,
                    m.boot_id,
                    m.term,
                )
            })
            .collect();
        assert_eq!(
            got,
            vec![
                (T_ASK, MAGIC, 2, REGION, 0, 0, 0),
                (T_ASK, OTHER_MAGIC, 4, REGION, 0, 0, 0)
            ]
        );

        h.send(
            REGION,
            vec![
                append(REGION, 2, 5, 100, 1),
                ask(REGION, 3, false),
                ask(REGION, 4, false),
            ],
        );
        let got: Vec<_> = h.drain().iter().map(|m| (m.msg_type, m.magic)).collect();
        assert_eq!(got, vec![(T_APPEND, MAGIC), (T_ASK, OTHER_MAGIC)]);

        // An ask to a store that is no follower with a path mirrors nothing.
        h.send(REGION, vec![ask(REGION, 9, false)]);
        assert!(h.drain().is_empty());
    }

    /// The idle refresh writes once per (switch, region) that said nothing
    /// since the last pass, not once per follower. A reply on any path behind a
    /// switch marks it live.
    #[test]
    fn test_refresh_writes_once_per_idle_switch() {
        let h = Harness::new();
        h.add_peer(2, TEST_BOOT);
        h.add_peer(3, TEST_BOOT);
        h.add_peer_behind(4, OTHER_MAGIC);
        h.set_boot(OTHER_MAGIC, TEST_BOOT);
        h.lead(REGION, &[2, 3, 4]);
        h.refresh(REGION);
        assert!(h.drain().is_empty(), "refreshed a region never written");
        h.send(
            REGION,
            vec![
                append(REGION, 2, 5, 99, 1),
                append(REGION, 3, 5, 99, 1),
                append(REGION, 4, 5, 99, 1),
            ],
        );
        assert_eq!(h.drain().len(), 2);

        // MAGIC's switch answers, on path 3 though its writes take path 2.
        h.handle(&reply(3, REGION, 100, TEST_BOOT, 5));
        h.credits();
        h.refresh(REGION);
        let got: Vec<_> = h
            .drain()
            .iter()
            .map(|m| (m.magic, m.to, m.value, m.term, m.boot_id))
            .collect();
        assert_eq!(got, vec![(OTHER_MAGIC, 4, 100, 5, TEST_BOOT)]);
        // Both are idle now: one write each.
        h.refresh(REGION);
        let got: Vec<_> = h.drain().iter().map(|m| (m.magic, m.to)).collect();
        assert_eq!(got, vec![(MAGIC, 2), (OTHER_MAGIC, 4)]);
    }

    /// EXP-6: each reply and NACK outcome the sidechannel decides is counted.
    /// (Credits stepped into raft are counted by raftstore when it steps them.)
    /// The counters are process-wide and tests run in parallel, so this checks
    /// that each rose, not by exactly how much.
    #[test]
    fn test_reply_and_nack_outcomes_are_counted() {
        use raftstore::store::metrics::{SIDECHANNEL_NACK_TOTAL, SIDECHANNEL_REPLY_TOTAL};
        let reply_n = |r: &str| SIDECHANNEL_REPLY_TOTAL.with_label_values(&[r]).get();
        let nack_n = |r: &str| SIDECHANNEL_NACK_TOTAL.with_label_values(&[r]).get();
        let rose = |what: &str, before: u64, after: u64| {
            assert!(
                after > before,
                "{} not counted ({} -> {})",
                what,
                before,
                after
            )
        };

        let h = Harness::new();
        h.add_peer(2, TEST_BOOT);
        h.add_peer(3, TEST_BOOT);
        h.lead(REGION, &[2, 3]);
        h.lead(OTHER_REGION, &[2]);
        h.tap(REGION, 2, 9, 99, 1);
        h.drain();

        let n = reply_n("credited");
        h.handle(&reply(2, REGION, 80, TEST_BOOT, 9));
        rose("credited reply", n, reply_n("credited"));
        let n = reply_n("stale_boot");
        h.handle(&reply(2, REGION, 80, TEST_BOOT + 2, 9));
        rose("stale-boot reply", n, reply_n("stale_boot"));
        let n = reply_n("no_value");
        h.handle(&reply(2, REGION, 0, TEST_BOOT, 9));
        rose("no-value reply", n, reply_n("no_value"));
        let n = reply_n("no_mark");
        h.handle(&reply(2, OTHER_REGION, 80, TEST_BOOT, 9));
        rose("no-mark reply", n, reply_n("no_mark"));
        let n = reply_n("no_route");
        h.handle(&reply(2, REGION + 5, 80, TEST_BOOT, 9)); // not on this store
        rose("no-route reply", n, reply_n("no_route"));
        let n = reply_n("unknown_path");
        h.handle(&reply(7, REGION, 80, TEST_BOOT, 9));
        rose("unknown-path reply", n, reply_n("unknown_path"));

        let new_boot = TEST_BOOT + 4;
        let n = nack_n("adopted");
        h.handle(&nack(2, REGION, new_boot, TEST_BOOT));
        rose("adopted NACK", n, nack_n("adopted"));
        let n = nack_n("current");
        h.handle(&nack(2, REGION, new_boot, TEST_BOOT));
        rose("current NACK", n, nack_n("current"));
        let n = nack_n("stale");
        h.handle(&nack(2, REGION, TEST_BOOT + 6, 0));
        rose("stale NACK", n, nack_n("stale"));
        let n = nack_n("invalid");
        h.handle(&nack(2, REGION, 0, new_boot));
        rose("invalid NACK", n, nack_n("invalid"));
        let n = nack_n("unknown_path");
        h.handle(&nack(7, REGION, new_boot, new_boot));
        rose("unknown-path NACK", n, nack_n("unknown_path"));
    }

    /// LIVE-3 Part B: every credit tells raft the term the switch reported with
    /// it, which raft-rs requires to be its own, since the switch's index rises
    /// only within a term. That holds for every follower behind the switch.
    /// (The message raftstore steps is checked in
    /// `raftstore::store::switch_tap`.)
    #[test]
    fn test_credit_carries_reply_term() {
        let h = Harness::new();
        for store in [2, 3] {
            h.add_peer(store, TEST_BOOT);
        }
        h.lead(REGION, &[2, 3]);
        h.tap(REGION, 2, 9, 99, 1);
        h.drain();

        h.handle(&reply(2, REGION, 80, TEST_BOOT, 9));
        let got: Vec<(u64, u64, u32)> = h
            .credited
            .borrow_mut()
            .drain(..)
            .map(|(store, index, term, _)| (store, index, term))
            .collect();
        assert_eq!(got, vec![(2, 80, 9), (3, 80, 9)]);
    }

    /// LIVE-3 Part B, through the switch contract: a new term's first write
    /// replaces the slot, even with a lower index, rather than relabelling the
    /// old index as the new term's, and it is credited in its own term. A
    /// deposed leader's late write from the older term then changes nothing.
    #[test]
    fn test_new_term_write_replaces_older_index() {
        let h = Harness::new();
        h.add_peer(2, 0);
        h.lead(REGION, &[2]);
        let mut sw = FakeSwitch::new();
        h.tap(REGION, 2, 5, 899, 1); // NACKed, then re-seeded
        h.pump(&mut sw);
        h.credits();
        assert_eq!(sw.stamp(REGION), SwitchStamp::new(900, 5));

        h.tap(REGION, 2, 7, 119, 1);
        h.pump(&mut sw);
        assert_eq!(sw.stamp(REGION), SwitchStamp::new(120, 7));
        let fed: Vec<(u64, u32)> = h
            .credited
            .borrow_mut()
            .drain(..)
            .map(|(_, index, term, _)| (index, term))
            .collect();
        assert_eq!(fed, vec![(120, 7)]);

        // Another store's late write from term 5.
        let late = WireMsg {
            magic: MAGIC,
            msg_type: T_APPEND,
            to: 2,
            from: 9,
            value: 950,
            region_id: REGION,
            boot_id: sw.boot_id,
            term: 5,
            ..Default::default()
        };
        let r = sw.process(&encode(&late)).unwrap();
        assert_eq!((r.msg_type, r.value, r.term), (T_REPLY, 120, 7));
        assert_eq!(sw.stamp(REGION), SwitchStamp::new(120, 7));
    }

    /// Each switch acts only on its own magic, so a reply on a peer's path
    /// carries that peer's magic, which need not be this store's.
    #[test]
    fn test_reply_uses_peer_magic() {
        let h = Harness::new();
        h.add_peer_behind(2, OTHER_MAGIC);
        h.set_boot(OTHER_MAGIC, TEST_BOOT);
        h.lead(REGION, &[2]);
        h.tap(REGION, 2, 5, 299, 1);
        assert_eq!(h.drain()[0].magic, OTHER_MAGIC);

        h.handle(&reply(2, REGION, 300, TEST_BOOT, 5)); // this store's magic
        assert!(h.credits().is_empty());
        let mut theirs = reply(2, REGION, 300, TEST_BOOT, 5);
        theirs.magic = OTHER_MAGIC;
        h.handle(&theirs);
        assert_eq!(h.credits(), vec![(2, 300, 300)]);
    }

    /// The reply path: a reader routes each reply or NACK on its path to the
    /// region's mailbox as exactly one message carrying what the FSM needs, and
    /// routes nothing else.
    #[test]
    fn test_reader_routes_one_message_per_reply() {
        let h = Harness::new();
        h.add_peer(2, TEST_BOOT);
        h.lead(REGION, &[2]);
        let on_path = Some(ReaderPath {
            store_id: 2,
            magic: MAGIC,
        });
        let route = |m: &WireMsg, path: Option<ReaderPath>| -> Vec<(u64, SwitchReply)> {
            h.sc.handle_msg(&encode(m), path, &h.router);
            h.routed.try_iter().collect()
        };

        let value = (7 << 32) | 80;
        assert_eq!(
            route(&reply(2, REGION, value, TEST_BOOT, 9), on_path),
            vec![(
                REGION,
                SwitchReply {
                    value,
                    marker: 0,
                    boot_id: TEST_BOOT,
                    term: 9,
                    magic: MAGIC,
                    kind: SwitchReplyKind::Reply,
                    marker_fits: true,
                }
            )]
        );
        assert_eq!(
            route(&nack(2, REGION, TEST_BOOT + 2, TEST_BOOT), on_path),
            vec![(
                REGION,
                SwitchReply {
                    value: 0,
                    marker: TEST_BOOT,
                    boot_id: TEST_BOOT + 2,
                    term: 0,
                    magic: MAGIC,
                    kind: SwitchReplyKind::Nack,
                    marker_fits: true,
                }
            )]
        );
        // A marker wider than 32 bits names no boot ID.
        let mut wide = nack(2, REGION, TEST_BOOT + 2, TEST_BOOT);
        wide.marker |= 1 << 40;
        let routed = route(&wide, on_path);
        assert_eq!(routed.len(), 1);
        assert!(!routed[0].1.marker_fits);

        // Not routed: a NACK naming boot ID 0, a reply in another magic or
        // claiming another path, switch-bound types, a reply to this store's
        // own query (read-gate traffic), and a region not on this store.
        let mut other_magic = reply(2, REGION, 80, TEST_BOOT, 9);
        other_magic.magic = OTHER_MAGIC;
        let mut switch_bound = reply(2, REGION, 80, TEST_BOOT, 9);
        switch_bound.msg_type = T_APPEND;
        for m in [
            nack(2, REGION, 0, TEST_BOOT),
            other_magic,
            reply(3, REGION, 80, TEST_BOOT, 9),
            switch_bound,
            reply(LEADER, REGION, 80, TEST_BOOT, 9),
            reply(2, REGION + 5, 80, TEST_BOOT, 9),
        ] {
            assert!(route(&m, on_path).is_empty(), "routed {:?}", m);
        }

        // The listener looks the path up by `from`.
        assert_eq!(route(&reply(2, REGION, 80, TEST_BOOT, 9), None).len(), 1);
        assert!(route(&reply(7, REGION, 80, TEST_BOOT, 9), None).is_empty());
    }

    /// A region's switch slots follow its membership and the attached paths:
    /// a conf change re-derives the followers credited behind each switch, a
    /// path moving to another switch moves its follower to that switch's slot
    /// (written at once under that switch's own boot ID), and a switch that
    /// stays keeps its write dedupe.
    #[test]
    fn test_slots_follow_conf_and_path_changes() {
        let h = Harness::new();
        for store in [2, 3, 5] {
            h.add_peer(store, TEST_BOOT);
        }
        h.lead(REGION, &[2, 3]);
        h.send(
            REGION,
            vec![append(REGION, 2, 5, 99, 1), append(REGION, 3, 5, 99, 1)],
        );
        assert_eq!(h.drain().len(), 1);
        h.handle(&reply(2, REGION, 100, TEST_BOOT, 5));
        assert_eq!(h.credits(), vec![(2, 100, 100), (3, 100, 100)]);

        // 3 leaves, 5 joins.
        h.set_followers(REGION, &[2, 5]);
        h.handle(&reply(2, REGION, 100, TEST_BOOT, 5));
        assert_eq!(h.credits(), vec![(2, 100, 100), (5, 100, 100)]);
        h.tap(REGION, 5, 5, 99, 1);
        assert!(h.drain().is_empty(), "the switch's dedupe was lost");

        // 5's path moves behind another switch, whose boot ID is unknown.
        h.add_peer_behind(5, OTHER_MAGIC);
        h.tap(REGION, 5, 5, 99, 1);
        let got: Vec<_> = h
            .drain()
            .iter()
            .map(|m| (m.magic, m.to, m.boot_id, m.value))
            .collect();
        assert_eq!(got, vec![(OTHER_MAGIC, 5, 0, 100)]);
        h.handle(&reply(2, REGION, 100, TEST_BOOT, 5));
        assert_eq!(h.credits(), vec![(2, 100, 100)]);

        // 2 detaches: its replies have no path left.
        h.detach(2);
        h.handle(&reply(2, REGION, 100, TEST_BOOT, 5));
        assert!(h.credits().is_empty());
    }

    /// A read's stamp reaches the gate with the term the switch put on it,
    /// through both the client stamp and the batched query reply, and becomes
    /// the read's hint, term included. A stamp with no term (or no value)
    /// carries no information. Query replies feed only the gate, without a
    /// boot check, and are never routed to raftstore.
    #[test]
    fn test_stamp_carries_term_to_the_gate() {
        let h = Harness::new();
        let gate = h.sc.gate.clone();
        let marker = 0xABCD_0000_0000_0077;
        let stamp = |value: u64, term: u32| WireMsg {
            magic: MAGIC,
            msg_type: T_READ_INDEX,
            to: LEADER,
            from: 9,
            marker,
            value,
            region_id: REGION,
            boot_id: TEST_BOOT,
            term,
        };
        let waiting = |gate: &SwitchReadGate, marker: u64| {
            !gate.retain_pending(&[(marker, REGION)]).is_empty()
        };

        let w = gate.wait_for_stamp(marker, REGION);
        h.handle(&stamp(400, 0)); // no term
        assert!(waiting(&gate, marker));
        h.handle(&stamp(0, 5)); // no value
        assert!(waiting(&gate, marker));
        h.handle(&stamp(500, 5));
        let s = block_on(w.stamp()).expect("read not resolved by its stamp");
        assert_eq!(s, SwitchStamp::new(500, 5));
        assert_eq!(raftstore::store::switch_hint(Some(s)), (500, 5));

        // The batched path: a reply to this store's own query.
        let server = gate.mint_server_marker();
        let w = gate.wait_for_stamp(server, REGION);
        let batch = gate.next_marker();
        gate.record_pending_batch(batch, REGION, vec![server]);
        let mut q = reply(LEADER, REGION, 510, TEST_BOOT + 2, 6);
        q.marker = batch;
        h.handle(&q);
        assert_eq!(block_on(w.stamp()), Some(SwitchStamp::new(510, 6)));
        assert!(h.routed.try_iter().next().is_none());
    }

    /// SAFE-3: a reply to a query a previous instance of this store sent
    /// (same store id, same listener) releases none of this instance's
    /// batches, whatever its sequence. The reply to this instance's own query
    /// still releases them.
    #[test]
    fn test_stale_incarnation_query_reply_dropped() {
        let h = Harness::new();
        let gate = h.sc.gate.clone();
        let read = gate.mint_server_marker();
        let w = gate.wait_for_stamp(read, REGION);
        let batch = gate.next_marker();
        gate.record_pending_batch(batch, REGION, vec![read]);

        let other_inc = ((batch >> 32) as u32).wrapping_add(1);
        // The pre-fix shape (upper half 0, sequence ahead), then another
        // incarnation with its sequence ahead, then with the same sequence.
        for stale in [
            5000,
            u64::from(other_inc) << 32 | 5000,
            u64::from(other_inc) << 32 | (batch & 0xFFFF_FFFF),
        ] {
            let mut q = reply(LEADER, REGION, 7, TEST_BOOT, 6);
            q.marker = stale;
            h.handle(&q);
        }
        assert_eq!(gate.retain_pending(&[(read, REGION)]), vec![(read, REGION)]);

        let mut q = reply(LEADER, REGION, 1200, TEST_BOOT, 6);
        q.marker = batch;
        h.handle(&q);
        assert_eq!(
            block_on(w.stamp()),
            Some(SwitchStamp::new(1200, 6)),
            "this instance's own reply did not release the batch"
        );
        assert!(h.routed.try_iter().next().is_none());
    }

    /// SAFE-7: a reflected client `MsgReadIndex` whose marker has a zero upper
    /// half equals a marker this store mints for marker-less reads. Its stamp
    /// predates that read, whether it lands before the read starts waiting or
    /// while it waits, so it resolves nothing.
    #[test]
    fn test_server_namespace_reflection_cannot_resolve_minted_read() {
        let h = Harness::new();
        let gate = h.sc.gate.clone();
        let stamp = |marker: u64| WireMsg {
            magic: MAGIC,
            msg_type: T_READ_INDEX,
            to: LEADER,
            from: 9,
            marker,
            value: 100,
            region_id: REGION,
            boot_id: TEST_BOOT,
            term: 5,
        };
        let waiting = |marker: u64| !gate.retain_pending(&[(marker, REGION)]).is_empty();

        // While waiting.
        let during = gate.mint_server_marker();
        let _w_during = gate.wait_for_stamp(during, REGION);
        h.handle(&stamp(during));
        assert!(waiting(during));

        // Before the read: the next minted marker, reflected first.
        h.handle(&stamp(during + 1));
        let before = gate.mint_server_marker();
        assert_eq!(before, during + 1);
        let w_before = gate.wait_for_stamp(before, REGION);
        assert!(matches!(w_before, StampWait::Pending(_)));
        assert!(waiting(before));

        // A client-namespace marker still resolves.
        let client = 0xABCD_0000_0000_0007;
        let w = gate.wait_for_stamp(client, REGION);
        h.handle(&stamp(client));
        assert_eq!(block_on(w.stamp()), Some(SwitchStamp::new(100, 5)));
    }

    /// SAFE-7: a `txn_source` outside the client namespace is no marker, so the
    /// stamp wait mints a server-side one instead.
    #[test]
    fn test_read_gate_marker_from_ctx_rejects_server_namespace() {
        let mut ctx = kvproto::kvrpcpb::Context::default();
        for (txn_source, want) in [
            (0, 0),
            (5, 0),
            (0xFFFF_FFFF, 0),
            (0x1_0000_0000, 0x1_0000_0000),
            (0xABCD_0000_0000_0001, 0xABCD_0000_0000_0001),
        ] {
            ctx.set_txn_source(txn_source);
            assert_eq!(
                read_gate_marker_from_ctx(&ctx),
                want,
                "txn_source {txn_source:#x}"
            );
        }
    }

    /// The reflection of a full write through the fake switch: a stamp the
    /// switch then puts on a read carries the leader's write term, so a
    /// follower in that term can use it and one in another term cannot.
    #[test]
    fn test_switch_stamps_reads_with_the_write_term() {
        let h = Harness::new();
        h.add_peer(2, 0);
        h.lead(REGION, &[2]);
        let mut sw = FakeSwitch::new();
        h.tap(REGION, 2, 8, 41, 1);
        h.pump(&mut sw);
        let read = WireMsg {
            magic: MAGIC,
            msg_type: T_READ_INDEX,
            to: 2,
            from: 9,
            marker: 0xABCD_0000_0000_0001,
            region_id: REGION,
            ..Default::default()
        };
        let stamped = sw.process(&encode(&read)).unwrap();
        let s = SwitchStamp::new(stamped.value, stamped.term);
        assert_eq!(s, SwitchStamp::new(42, 8));
        // A read stamped so is proposed with that index in that term; raft-rs uses
        // it only in term 8 (`test_switch_hint_term_gate`).
        assert_eq!(raftstore::store::switch_hint(Some(s)), (42, 8));

        // A tag miss (another region's slot, or nothing written yet) stamps
        // nothing usable.
        let mut other = read;
        other.region_id = OTHER_REGION;
        let stamped = sw.process(&encode(&other)).unwrap();
        assert!(!SwitchStamp::new(stamped.value, stamped.term).is_usable());
    }

    /// A changed path keeps the boot ID of the switch its magic names: a new
    /// address behind the same switch writes under the known ID and keeps the
    /// switch's dedupe (its register didn't move), while a new magic is a
    /// different switch with its own (here still unknown) ID, written at once
    /// and covered by the idle refresh.
    #[test]
    fn test_path_change_keeps_switch_boot() {
        let h = Harness::new();
        assert!(h.sc.attach_peer(2, "127.0.0.1", 9, MAGIC));
        h.set_boot(MAGIC, TEST_BOOT);
        h.lead(REGION, &[2]);
        h.tap(REGION, 2, 5, 99, 1);
        assert_eq!(h.drain()[0].boot_id, TEST_BOOT);

        // New address, same switch.
        assert!(h.sc.attach_peer(2, "127.0.0.1", 10, MAGIC));
        assert_eq!(h.boot(MAGIC), TEST_BOOT);
        h.tap(REGION, 2, 5, 99, 1);
        assert!(
            h.drain().is_empty(),
            "rewrote a switch whose register stayed"
        );
        h.tap(REGION, 2, 5, 100, 1);
        let w = h.drain();
        assert_eq!((w.len(), w[0].value, w[0].boot_id), (1, 101, TEST_BOOT));

        // New magic: another switch, whose boot ID this store doesn't know.
        assert!(h.sc.attach_peer(2, "127.0.0.1", 10, OTHER_MAGIC));
        assert_eq!(h.boot(OTHER_MAGIC), 0);
        h.tap(REGION, 2, 5, 99, 1);
        let w = h.drain();
        assert_eq!(
            (w.len(), w[0].magic, w[0].boot_id, w[0].value),
            (1, OTHER_MAGIC, 0, 101)
        );
        h.refresh(REGION);
        assert_eq!(h.drain().len(), 1);

        h.sc.stop();
    }

    /// Attaches open the socket and start the reader without holding `peers`,
    /// so attaches for one store can race; however they interleave, each
    /// stream is counted once on a single entry, and the last detach removes
    /// it.
    #[test]
    fn test_concurrent_attaches_count_each_stream_once() {
        let h = Harness::new();
        let n = 8;
        let barrier = Arc::new(std::sync::Barrier::new(n));
        let threads: Vec<_> = (0..n)
            .map(|_| {
                let sc = h.sc.clone();
                let barrier = barrier.clone();
                thread::spawn(move || {
                    barrier.wait();
                    sc.attach_peer(2, "127.0.0.1", 9, MAGIC)
                })
            })
            .collect();
        for t in threads {
            assert!(t.join().unwrap());
        }
        {
            let peers = h.sc.peers.lock().unwrap();
            assert_eq!(peers.len(), 1);
            assert_eq!(peers[&2].refcount, n);
        }
        for i in 0..n {
            h.sc.detach_peer(2);
            assert_eq!(h.sc.peers.lock().unwrap().contains_key(&2), i + 1 < n);
        }
        h.sc.stop();
    }

    /// What the taps stage goes out without blocking: on the path's connected
    /// socket, or from the listener to the peer's address when the path has
    /// none, and is counted as sent once the socket takes it.
    #[test]
    fn test_send_staged_sends_and_counts() {
        let h = Harness::new();
        let rx = UdpSocket::bind("127.0.0.1:0").unwrap();
        rx.set_read_timeout(Some(Duration::from_secs(5))).unwrap();
        let rx_addr = rx.local_addr().unwrap();
        assert!(h.sc.attach_peer(2, "127.0.0.1", rx_addr.port(), MAGIC));
        h.add_unconnected_peer(3, OTHER_MAGIC, rx_addr);
        h.set_boot(MAGIC, TEST_BOOT);
        h.lead(REGION, &[2]);
        h.lead(OTHER_REGION, &[3]);

        let sent = SIDECHANNEL_COUNTERS.sent_write.get();
        h.tap(REGION, 2, 5, 99, 1);
        h.tap(OTHER_REGION, 3, 5, 9, 1);
        let mut out = std::mem::take(&mut *h.out.borrow_mut());
        assert_eq!(out.len(), 2);
        assert!(
            out[0].dest.is_none(),
            "not sent on the path's connected socket"
        );
        assert_eq!(out[1].dest, Some(rx_addr));
        UdpSwitchTaps(h.sc.clone()).send_staged(&mut out);
        assert!(out.is_empty());

        let mut got = Vec::new();
        let mut buf = [0u8; 64];
        for _ in 0..2 {
            let n = rx.recv(&mut buf).unwrap();
            assert_eq!(n, WIRE_LEN);
            let w = decode(&buf[..n]);
            got.push((w.magic, w.region_id, w.value));
        }
        got.sort_unstable();
        assert_eq!(
            got,
            vec![(OTHER_MAGIC, OTHER_REGION, 10), (MAGIC, REGION, 100)]
        );
        assert!(SIDECHANNEL_COUNTERS.sent_write.get() >= sent + 2);
        h.sc.stop();
    }
}
