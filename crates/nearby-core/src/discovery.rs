//! Finding computers on the local network, and telling which network this is.
//!
//! What goes out in an announcement is a random instance name, the protocol version and the port,
//! and nothing that identifies the person or the computer. Only while this computer is in pairing
//! mode does it add its display name, so the person pairing can pick it from a list. Whatever
//! turns up here is only a hint about where to connect: a computer counts as reachable only after
//! a handshake proves it holds the key that was paired (see the engine).

use std::collections::HashMap;
use std::net::{Ipv4Addr, SocketAddr};
use std::sync::{Arc, Mutex};
use std::time::Instant;

use anyhow::{Context, Result};
use mdns_sd::{IfKind, ServiceDaemon, ServiceEvent, ServiceInfo};

use crate::wire::PROTOCOL_VERSION;

/// The service type every announcement uses.
pub const SERVICE_TYPE: &str = "_nearbyshare._tcp.local.";
/// The announcement field holding the protocol version.
pub const TXT_VERSION: &str = "v";
/// The announcement field holding the display name, present only while in pairing mode.
pub const TXT_PAIRING_NAME: &str = "pn";

/// The most computers kept in memory at once, and the most addresses kept for each. What a
/// network says about itself is never trusted to be small.
pub const MAX_SEEN: usize = 64;
pub const MAX_ADDRS_PER_INSTANCE: usize = 8;

/// What this computer says about itself.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Announcement {
    /// Random, new on every start.
    pub instance: String,
    pub port: u16,
    /// Set only in pairing mode.
    pub pairing_name: Option<String>,
}

/// A computer seen on the network. Nothing about it is trusted yet.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Found {
    pub instance: String,
    pub addrs: Vec<SocketAddr>,
    pub version: u32,
    /// Present only when that computer is in pairing mode.
    pub pairing_name: Option<String>,
}

/// Announces this computer and lists others. The engine uses mDNS by default; a native Bonjour
/// version can replace it without touching the rest.
pub trait Discovery: Send + Sync {
    /// Starts or updates the announcement.
    fn announce(&self, announcement: &Announcement) -> Result<()>;
    /// Everything currently seen, from memory.
    fn found(&self) -> Vec<Found>;
    /// Says that a handshake proved the computer announced as `instance` holds a paired key, so
    /// its entry is kept when the table is full. The default does nothing.
    fn mark_proven(&self, _instance: &str) {}
}

/// Puts the addresses most likely to be real first, then keeps at most `keep`: those on the
/// same subnet as one of this computer's own interfaces, then other private ranges, then
/// link-local, then the rest, and loopback last. Without this, a few low-numbered addresses
/// added by anyone on the network would push a real, higher one out.
pub fn rank_and_cap(
    mut addrs: Vec<SocketAddr>,
    locals: &[(Ipv4Addr, u8)],
    keep: usize,
) -> Vec<SocketAddr> {
    let rank = |addr: &SocketAddr| -> u8 {
        let std::net::IpAddr::V4(ip) = addr.ip() else {
            return 5;
        };
        let same_subnet = locals.iter().any(|(local, prefix)| {
            let mask = u32::MAX.checked_shl(32 - u32::from(*prefix)).unwrap_or(0);
            u32::from(ip) & mask == u32::from(*local) & mask
        });
        if ip.is_loopback() {
            4
        } else if same_subnet {
            0
        } else if ip.is_private() {
            1
        } else if ip.is_link_local() {
            2
        } else {
            3
        }
    };
    addrs.sort_by_key(|addr| (rank(addr), *addr));
    addrs.dedup();
    addrs.truncate(keep);
    addrs
}

/// This computer's own IPv4 networks, as address and prefix length.
fn local_networks() -> Vec<(Ipv4Addr, u8)> {
    netdev::get_interfaces()
        .into_iter()
        .flat_map(|interface| interface.ipv4)
        .map(|net| (net.addr(), net.prefix_len()))
        .collect()
}

/// The computers seen so far. When full, a newcomer pushes out the entry that was announced
/// least recently, but never one that has proven a paired key. So fake announcements kept alive
/// can't lock a real computer out.
pub struct SeenTable {
    cap: usize,
    entries: HashMap<String, SeenEntry>,
}

struct SeenEntry {
    found: Found,
    announced: Instant,
    proven: bool,
}

impl SeenTable {
    pub fn new(cap: usize) -> SeenTable {
        SeenTable {
            cap,
            entries: HashMap::new(),
        }
    }

    /// Adds or refreshes an entry. Returns false if the table is full of proven entries.
    pub fn insert(&mut self, key: String, found: Found) -> bool {
        if !self.entries.contains_key(&key) && self.entries.len() >= self.cap {
            let oldest = self
                .entries
                .iter()
                .filter(|(_, entry)| !entry.proven)
                .min_by_key(|(_, entry)| entry.announced)
                .map(|(key, _)| key.clone());
            match oldest {
                Some(oldest) => {
                    self.entries.remove(&oldest);
                }
                None => return false,
            }
        }
        let proven = self.entries.get(&key).is_some_and(|entry| entry.proven);
        self.entries.insert(
            key,
            SeenEntry {
                found,
                announced: Instant::now(),
                proven,
            },
        );
        true
    }

    pub fn remove(&mut self, key: &str) {
        self.entries.remove(key);
    }

    pub fn mark_proven(&mut self, instance: &str) {
        for entry in self.entries.values_mut() {
            if entry.found.instance == instance {
                entry.proven = true;
            }
        }
    }

    pub fn all(&self) -> Vec<Found> {
        self.entries.values().map(|e| e.found.clone()).collect()
    }

    pub fn len(&self) -> usize {
        self.entries.len()
    }

    pub fn is_empty(&self) -> bool {
        self.entries.is_empty()
    }
}

/// A random name for this start of the engine.
pub fn new_instance() -> Result<String> {
    let mut random = [0u8; 8];
    getrandom::fill(&mut random).context("Could not get random bytes.")?;
    Ok(format!("nb-{:016x}", u64::from_ne_bytes(random)))
}

/// Multicast DNS through `mdns-sd`.
pub struct MdnsDiscovery {
    daemon: ServiceDaemon,
    seen: Arc<Mutex<SeenTable>>,
    announced: Mutex<Option<String>>,
}

impl MdnsDiscovery {
    pub fn start() -> Result<MdnsDiscovery> {
        let daemon = ServiceDaemon::new().context("Could not start looking for computers.")?;
        // Only real network addresses are announced: a loopback address means something else on
        // the computer that reads it. Version one is IPv4 only.
        daemon
            .disable_interface(vec![IfKind::LoopbackV4, IfKind::LoopbackV6, IfKind::IPv6])
            .context("Could not start looking for computers.")?;
        let browse = daemon
            .browse(SERVICE_TYPE)
            .context("Could not start looking for computers.")?;
        let seen = Arc::new(Mutex::new(SeenTable::new(MAX_SEEN)));
        let table = seen.clone();
        std::thread::Builder::new()
            .name("nearby-mdns-browse".into())
            .spawn(move || {
                let mut locals = (Instant::now(), local_networks());
                while let Ok(event) = browse.recv() {
                    let mut table = table.lock().unwrap_or_else(|p| p.into_inner());
                    match event {
                        ServiceEvent::ServiceResolved(info) => {
                            if locals.0.elapsed() > std::time::Duration::from_secs(10) {
                                locals = (Instant::now(), local_networks());
                            }
                            let port = info.get_port();
                            let addrs = rank_and_cap(
                                info.get_addresses_v4()
                                    .into_iter()
                                    .map(|ip| SocketAddr::from((ip, port)))
                                    .collect(),
                                &locals.1,
                                MAX_ADDRS_PER_INSTANCE,
                            );
                            let instance = instance_of(info.get_fullname());
                            table.insert(
                                info.get_fullname().to_string(),
                                Found {
                                    instance,
                                    addrs,
                                    version: info
                                        .get_property_val_str(TXT_VERSION)
                                        .and_then(|v| v.parse().ok())
                                        .unwrap_or(0),
                                    pairing_name: info
                                        .get_property_val_str(TXT_PAIRING_NAME)
                                        .map(str::to_string),
                                },
                            );
                        }
                        ServiceEvent::ServiceRemoved(_, fullname) => {
                            table.remove(&fullname);
                        }
                        _ => {}
                    }
                }
            })
            .context("Could not start looking for computers.")?;
        Ok(MdnsDiscovery {
            daemon,
            seen,
            announced: Mutex::new(None),
        })
    }
}

fn instance_of(fullname: &str) -> String {
    fullname
        .strip_suffix(SERVICE_TYPE)
        .unwrap_or(fullname)
        .trim_end_matches('.')
        .to_string()
}

impl Discovery for MdnsDiscovery {
    fn announce(&self, announcement: &Announcement) -> Result<()> {
        let version = PROTOCOL_VERSION.to_string();
        let mut properties = vec![(TXT_VERSION, version.as_str())];
        if let Some(name) = &announcement.pairing_name {
            properties.push((TXT_PAIRING_NAME, name.as_str()));
        }
        let info = ServiceInfo::new(
            SERVICE_TYPE,
            &announcement.instance,
            &format!("{}.local.", announcement.instance),
            "",
            announcement.port,
            &properties[..],
        )
        .context("Could not announce this computer.")?
        .enable_addr_auto();
        let mut announced = self.announced.lock().unwrap_or_else(|p| p.into_inner());
        // A changed announcement is a goodbye followed by a fresh one: others cache what they
        // heard, and a display name must not outlive pairing mode in their caches.
        if let Some(earlier) = announced.as_deref() {
            let _ = self.daemon.unregister(earlier);
        }
        self.daemon
            .register(info.clone())
            .context("Could not announce this computer.")?;
        *announced = Some(info.get_fullname().to_string());
        Ok(())
    }

    fn found(&self) -> Vec<Found> {
        let table = self.seen.lock().unwrap_or_else(|p| p.into_inner());
        table.all()
    }

    fn mark_proven(&self, instance: &str) {
        let mut table = self.seen.lock().unwrap_or_else(|p| p.into_inner());
        table.mark_proven(instance);
    }
}

impl Drop for MdnsDiscovery {
    fn drop(&mut self) {
        let announced = self.announced.lock().unwrap_or_else(|p| p.into_inner());
        if let Some(fullname) = announced.as_deref() {
            // Says goodbye, so others stop listing this computer at once.
            if let Ok(done) = self.daemon.unregister(fullname) {
                let _ = done.recv_timeout(std::time::Duration::from_millis(500));
            }
        }
        let _ = self.daemon.shutdown();
    }
}

/// Which network this computer is on, as a stable 16-byte key. It is the BLAKE3 hash of the
/// default gateway's hardware address; when that can't be read, of the gateway's IP address and
/// the subnet; and when there is no gateway, of a fixed label.
pub fn network_key() -> [u8; 16] {
    let mut hasher = blake3::Hasher::new_derive_key("nearby-network-v1");
    match netdev::get_default_gateway() {
        Ok(gateway) if gateway.mac_addr.octets() != [0; 6] => {
            hasher.update(b"mac").update(&gateway.mac_addr.octets());
        }
        Ok(gateway) => {
            hasher.update(b"ip");
            for ip in &gateway.ipv4 {
                hasher.update(&ip.octets());
            }
            hasher.update(&subnet().octets());
        }
        Err(_) => {
            hasher.update(b"no gateway");
        }
    }
    let mut key = [0u8; 16];
    hasher.finalize_xof().fill(&mut key);
    key
}

fn subnet() -> Ipv4Addr {
    netdev::get_default_interface()
        .ok()
        .and_then(|interface| interface.ipv4.first().map(|net| net.network()))
        .unwrap_or(Ipv4Addr::UNSPECIFIED)
}
