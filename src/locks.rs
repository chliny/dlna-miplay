//! Exclusive ownership of MiPlay speakers.
//!
//! A renderer may cast to several speakers at once (multi-room), but a speaker
//! can only be owned by one active renderer/session.  This prevents two phones
//! from mixing different audio into the same speaker.

use std::collections::HashMap;
use std::net::Ipv4Addr;
use std::sync::Mutex;

#[derive(Default)]
pub struct SpeakerLocks {
    owners: Mutex<HashMap<Ipv4Addr, String>>,
}

impl SpeakerLocks {
    /// Acquire all targets atomically. Returns the busy speaker on conflict.
    pub fn try_acquire(&self, targets: &[Ipv4Addr], owner: &str) -> Result<(), Ipv4Addr> {
        let mut owners = self.owners.lock().unwrap();
        for t in targets {
            if let Some(cur) = owners.get(t) {
                if cur != owner {
                    return Err(*t);
                }
            }
        }
        for t in targets {
            owners.insert(*t, owner.to_string());
        }
        Ok(())
    }

    /// Release every speaker owned by this renderer/session.
    pub fn release(&self, owner: &str) {
        let mut owners = self.owners.lock().unwrap();
        owners.retain(|_, v| v != owner);
    }
}
