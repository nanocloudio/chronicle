// The Plan an engine instance runs, as its graph says: the `plan` param.
//
// `chronicle graph` and the `@plan_compiler` build step seal the whole document
// they compile from and stamp the sealed Plan's digest on every engine instance
// they emit, beside its programs. The engine holds the 32 bytes, logs them once
// at load, and runs nothing differently for them: the stamp ties a running
// instance to the Plan an operator activated, by the same digest `chronicle
// author` prints. A `plan` param that is not 32 bytes is a broken graph, and
// the instance refuses its input as it does a truncated program.
//
// Requires `blob_core` (the param's receiver) to be included alongside.

/// A Plan digest is a sha256.
pub const PLAN_DIGEST_LEN: usize = 32;

/// The longest line [`PlanStamp::log_line`] writes: a tag, ` plan sha256:`
/// and 64 hex digits.
pub const PLAN_LOG_CAP: usize = 96;

/// What an instance's `plan` param came to.
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub enum Stamp {
    /// No `plan` param: the instance logs nothing.
    Absent,
    /// A whole 32-byte digest.
    Held,
    /// A `plan` param of any other length, or cut short.
    Malformed,
}

/// A `plan` param on its way in, then the digest it carried.
#[repr(C)]
#[derive(Clone, Copy)]
pub struct PlanStamp {
    pub rx: BlobIn,
    pub digest: [u8; PLAN_DIGEST_LEN],
}

impl Default for PlanStamp {
    fn default() -> Self {
        Self::new()
    }
}

impl PlanStamp {
    pub const fn new() -> Self {
        PlanStamp {
            rx: BlobIn::new(),
            digest: [0; PLAN_DIGEST_LEN],
        }
    }

    /// Take one TLV chunk of the param.
    pub fn take(&mut self, chunk: &[u8]) {
        self.rx.take(&mut self.digest, chunk);
    }

    /// What the param came to.
    pub fn check(&self) -> Stamp {
        if !self.rx.given() {
            return Stamp::Absent;
        }
        match self.rx.whole() {
            Some(PLAN_DIGEST_LEN) => Stamp::Held,
            _ => Stamp::Malformed,
        }
    }

    /// `<tag> plan sha256:<hex>` into `out`, returning its length.
    pub fn log_line(&self, tag: &[u8], out: &mut [u8; PLAN_LOG_CAP]) -> usize {
        let mut p = 0usize;
        for &b in tag.iter().chain(b" plan sha256:".iter()) {
            if p == PLAN_LOG_CAP {
                return p;
            }
            out[p] = b;
            p += 1;
        }
        for &b in &self.digest {
            if p + 2 > PLAN_LOG_CAP {
                return p;
            }
            out[p] = stamp_hex(b >> 4);
            out[p + 1] = stamp_hex(b & 0x0f);
            p += 2;
        }
        p
    }
}

/// One lowercase hex digit, by arithmetic: no table a module would relocate.
fn stamp_hex(n: u8) -> u8 {
    if n < 10 {
        b'0' + n
    } else {
        b'a' + n - 10
    }
}
