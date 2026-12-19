// Semantic + structural diffing — deciding whether a new version of a plan
// can replace the old one. A no_std, no-alloc core like activation's;
// `chronicle compat` runs it over two documents.
//
// This is the question to settle before swapping something out. Activation asks
// "can I run this?"; compatibility asks "can I run this INSTEAD, without
// breaking whoever depends on the thing it replaces?". A node that cannot answer
// that has to treat every update as either safe (and sometimes break callers) or
// unsafe (and never update).
//
// Two verdicts:
//
//   PLAN     — IDENTICAL when the recomputed digests match. BREAKING when an
//              entry point disappears (callers lose a surface) or the new
//              version requires a capability the old one did not (a stricter
//              demand on the runtime, so a node that ran the old may not run the
//              new). Otherwise COMPATIBLE: additive.
//   SCHEMA   — IDENTICAL when the two closures are the same bytes. BREAKING
//              when a message vanishes, or a field is removed, renumbered, or
//              changes type or label. Otherwise COMPATIBLE: fields may be ADDED,
//              and renamed, since a frame carries numbers, not names.
//
// A Schema's closure is written in one canonical order
// (`author_core::plan_schema_closure`), so equal layouts are equal bytes.
//
// Requires `pb_core` and `plansig_core`.

/// `CompatibilityLevel` (proto/chronicle/v1/common.proto).
pub const COMPAT_UNSPECIFIED: i32 = 0;
pub const COMPAT_IDENTICAL: i32 = 1;
pub const COMPAT_COMPATIBLE: i32 = 2;
pub const COMPAT_BREAKING: i32 = 3;

/// Plan: `capabilities = 11`, `entry_points = 12`.
const F_ENTRY_POINTS: u32 = 12;
/// `EntryPoint { name = 1, pipeline = 2 }`.
const F_EP_NAME: u32 = 1;
/// `FileDescriptorSet { file = 1 }`.
const F_FDS_FILE: u32 = 1;
/// `FileDescriptorProto { package = 2, message_type = 4 }`.
const F_FD_PACKAGE: u32 = 2;
const F_FD_MESSAGE_TYPE: u32 = 4;
/// `DescriptorProto { name = 1, field = 2 }`.
const F_DP_NAME: u32 = 1;
const F_DP_FIELD: u32 = 2;
/// `FieldDescriptorProto { name = 1, number = 3, label = 4, type = 5, type_name = 6 }`.
const F_FIELD_NUMBER: u32 = 3;
const F_FIELD_LABEL: u32 = 4;
const F_FIELD_TYPE: u32 = 5;
const F_FIELD_TYPE_NAME: u32 = 6;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum CompatError {
    /// The bytes are not a well-formed message.
    Malformed,
    /// A caller buffer was too small.
    TooLarge,
}

impl From<PbError> for CompatError {
    fn from(e: PbError) -> Self {
        match e {
            PbError::Overflow => CompatError::TooLarge,
            _ => CompatError::Malformed,
        }
    }
}

impl From<VerifyError> for CompatError {
    fn from(e: VerifyError) -> Self {
        match e {
            VerifyError::TooLarge => CompatError::TooLarge,
            _ => CompatError::Malformed,
        }
    }
}

// ------------------------------------------------------------------ plans

/// Whether `name` appears as an entry-point name in `plan`.
fn has_entry_point(plan: &[u8], name: &[u8]) -> Result<bool, CompatError> {
    let mut r = PbR::new(plan);
    while let Some(f) = r.next_field()? {
        if f.number != F_ENTRY_POINTS || f.wire != WT_LEN {
            continue;
        }
        let mut er = PbR::new(f.bytes);
        while let Some(ef) = er.next_field()? {
            if ef.number == F_EP_NAME && ef.wire == WT_LEN && ef.bytes == name {
                return Ok(true);
            }
        }
    }
    Ok(false)
}

/// A `CapabilityRequirement`'s name.
fn cap_name(cap: &[u8]) -> Result<&[u8], CompatError> {
    let mut cr = PbR::new(cap);
    while let Some(cf) = cr.next_field()? {
        if cf.number == F_CAP_NAME && cf.wire == WT_LEN {
            return Ok(cf.bytes);
        }
    }
    Ok(&[])
}

/// Whether `plan` requires the capability `name`.
fn requires_capability(plan: &[u8], name: &[u8]) -> Result<bool, CompatError> {
    let mut r = PbR::new(plan);
    while let Some(f) = r.next_field()? {
        if f.number != F_CAPABILITIES || f.wire != WT_LEN {
            continue;
        }
        let cname = cap_name(f.bytes)?;
        if cname == name {
            return Ok(true);
        }
    }
    Ok(false)
}

/// Compare two sealed Plans.
///
/// `scratch_a`/`scratch_b` each hold one plan's pre-digest reconstruction and
/// must be at least as large as the plan they serve.
pub fn plan_compatibility(
    old: &[u8],
    new: &[u8],
    scratch_a: &mut [u8],
    scratch_b: &mut [u8],
) -> Result<i32, CompatError> {
    // Identity is by recomputed digest, not by the carried one — the same
    // reasoning as verification: a plan that merely CLAIMS a digest proves
    // nothing about its contents.
    let da = plan_recomputed_digest(old, scratch_a)?;
    let db = plan_recomputed_digest(new, scratch_b)?;
    if da == db {
        return Ok(COMPAT_IDENTICAL);
    }

    // A removed entry point takes away a surface someone may be calling.
    let mut r = PbR::new(old);
    while let Some(f) = r.next_field()? {
        if f.number != F_ENTRY_POINTS || f.wire != WT_LEN {
            continue;
        }
        let mut er = PbR::new(f.bytes);
        while let Some(ef) = er.next_field()? {
            if ef.number == F_EP_NAME && ef.wire == WT_LEN && !has_entry_point(new, ef.bytes)? {
                return Ok(COMPAT_BREAKING);
            }
        }
    }

    // A newly required capability is a stricter demand on the runtime: a node
    // that ran the old version may not be able to run this one.
    let mut r = PbR::new(new);
    while let Some(f) = r.next_field()? {
        if f.number != F_CAPABILITIES || f.wire != WT_LEN {
            continue;
        }
        let cname = cap_name(f.bytes)?;
        if !requires_capability(old, cname)? {
            return Ok(COMPAT_BREAKING);
        }
    }

    Ok(COMPAT_COMPATIBLE)
}

// ------------------------------------------------------------------ schemas

/// The value of a length-delimited sub-field, if present.
fn sub_bytes(msg: &[u8], field: u32) -> Result<&[u8], CompatError> {
    let mut r = PbR::new(msg);
    while let Some(f) = r.next_field()? {
        if f.number == field && f.wire == WT_LEN {
            return Ok(f.bytes);
        }
    }
    Ok(&[])
}

/// The value of a varint sub-field, or 0.
fn sub_varint(msg: &[u8], field: u32) -> Result<u64, CompatError> {
    let mut r = PbR::new(msg);
    while let Some(f) = r.next_field()? {
        if f.number == field && f.wire == WT_VARINT {
            return Ok(f.value);
        }
    }
    Ok(0)
}

/// Find the message named `pkg`.`name` in `fds`, returning its `DescriptorProto`.
fn descriptor_message<'a>(
    fds: &'a [u8],
    pkg: &[u8],
    name: &[u8],
) -> Result<Option<&'a [u8]>, CompatError> {
    let mut r = PbR::new(fds);
    while let Some(f) = r.next_field()? {
        if f.number != F_FDS_FILE || f.wire != WT_LEN {
            continue;
        }
        if sub_bytes(f.bytes, F_FD_PACKAGE)? != pkg {
            continue;
        }
        let mut fr = PbR::new(f.bytes);
        while let Some(mf) = fr.next_field()? {
            if mf.number == F_FD_MESSAGE_TYPE
                && mf.wire == WT_LEN
                && sub_bytes(mf.bytes, F_DP_NAME)? == name
            {
                return Ok(Some(mf.bytes));
            }
        }
    }
    Ok(None)
}

/// Compare two Schema closures (`FileDescriptorSet`s in canonical order).
pub fn schema_compatibility(old: &[u8], new: &[u8]) -> Result<i32, CompatError> {
    if old == new {
        return Ok(COMPAT_IDENTICAL);
    }

    // Every message in `old` must still exist, and every field it declared must
    // be preserved by number, type, type_name and label. Additions are fine.
    let mut r = PbR::new(old);
    while let Some(f) = r.next_field()? {
        if f.number != F_FDS_FILE || f.wire != WT_LEN {
            continue;
        }
        let pkg = sub_bytes(f.bytes, F_FD_PACKAGE)?;
        let mut fr = PbR::new(f.bytes);
        while let Some(mf) = fr.next_field()? {
            if mf.number != F_FD_MESSAGE_TYPE || mf.wire != WT_LEN {
                continue;
            }
            let mname = sub_bytes(mf.bytes, F_DP_NAME)?;
            let Some(nm) = descriptor_message(new, pkg, mname)? else {
                return Ok(COMPAT_BREAKING); // message removed
            };
            let mut dr = PbR::new(mf.bytes);
            while let Some(df) = dr.next_field()? {
                if df.number != F_DP_FIELD || df.wire != WT_LEN {
                    continue;
                }
                let num = sub_varint(df.bytes, F_FIELD_NUMBER)?;
                let Some(nf) = descriptor_field(nm, num)? else {
                    return Ok(COMPAT_BREAKING); // field removed or renumbered
                };
                if sub_varint(nf, F_FIELD_TYPE)? != sub_varint(df.bytes, F_FIELD_TYPE)?
                    || sub_varint(nf, F_FIELD_LABEL)? != sub_varint(df.bytes, F_FIELD_LABEL)?
                    || sub_bytes(nf, F_FIELD_TYPE_NAME)? != sub_bytes(df.bytes, F_FIELD_TYPE_NAME)?
                {
                    return Ok(COMPAT_BREAKING); // type or label changed
                }
            }
        }
    }
    Ok(COMPAT_COMPATIBLE)
}

/// The field with number `num` in a `DescriptorProto`.
fn descriptor_field(msg: &[u8], num: u64) -> Result<Option<&[u8]>, CompatError> {
    let mut r = PbR::new(msg);
    while let Some(f) = r.next_field()? {
        if f.number == F_DP_FIELD && f.wire == WT_LEN && sub_varint(f.bytes, F_FIELD_NUMBER)? == num
        {
            return Ok(Some(f.bytes));
        }
    }
    Ok(None)
}
