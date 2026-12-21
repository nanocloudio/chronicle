//! Pipeline executor — Fluxor `.fmod` app module.
//!
//! PARAM-DRIVEN: the stage table is NOT baked — it arrives as an `ir`
//! blob param, lowered at load into a serialized
//! `[nstages]` then per stage `[route:u8][cost:u32][len:u16][code]` container. So
//! one pipeline binary runs ANY Pipeline: the compiler emits each
//! stage's bytecode, a config packs the container, and this module threads a
//! record frame through the stages, serializing each stage's constructed message
//! as the next stage's input.
//!
//! Records arrive on `record_in` and leave on `result_out`. Where a graph wires
//! the exchange ports, the same stages run between exchange records instead, in
//! the roles `exchange_core.rs` describes — provider (`request_in`), answer
//! (`response_out` with `answer`), requester (`request_out` + `response_in`),
//! and relay in either direction. The parts of an exchange other than its body
//! map to data fields named by the `*_field` params, so a codec only ever reads
//! or writes a body.
//!
//! The staged executor + container codec live in `pipeline_core.rs`, which this
//! module and the test harness (`tests/harness/tests/pipeline.rs`) both
//! `include!`, so the tests run the code that ships.

#![no_std]

use core::ffi::c_void;

use abi::SyscallTable;
use fluxor_abi as abi;

use fluxor_rt::*;

// The exchange contract: one definition shared with every requester and
// provider in the workspace.
use exchange::{kind, record_kind, Collector, ExchangeId, KEY_MAX, PAYLOAD_MAX, RECORD_MAX};
use exchange_http::{status, Http};
use fluxor_abi::contracts::{exchange, exchange_http};

/// A decode program's scratch arena (values it builds rather than borrows):
/// room for three whole-record documents at `HOST`, so a decoder can
/// apply a policy's defaults (`rd::JSONDEF`, each a new copy) to a body of
/// the record ceiling; keys and hex (`CAT`, `HEX`) at `TINY`.
const DEC_SCRATCH: usize = if TINY { 1024 } else { 3 * REC_BUF };

/// Arena class: an MCU, but not the smallest. Exchange tables scale with it.
const SMALL: bool = abi::config::TARGET_CLASS <= abi::config::target_class::SMALL;
/// One exchange record as read or written: the contract's whole record, or
/// what a tiny target's ports declare.
const XREC: usize = if TINY { 1024 } else { RECORD_MAX };
/// Requests collected at once as a provider.
const XSLOTS: usize = if SMALL { 1 } else { 4 };
/// A collected request's meta run.
const XHDRS: usize = if TINY { 256 } else { 2048 };
/// The largest carry (field 254) a request keeps across its exchange, and the
/// largest request target collected.
const KEY_BUF: usize = if TINY { 64 } else { KEY_MAX };
/// The largest request body collected and the largest answer body assembled:
/// the contract's whole payload, or one record on a tiny target.
const XBODY: usize = if TINY { REC_BUF } else { PAYLOAD_MAX };
/// Requests in flight as a requester. The window is what applies
/// BACKPRESSURE: at the limit the pipeline admits nothing until an answer
/// frees a slot, so it never runs ahead of a provider that has not answered.
const WINDOW: usize = if TINY {
    1
} else if SMALL {
    2
} else {
    8
};
/// The reply decoder's program buffer — absent on a tiny target, which
/// takes answers whose body is already a record frame.
const RDEC_PROG_BUF: usize = if TINY { 0 } else { PROG_BUF };
/// A content type this pipeline answers with by default.
const CT_BUF: usize = 64;

/// The admitted record reached its one defined output.
unsafe fn record_succeeded(s: &mut ModuleState, sys: &SyscallTable) {
    s.acct.input_succeeded();
    resolve_request(s, sys, None);
}

/// The admitted record reached a terminal failure; see [`record_succeeded`].
unsafe fn record_failed(s: &mut ModuleState, sys: &SyscallTable) {
    s.acct.input_failed();
    resolve_request(s, sys, Some(status::INTERNAL_SERVER_ERROR));
}

/// The record names a version this instance does not hold. It fails closed —
/// never run under another version — and is counted apart (`unavailable`, a
/// split of `inputs_failed`). An exchange it belongs to is answered 503, the
/// canonical status of the contract's BUSY outcome: not here, ask another
/// instance. Nothing goes downstream.
unsafe fn record_unavailable(s: &mut ModuleState, sys: &SyscallTable) {
    s.unavailable = s.unavailable.wrapping_add(1);
    s.acct.input_failed();
    resolve_request(s, sys, Some(status::SERVICE_UNAVAILABLE));
}

/// The exchange whose record just resolved. `refused` is `None` for a record
/// that succeeded, or the status a failed record's exchange is answered with
/// (500, or 503 for a version this instance does not hold). A request whose
/// record failed is answered here, so its requester is never left waiting; so
/// is the exchange an answering pipeline's record names, when that record fails
/// before its answer is written. Otherwise a
/// collected request is answered here with its status (`ack`), already
/// answered by its own record (`answer`), or left for the instance downstream that
/// answers it; either way its slot is free.
unsafe fn resolve_request(s: &mut ModuleState, sys: &SyscallTable, refused: Option<u16>) {
    if s.owed_open {
        s.owed_open = false;
        if let Some(st) = refused {
            s.requests_refused = s.requests_refused.wrapping_add(1);
            let id = s.owed_id;
            respond_status(s, sys, &id, st);
        }
    }
    if s.relay_open {
        s.relay_open = false;
        if let Some(st) = refused {
            s.requests_refused = s.requests_refused.wrapping_add(1);
            let id = s.relay_id;
            respond_status(s, sys, &id, st);
        }
    }
    if s.in_slot < 0 {
        return;
    }
    if let Some(st) = refused {
        s.requests_refused = s.requests_refused.wrapping_add(1);
        let id = s.in_id;
        respond_status(s, sys, &id, st);
    } else if s.ack && !s.in_answered {
        s.answered = s.answered.wrapping_add(1);
        let id = s.in_id;
        respond_status(s, sys, &id, status::OK);
    }
    s.in_answered = false;
    s.collector.release(s.in_slot as usize);
    s.in_slot = -1;
}

/// Place the `n`-byte record in `req_buf` on `request_out`, or hold it. One
/// that can never land is recorded in `exchange_refused`, and nothing more is
/// sent.
unsafe fn send_req(s: &mut ModuleState, sys: &SyscallTable, n: usize) {
    if s.exchange_refused != 0 {
        return;
    }
    if let Err(rc) = s.req_box.send(sys, s.req_out_chan, &s.req_buf, n) {
        s.exchange_refused = rc;
    }
}

/// Place the `n`-byte record in `resp_buf` on `response_out`, or hold it; as
/// [`send_req`].
unsafe fn send_resp(s: &mut ModuleState, sys: &SyscallTable, n: usize) {
    if s.exchange_refused != 0 {
        return;
    }
    if let Err(rc) = s.resp_box.send(sys, s.resp_out_chan, &s.resp_buf, n) {
        s.exchange_refused = rc;
    }
}

/// Answer an exchange with a status and no body, on `response_out`.
unsafe fn respond_status(s: &mut ModuleState, sys: &SyscallTable, id: &ExchangeId, code: u16) {
    if let Some(n) = exchange_http::write_response(id, code, b"", b"", &mut s.resp_buf) {
        send_resp(s, sys, n);
    }
}

/// Whether the result record in `out_buf` names a status in the mapped status
/// field: a request's stages refusing it, by saying how.
unsafe fn names_status(s: &ModuleState, out_len: usize) -> bool {
    let frame = core::slice::from_raw_parts(s.out_buf.as_ptr(), out_len);
    s.map.status != 0 && frame_field_bytes(frame, s.map.status).is_some()
}

/// The bytes of field `number` in a record frame, if the frame carries it —
/// a raw scan, so no decode of the whole frame just to read one field.
fn frame_field_bytes(frame: &[u8], number: u8) -> Option<&[u8]> {
    let count = *frame.first()? as usize;
    let mut p = 1usize;
    for _ in 0..count {
        let h = frame.get(p..p + 4)?;
        let len = u16::from_le_bytes([*h.get(2)?, *h.get(3)?]) as usize;
        let body = frame.get(p + 4..p + 4 + len)?;
        if *h.first()? == number {
            return Some(body);
        }
        p += 4 + len;
    }
    None
}

/// Whether a channel has a record to read.
unsafe fn readable(sys: &SyscallTable, ch: i32) -> bool {
    if ch < 0 {
        return false;
    }
    let poll = (sys.channel_poll)(ch, 0x01);
    poll > 0 && (poll as u32 & 0x01) != 0
}

/// Read one exchange record into `xrec`. `0` when none is waiting.
unsafe fn read_record(s: &mut ModuleState, sys: &SyscallTable, ch: i32) -> usize {
    if !readable(sys, ch) {
        return 0;
    }
    let n = (sys.channel_read)(ch, s.xrec.as_mut_ptr(), XREC);
    if n <= 0 {
        0
    } else {
        s.moved = true;
        n as usize
    }
}

/// The requester's answers: take one response record. A whole answer becomes
/// a record on `result_out` — its body through `response_decode` (or itself one
/// record frame), the request's carry restored at 254, the status at 253 and at
/// the mapped fields. LINK_DOWN marks every open exchange for a replay, LINK_UP
/// lets the replays go.
///
/// Never inlined, like every path here that holds a field table: inlined into
/// `module_step`, its tables would sit on the stack under every stage run.
#[inline(never)]
unsafe fn requester_step(s: &mut ModuleState, sys: &SyscallTable) {
    // A retained answer record goes first; nothing else is taken meanwhile.
    if !s.reply_pending.is_empty() {
        let plen = s.reply_pending.len as u32;
        let outch = SysChan::new(sys, s.out_chan);
        match s.reply_pending.drain(&outch, &s.reply_buf) {
            Staged::Delivered => {
                s.moved = true;
                s.acct.output_drained(plen);
                s.acct.input_succeeded();
            }
            Staged::Pending => {}
            Staged::Failed(_) => {
                s.moved = true;
                s.reply_pending = Pending { off: 0, len: 0 };
                s.acct.output_failed_pending(plen);
                s.acct.input_failed();
            }
        }
        return;
    }
    let n = read_record(s, sys, s.resp_in_chan);
    if n == 0 {
        return;
    }
    let rec = core::slice::from_raw_parts(s.xrec.as_ptr(), n);
    let at = match s.inflight.accept(rec) {
        Answer::Whole(at) => at,
        Answer::LinkDown(lost) => {
            s.link_downs = s.link_downs.wrapping_add(1);
            s.link_up = false;
            let _ = lost;
            return;
        }
        Answer::LinkUp => {
            s.link_up = true;
            return;
        }
        // Another requester's answer on a fanned `response_in`.
        Answer::Partial | Answer::Foreign => return,
        Answer::Aborted | Answer::TooLarge | Answer::Unknown => {
            s.answers_failed = s.answers_failed.wrapping_add(1);
            return;
        }
    };
    deliver_answer(s, sys, at);
    s.inflight.release(at);
}

/// Append `f` at `fields[*n]`. False when the table is full.
fn push_field<'a>(fields: &mut [Field<'a>], n: &mut usize, f: Field<'a>) -> bool {
    match fields.get_mut(*n) {
        Some(dst) => {
            *dst = f;
            *n += 1;
            true
        }
        None => false,
    }
}

/// Turn the whole answer in in-flight slot `at` into a record on `result_out`.
#[inline(never)]
unsafe fn deliver_answer(s: &mut ModuleState, sys: &SyscallTable, at: usize) {
    // Read through a raw place: the answer borrows the in-flight table while
    // the counters beside it change.
    let Some(ans) = (*core::ptr::addr_of!(s.inflight)).answer(at) else {
        return;
    };
    if ans.status >= 400 {
        s.refused = s.refused.wrapping_add(1);
    }
    s.acct.admit_input(ans.body.len() as u64);
    // With no `result_out` wired the chain ends at the effect: the answer's
    // status is the record's outcome and there is nothing to build.
    if s.out_chan < 0 {
        s.answers = s.answers.wrapping_add(1);
        if ans.status < 400 {
            s.acct.input_succeeded();
        } else {
            s.acct.input_failed();
        }
        return;
    }
    let mut fields = [Field {
        number: 0,
        value: Value::Null,
    }; MAX_PIPE_FIELDS];
    // A 2xx body is the answer and must decode. Any other status's body is the
    // provider's own — an error text, or nothing — and need not have the
    // answer's shape: when it does not decode, the record carries the status
    // and the carry alone, so the stages after still answer at once.
    let refusal = !(200..300).contains(&ans.status);
    let mut b = Builder::new();
    let decoded: Result<usize, bool> = if s.rdec_len > 0 {
        let prog = core::slice::from_raw_parts(s.rdec.as_ptr(), s.rdec_len as usize);
        let scr = core::slice::from_raw_parts_mut(s.dec_scratch.as_mut_ptr(), DEC_SCRATCH);
        match eval_decode_scratch(prog, ans.body, scr, &mut b, 100_000) {
            Err(e) => Err(e == EvalError::BuildOverflow),
            Ok(()) => {
                let m = b.message();
                if m.fields.len() > fields.len() {
                    Err(true)
                } else {
                    fields[..m.fields.len()].copy_from_slice(m.fields);
                    Ok(m.fields.len())
                }
            }
        }
    } else if ans.body.is_empty() {
        Ok(0)
    } else {
        decode_frame(ans.body, &mut fields).map_err(|e| e.over_bound())
    };
    let nf = match decoded {
        Ok(n) => n,
        Err(_) if refusal => 0,
        Err(over_bound) => {
            if over_bound {
                s.over_bound = s.over_bound.wrapping_add(1);
            }
            s.answers_failed = s.answers_failed.wrapping_add(1);
            s.acct.input_failed();
            return;
        }
    };
    // The carry and the status are the exchange's to say: any the body itself
    // carried under those numbers, or under a mapped field, is replaced.
    let map = s.map;
    let taken = |num: u32| {
        num == CARRY_FIELD
            || num == EXCHANGE_STATUS_FIELD
            || (map.status != 0 && num == map.status as u32)
            || (map.content_type != 0 && num == map.content_type as u32)
    };
    let mut n = 0usize;
    for i in 0..nf {
        let f = fields[i];
        if taken(f.number) {
            continue;
        }
        fields[n] = f;
        n += 1;
    }
    let mut ok = true;
    if !ans.carry.is_empty() {
        ok &= push_field(
            &mut fields,
            &mut n,
            Field {
                number: CARRY_FIELD,
                value: Value::Frame(ans.carry),
            },
        );
    }
    ok &= push_field(
        &mut fields,
        &mut n,
        Field {
            number: EXCHANGE_STATUS_FIELD,
            value: Value::Int(ans.status as i64),
        },
    );
    // An answer keeps its status and content type, not its meta: the meta
    // field is the request's alone.
    let answer_map = FieldMap { meta: 0, ..map };
    if ok {
        match response_fields(
            &answer_map,
            ans.status,
            ans.content_type,
            &[],
            &mut fields,
            n,
        ) {
            Ok(m) => n = m,
            Err(_) => ok = false,
        }
    }
    if !ok {
        s.over_bound = s.over_bound.wrapping_add(1);
        s.answers_failed = s.answers_failed.wrapping_add(1);
        s.acct.input_failed();
        return;
    }
    let out = core::slice::from_raw_parts_mut(s.reply_buf.as_mut_ptr(), REC_BUF);
    let rl = match encode_frame(
        &Message {
            fields: &fields[..n],
        },
        out,
    ) {
        Ok(rl) => rl,
        Err(_) => {
            s.answers_failed = s.answers_failed.wrapping_add(1);
            s.acct.input_failed();
            return;
        }
    };
    s.answers = s.answers.wrapping_add(1);
    let outch = SysChan::new(sys, s.out_chan);
    match s.reply_pending.stage(&outch, &s.reply_buf, rl) {
        Staged::Delivered => {
            s.acct.output_delivered_now(rl as u32);
            s.acct.input_succeeded();
        }
        Staged::Pending => s.acct.output_staged(rl as u32),
        Staged::Failed(_) => {
            s.reply_pending = Pending { off: 0, len: 0 };
            s.acct.output_failed_now();
            s.acct.input_failed();
        }
    }
}

/// Collect provider requests: take one request record from `request_in`. A
/// grant or refusal the collector owes is written on `response_out`. Returns
/// the length of the record frame built in `xframe` once a request is whole.
#[inline(never)]
unsafe fn provider_intake(s: &mut ModuleState, sys: &SyscallTable) -> Option<usize> {
    let n = read_record(s, sys, s.req_in_chan);
    if n == 0 {
        return None;
    }
    s.acct.admit_input(n as u64);
    let rec = core::slice::from_raw_parts(s.xrec.as_ptr(), n);
    let done = s.collector.accept(rec);
    if let Some((id, why)) = s.collector.take_refusal() {
        s.requests_refused = s.requests_refused.wrapping_add(1);
        s.acct.reject_input(0);
        respond_status(s, sys, &id, exchange_http::canonical_status(why.outcome()));
        return None;
    }
    if let Some((id, bytes)) = s.collector.take_grant() {
        if let Some(m) = exchange::write_credit(&id, bytes, &mut s.resp_buf) {
            send_resp(s, sys, m);
        }
    }
    let at = match done {
        Ok(Some(at)) => at,
        Ok(None) => return None,
        Err(_) => {
            s.requests_refused = s.requests_refused.wrapping_add(1);
            return None;
        }
    };
    s.in_slot = at as i8;
    let built = request_record(s, at);
    if built.is_none() {
        record_failed(s, sys);
    }
    built
}

/// Build the record a whole collected request becomes, into `xframe`: its body
/// through `decode` (or itself one record frame, or no fields when empty), and
/// its id, method, target and meta at the mapped fields.
#[inline(never)]
unsafe fn request_record(s: &mut ModuleState, at: usize) -> Option<usize> {
    // Read through a raw place: the request borrows the collector while the
    // fields beside it change.
    let req = (*core::ptr::addr_of!(s.collector)).request(at)?;
    s.in_id = req.id;
    let mut fields = [Field {
        number: 0,
        value: Value::Null,
    }; MAX_PIPE_FIELDS];
    let mut b = Builder::new();
    let nf = if s.dec_len > 0 {
        let dec = core::slice::from_raw_parts(s.dec.as_ptr(), s.dec_len as usize);
        let scr = core::slice::from_raw_parts_mut(s.dec_scratch.as_mut_ptr(), DEC_SCRATCH);
        if let Err(e) = eval_decode_scratch(dec, req.body, scr, &mut b, 100_000) {
            if e == EvalError::BuildOverflow {
                s.over_bound = s.over_bound.wrapping_add(1);
            }
            return None;
        }
        let m = b.message();
        if m.fields.len() > fields.len() {
            s.over_bound = s.over_bound.wrapping_add(1);
            return None;
        }
        fields[..m.fields.len()].copy_from_slice(m.fields);
        m.fields.len()
    } else if req.body.is_empty() {
        0
    } else {
        decode_frame(req.body, &mut fields).ok()?
    };
    let id = req.id.0;
    let map = s.map;
    let Ok(n) = request_fields(&map, &id, req.verb, req.target, req.meta, &mut fields, nf) else {
        s.over_bound = s.over_bound.wrapping_add(1);
        return None;
    };
    let out = core::slice::from_raw_parts_mut(s.xframe.as_mut_ptr(), REC_BUF);
    encode_frame(
        &Message {
            fields: &fields[..n],
        },
        out,
    )
    .ok()
}

/// A relay's request record: a HEAD becomes a record of its mapped parts in
/// `xframe` (its flags, method and inline body kept for the HEAD it is
/// rewritten into); any other record is forwarded to `request_out` untouched.
#[inline(never)]
unsafe fn relay_intake(s: &mut ModuleState, sys: &SyscallTable) -> Option<usize> {
    let n = read_record(s, sys, s.req_in_chan);
    if n == 0 {
        return None;
    }
    let rec = core::slice::from_raw_parts(s.xrec.as_ptr(), n);
    if record_kind(rec) != Some(kind::HEAD) {
        s.relayed = s.relayed.wrapping_add(1);
        for (d, x) in s.req_buf.iter_mut().zip(rec.iter()) {
            *d = *x;
        }
        send_req(s, sys, n);
        return None;
    }
    s.acct.admit_input(n as u64);
    let Ok(exchange::Record::Head(h)) = exchange::parse_request::<Http>(rec) else {
        // A HEAD that does not parse is still an exchange its requester
        // waits on.
        s.acct.input_failed();
        s.requests_refused = s.requests_refused.wrapping_add(1);
        if let Some(id) = exchange::record_id(rec) {
            respond_status(s, sys, &id, status::BAD_REQUEST);
        }
        return None;
    };
    s.relay_id = h.id;
    s.relay_open = true;
    s.relay_flags = h.flags;
    s.relay_op = h.op;
    s.relay_method = h.verb;
    s.relay_credit = h.resp_credit;
    // The inline body stays where it is in `xrec` until the HEAD is rewritten.
    s.relay_body_at = (n - h.body.len()) as u16;
    s.relay_body_len = h.body.len() as u16;
    let mut fields = [Field {
        number: 0,
        value: Value::Null,
    }; MAX_PIPE_FIELDS];
    let id = h.id.0;
    let built = request_fields(&s.map, &id, h.verb, h.target, h.meta, &mut fields, 0)
        .ok()
        .and_then(|k| {
            let out = core::slice::from_raw_parts_mut(s.xframe.as_mut_ptr(), REC_BUF);
            encode_frame(
                &Message {
                    fields: &fields[..k],
                },
                out,
            )
            .ok()
        });
    if built.is_none() {
        s.over_bound = s.over_bound.wrapping_add(1);
        record_failed(s, sys);
    }
    built
}

/// Forward one response record from `response_in` to `response_out` untouched:
/// this instance is on the answer path for another instance's exchanges.
unsafe fn relay_response(s: &mut ModuleState, sys: &SyscallTable) {
    let n = read_record(s, sys, s.resp_in_chan);
    if n == 0 {
        return;
    }
    for (d, x) in s.resp_buf.iter_mut().zip(s.xrec.iter()).take(n) {
        *d = *x;
    }
    s.relayed = s.relayed.wrapping_add(1);
    send_resp(s, sys, n);
}

/// Send the next request owed to the provider — lost to a LINK_DOWN or opened
/// while the link was down — once the link is up.
unsafe fn replay_step(s: &mut ModuleState, sys: &SyscallTable) {
    if !s.link_up {
        return;
    }
    let Some((at, req)) = s.inflight.next_replay() else {
        return;
    };
    let n = req.len();
    for (d, x) in s.req_buf.iter_mut().zip(req.iter()) {
        *d = *x;
    }
    s.inflight.replayed(at);
    s.replayed = s.replayed.wrapping_add(1);
    // The next replay owed goes in the next pass.
    s.moved = true;
    send_req(s, sys, n);
}
// Evaluator + staged executor + container codec + hex codec — identical source
// to the host harness (tests/harness), all in ONE module so cross-references resolve.
pub mod pipe {
    use super::abi::SyscallTable;
    include!("../../common/vm_core.rs");
    include!("../../common/pipeline_core.rs");
    // The decision executor, so a decision can be a STAGE rather than an instance.
    include!("../../common/decision_core.rs");
    include!("../../common/hex_core.rs");
    include!("../../common/blob_core.rs");
    include!("../../common/plan_stamp_core.rs");
    include!("../../common/ser_core.rs");
    include!("../../common/rd_core.rs");
    include!("../../common/version_core.rs");
    include!("../../common/lower_core.rs");
    include!("../../common/disposition_core.rs");
    include!("../../common/io_core.rs");
    include!("../../common/accounting_core.rs");
    include!("../../common/syschan_core.rs");
    include!("../../common/pipeline_reload_core.rs");
    // Exchange records ↔ records, beside the contract it maps.
    use super::{exchange, exchange_http};
    include!("../../common/exchange_core.rs");
}

/// Validate every stage of every version with the scanner its kind names.
///
/// Returns true when any stage is bad. A compute stage is scanned for unknown
/// opcodes and truncation; a decision stage is scanned as a decision
/// container, a map stage as a map container, and a guard as the bool program
/// it is. Skipping any would admit a program this build cannot run. A
/// declared kind this build does not run (`stage_kind_known`) is bad outright,
/// never scanned as compute.
fn scan_kinded_versions(vbin: &[u8], kinds: &[u8]) -> bool {
    let Some(vt) = parse_version_table(vbin) else {
        return true;
    };
    let mut v = 0usize;
    while let Some(e) = vt.entry(v) {
        let prog = e.prog;
        let ns = stage_count(prog);
        let mut i = 0usize;
        while i < ns {
            let Some(st) = stage_at(prog, i) else {
                return true;
            };
            let bad = match kinds.get(i).copied().unwrap_or(STAGE_KIND_COMPUTE) {
                STAGE_KIND_COMPUTE | STAGE_KIND_GUARD => scan_stage_code(st.code).is_err(),
                STAGE_KIND_DECISION => scan_decision_container(st.code).is_err(),
                STAGE_KIND_MAP => scan_map_container(st.code).is_err(),
                _ => true,
            };
            if bad {
                return true;
            }
            i += 1;
        }
        v += 1;
    }
    false
}

/// Runs each stage with the executor its kind names.
///
/// A DECISION is one input, one output and the same decode/evaluate/encode
/// shape as a compute stage; only the program format differs. Threading it
/// here makes a chain that routes mid-way ONE instance instead of
/// `pipeline -> decision -> pipeline`, so the two channel hops either side of
/// the decision are not paid.
struct KindedEval;

impl StageEval for KindedEval {
    fn eval(
        &self,
        stage: &Stage,
        src: &[u8],
        dst: &mut [u8],
        spent: &mut u64,
    ) -> Result<usize, PipeError> {
        match stage.kind {
            STAGE_KIND_COMPUTE => run_stage_metered(stage, src, dst, spent),
            STAGE_KIND_DECISION => run_decision_stage(stage, src, dst, spent),
            STAGE_KIND_MAP => run_map_stage(stage.code, src, dst, spent),
            STAGE_KIND_GUARD => run_guard_stage(stage, src, dst, spent),
            // Refused at load (`scan_kinded_versions`, `lower_stages_kinded`);
            // the fail-closed answer should one reach a record anyway.
            other => Err(PipeError::StageEval(EvalError::BadOpcode(other))),
        }
    }
}

/// One DECISION stage: decode, route, encode the fired branch's record.
#[inline(never)]
fn run_decision_stage(
    stage: &Stage,
    src: &[u8],
    dst: &mut [u8],
    spent: &mut u64,
) -> Result<usize, PipeError> {
    let mut fields = [Field {
        number: 0,
        value: Value::Null,
    }; MAX_PIPE_FIELDS];
    let nf = decode_frame(src, &mut fields)?;
    let params = [Message {
        fields: &fields[..nf],
    }];
    let mut builder = Builder::new();
    let mut sbuf = [0u8; STAGE_SCRATCH_CAP];
    let mut scratch = Scratch::new(&mut sbuf);
    let mut w = 0u64;
    let fired = run_decision_metered(stage.code, &params, &mut builder, &mut scratch, &mut w);
    *spent += w;
    match fired {
        // Which branch fired is an audit fact the standalone `decision`
        // module reports on its own instrument. Inline, the result record
        // IS the report: the next stage sees what a downstream instance would.
        Ok(_) => encode_frame_scratch(&builder.message(), &scratch, dst),
        Err(_) => Err(PipeError::NotConstructed),
    }
}

use pipe::{
    admit_frame, decode_frame, drain_all, encode_frame, encode_frame_scratch, eval_bytes,
    eval_decode_scratch, frame_len, frame_without, is_data_field, lower_stages_kinded,
    parse_version_table, pipeline_reload_kinded, rd_frame, record_id, request_fields, request_head,
    response_fields, response_head, run_decision_metered, run_guard_stage, run_map_stage,
    run_stage_metered, run_stages_with, scan_decision_container, scan_map_container,
    scan_stage_code, scan_version_table, stage_at, stage_count, version_selector_from_frame,
    Accounting, Admit, Answer, BlobIn, Builder, EvalError, Field, FieldMap, Inflight, Message,
    Mode, Pending, PipeError, PlanStamp, RdFrame, Scratch, Stage, StageEval, Staged, Stamp,
    SysChan, Value, ACCT_IS_GAUGE, ACCT_METRIC_COUNT, CARRY_FIELD, EXCHANGE_STATUS_FIELD,
    MAX_INSTANCE_STAGES, MAX_PIPE_FIELDS, PLAN_LOG_CAP, STAGE_KIND_COMPUTE, STAGE_KIND_DECISION,
    STAGE_KIND_GUARD, STAGE_KIND_MAP, STAGE_SCRATCH_CAP,
};

// Telemetry emit helpers — crate root, after the SDK runtime so its primitives are in scope.
include!("../../common/telemetry_core.rs");
// The step's next wake, armed once before it returns.
include!("../../common/wake_core.rs");

const PROG_BUF: usize = pipe::PIPE_PROG_BUF;
/// The trailing encoder's output and the ingress decoder's frame: one record,
/// keyed on the target class with it. An encoded body becomes an exchange record's body or is
/// copied into `out_buf` for delivery, and a decoded frame is a stage input.
const ENC_BUF: usize = REC_BUF;

/// One record, in bytes: the read buffer, both stage ping-pong buffers and
/// the write buffer.
///
/// A `pipeline` carries whatever record its graph carries, and the failure
/// mode when one overruns is why the bound is generous: the record is not
/// truncated, it is DROPPED. `channel_read` stops at the buffer, the codec
/// then reads a length the rest of the record was going to satisfy, fails,
/// and the record vanishes with a counter. From the client that is a request
/// that never answers, which is the hardest possible shape to diagnose from
/// the outside.
///
/// A single compact JWS is ~350 bytes, and an HTTP envelope carrying one
/// carries the path and header block beside it.
///
/// Which is why the bound is DERIVED from the state arena rather than fixed: the
/// records that justify a generous ceiling are the ones a constrained target
/// cannot receive. Three 4 KiB record buffers plus two 8 KiB version tables would
/// be half of a 64 KiB arena, and a JWS inside an HTTP envelope cannot reach a
/// graph with no room for an HTTP stack beside this module. Five hundred and
/// twelve bytes is a sensor record and a decision result, which is what such a
/// graph carries.
///
/// A CAPACITY choice rather than a variant, because the drop-not-truncate failure
/// mode is identical at either size: an overrun is refused and counted the same
/// way, so the two builds differ in what they can hold and in nothing else. The
/// manifest declares the matching `max_record` per target, so the advertised
/// ceiling and the buffer behind it cannot disagree.
///
/// `expression` and `decision` carry the same bound, and must: the three sit on
/// one channel family, so an instance that admitted more than its downstream would
/// pass records that instance must then refuse. `limit-register.md` records the
/// coupling and the gate holds the three to one derivation.
const TINY: bool = abi::config::TARGET_CLASS == abi::config::target_class::TINY;
const REC_BUF: usize = if TINY { 512 } else { 4096 };
/// Backing buffer for the version table (holds every loaded version's program;
/// mutable for hot reload). Larger than one program so several versions coexist.
///
/// Held in TWO copies (active + candidate) so a reload can be staged and
/// rejected without disturbing what is running, so this constant costs twice
/// what it says. On a 64 KiB arena that is a quarter of everything for a
/// blue/green capability a sensor node does not exercise — such a node is
/// reconfigured by OTA, not by hot-swapping program versions under load — so it
/// carries one program's worth plus headroom instead.
const VBIN_BUF: usize = if TINY { 3072 } else { 8192 };
/// Control-message scratch for the `ctrl_input` port (hot-reload ops).
const CTRL_BUF: usize = 4096;

#[repr(C)]
struct ModuleState {
    syscalls: *const SyscallTable,
    in_chan: i32,
    out_chan: i32,
    in_buf: [u8; REC_BUF],
    buf_a: [u8; REC_BUF],
    buf_b: [u8; REC_BUF],
    out_buf: [u8; REC_BUF],
    /// The Plan this instance's programs came from (`plan` param).
    plan: PlanStamp,
    // `ir`, arrived into `ir_scratch` and lowered into `prog`, which
    // becomes the single default version when no `versions` table is given.
    ir_in: BlobIn,
    prog: [u8; PROG_BUF],
    ir_scratch: [u8; PROG_BUF],
    ver_in: BlobIn,
    vbin: [u8; VBIN_BUF],
    vbin_len: u16,
    /// The candidate table a reload is staged and validated in before it
    /// replaces `vbin`.
    vbin_cand: [u8; VBIN_BUF],
    /// Declared stage kinds, parallel to the stage container. Empty means
    /// every stage is compute.
    stage_kinds: [u8; MAX_INSTANCE_STAGES],
    stage_kinds_len: u8,
    kinds_in: BlobIn,
    /// One retained output frame on `result_out`, drained before any new input
    /// is admitted.
    pending: Pending,

    // ── Exchange ports: in[1] `response_in`, out[1] `request_out`,
    //    in[2] `request_in`, out[2] `response_out`; `-1` where unwired.
    resp_in_chan: i32,
    req_out_chan: i32,
    req_in_chan: i32,
    resp_out_chan: i32,
    /// Which data fields carry an exchange's id, method, target, meta,
    /// status and content type.
    map: FieldMap,
    /// The method a request asks when its record names none.
    method: u8,
    /// What each request this instance opens asks for (`exchange::op`).
    op: u8,
    /// The content type an answer carries when its record names none.
    content_type: [u8; CT_BUF],
    content_type_len: u8,
    /// This instance's result is the response to the exchange its record names.
    answer: bool,
    /// This instance answers each collected request with its status once the
    /// record resolves, as a sink.
    ack: bool,
    /// Requests collected as a provider, and the one whose record is in flight
    /// (`in_slot` `-1` when none).
    collector: Collector<Http, XSLOTS, KEY_BUF, XHDRS, XBODY>,
    in_slot: i8,
    in_id: ExchangeId,
    /// The collected request's own record answered it (`answer`, or a
    /// status its stages named), so `ack` owes nothing more.
    in_answered: bool,
    /// The requester's exchanges in flight.
    inflight: Inflight<WINDOW, KEY_BUF, XREC, XBODY>,
    /// The provider's backend link is up: replays may go.
    link_up: bool,
    /// One exchange record as read.
    xrec: [u8; XREC],
    /// The record a collected or relayed request becomes.
    xframe: [u8; REC_BUF],
    /// Request records written on `request_out`, held when the ring is full.
    req_buf: [u8; XREC],
    req_box: ExchangeOutbox,
    /// Response records written on `response_out`, held likewise.
    resp_buf: [u8; XREC],
    resp_box: ExchangeOutbox,
    /// The answer a record either exchange port can never carry was refused
    /// with; 0 when none was. Nothing more is sent once it is set, and the
    /// step fails with it.
    exchange_refused: i32,
    /// The relayed HEAD in flight: its exchange, whether it is still owed an
    /// outcome, its flags, method, response credit, and where its inline body
    /// sits in `xrec`.
    relay_id: ExchangeId,
    relay_open: bool,
    relay_flags: u8,
    relay_op: u8,
    relay_method: u8,
    relay_credit: u32,
    relay_body_at: u16,
    relay_body_len: u16,
    /// The exchange an answering pipeline's admitted record names, owed an
    /// outcome until the record resolves.
    owed_id: ExchangeId,
    owed_open: bool,
    /// The program that turns an answer body into a record. Without it an
    /// answer body must be one record frame.
    rdec_in: BlobIn,
    rdec: [u8; RDEC_PROG_BUF],
    rdec_len: u16,
    /// One retained answer record, drained before another answer is taken.
    reply_pending: Pending,
    reply_buf: [u8; REC_BUF],
    /// Requester: answers with a status of 400 or above, answers turned into
    /// records, answers that could not be, requests sent again after a
    /// LINK_DOWN, and LINK_DOWN signals seen.
    refused: u32,
    answers: u32,
    answers_failed: u32,
    replayed: u32,
    link_downs: u32,
    /// Provider: requests answered as a sink, and requests refused.
    answered: u32,
    requests_refused: u32,
    /// Records forwarded untouched as a relay.
    relayed: u32,
    /// Records refused because their carry exceeds `KEY_BUF` — refused, never
    /// truncated, since a clipped context rejoins the wrong request.
    carry_refused: u32,
    /// Records refused for exceeding a bound: more fields than the field table
    /// holds, or more elements than a map stage declares. A subset of
    /// `inputs_failed`, counted apart because the remedy is capacity, not a fix.
    over_bound: u32,

    // Control port: hot-reload ops (add version / flip default / remove).
    ctrl_chan: i32,
    ctrl_buf: [u8; CTRL_BUF],
    reloads: u32,
    rejected: u32,    // hot-reload control messages the table rejected
    unavailable: u32, // records failed closed (a split of inputs_failed): their version is not held
    /// 1 = configuration fault at init/reload: the instance refuses input
    /// (declared metric; the named reason was logged once at error level).
    faulted: u32,

    // Optional trailing encoder: a byte-serialization program applied to the
    // final record to produce a body (an exchange's) or a wire payload. When
    // present, the module emits those bytes instead of a frame.
    enc_in: BlobIn,
    enc: [u8; PROG_BUF],
    enc_len: u16,
    enc_out: [u8; ENC_BUF],

    // Optional front-end decoder: a byte-deserialization program that parses
    // the next record of the raw byte stream on `record_in` (`raw_intake`), or
    // a collected request's body, into a record frame before the stages.
    dec_in: BlobIn,
    dec: [u8; PROG_BUF],
    dec_len: u16,
    dec_out: [u8; ENC_BUF],
    /// `decode_len`: every raw record is this many bytes; `0`, the decode
    /// program frames each record itself (`rd_core::rd_frame`).
    dec_fixed: u32,
    /// Raw bytes held in `in_buf` toward the next record — the rest of a read
    /// that carried more than one record, or the start of one a later read
    /// completes.
    in_have: u16,
    /// Bytes are being dropped to resynchronise on the next record: the
    /// whole run of them is ONE rejected input.
    hunting: bool,
    /// Raw bytes dropped resynchronising: bytes that began no record, and a
    /// buffer's worth that could not hold one.
    resync_bytes: u32,
    /// Where a decode program builds values (`CAT`, `HEX` — a key assembled
    /// from parts, an identity as hex); reused per record.
    dec_scratch: [u8; DEC_SCRATCH],

    /// The common accounting taxonomy: a delivered output resolves its input as
    /// `inputs_succeeded`; a terminal processing failure before any deliverable
    /// output — a version this instance does not hold among them — is `inputs_failed`.
    /// `reloads`/`rejected` count CONTROL messages and stay outside this taxonomy.
    acct: Accounting,
    /// A string param overflowed its buffer during parsing (truncated) — a fault,
    /// since a truncated stage/version table could decode to a different program.
    param_overflow: bool,
    /// Current operating mode (`Mode` as u8), published as `module_mode`.
    mode: u8,
    /// Wall-clock ms of the last telemetry publish (throttle state).
    tlm_last_ms: u64,
    /// This step read or delivered a record, so the next pass looks for the
    /// next one: bytes left unread on an input do not step the module again.
    moved: bool,
}

fluxor_rt::define_params! {
    ModuleState;

    // Every program param is a `blob`: the program's own bytes, in chunks of
    // at most 255 written straight into the buffer it runs from, the first
    // led by its whole length (blob_core). Hex once doubled every program in
    // a graph's config, and this instance's state with it.
    //
    // The trailing encoder's program (ser).
    4, encode, blob, 0 => |s, d, len| {
        s.enc_in.take(&mut s.enc, core::slice::from_raw_parts(d, len));
    };

    // The front-end decoder's program (rd): one that reads a whole request
    // (a target, a header, a JSON body, a key) is past one 255-byte chunk.
    5, decode, blob, 0 => |s, d, len| {
        s.dec_in.take(&mut s.dec, core::slice::from_raw_parts(d, len));
    };

    // A ready-made version table (`chronicle release`).
    2, versions, blob, 0 => |s, d, len| {
        s.ver_in.take(&mut s.vbin, core::slice::from_raw_parts(d, len));
    };

    // The program that turns an answer's body into a record (see
    // `response_in`). Without it an answer body must be one record frame.
    6, response_decode, blob, 0 => |s, d, len| {
        s.rdec_in.take(&mut s.rdec, core::slice::from_raw_parts(d, len));
    };

    // Which executor runs each stage, one byte per stage, parallel to the
    // stage container: `00` compute, `01` decision, `02` map. Absent means all
    // compute, which is what a graph that names no executors is asking for.
    // One vector serves every version in the table, hot-reloaded ones included.
    // More kinds than stages this build runs: refused, not cut short.
    //
    // Declared here rather than inside the stage container because that
    // container's bytes are recorded in a frozen corpus and in every emitted
    // graph: changing its shape would invalidate answers that cannot be
    // regenerated.
    3, stage_kinds, blob, 0 => |s, d, len| {
        s.kinds_in.take(&mut s.stage_kinds, core::slice::from_raw_parts(d, len));
    };
    // A stage IR container, lowered to a stage table at load (each stage's
    // cost re-derived).
    1, ir, blob, 0 => |s, d, len| {
        s.ir_in.take(&mut s.ir_scratch, core::slice::from_raw_parts(d, len));
    };
    // The sealed Plan's digest (`plan_stamp_core`).
    19, plan, blob, 0 => |s, d, len| {
        s.plan.take(core::slice::from_raw_parts(d, len));
    };

    // Which data fields carry the parts of an exchange that are not its body
    // (`exchange_core::FieldMap`); `0` leaves a part unmapped. Each must name a
    // data field, `1..=239`.
    8, id_field, u8, 0 => |s, d, len| { s.map.id = p_u8(d, len, 0, 0); };
    9, method_field, u8, 0 => |s, d, len| { s.map.method = p_u8(d, len, 0, 0); };
    10, target_field, u8, 0 => |s, d, len| { s.map.target = p_u8(d, len, 0, 0); };
    11, meta_field, u8, 0 => |s, d, len| { s.map.meta = p_u8(d, len, 0, 0); };
    12, status_field, u8, 0 => |s, d, len| { s.map.status = p_u8(d, len, 0, 0); };
    13, content_type_field, u8, 0 => |s, d, len| { s.map.content_type = p_u8(d, len, 0, 0); };
    // The method a request asks when its record names none: the HTTP
    // binding's verb codes, 0 for none (a publish names none).
    14, method, u8, 0 => |s, d, len| { s.method = p_u8(d, len, 0, 0); };
    // The content type an answer carries when its record names none.
    15, content_type, str, 0 => |s, d, len| {
        if len > CT_BUF { s.param_overflow = true; }
        let n = if len > CT_BUF { CT_BUF } else { len };
        let mut i = 0usize;
        while i < n {
            s.content_type[i] = *d.add(i);
            i += 1;
        }
        s.content_type_len = n as u8;
    };
    // This instance's result is the response to the exchange its record names.
    16, answer, u8, 0 => |s, d, len| { s.answer = p_u8(d, len, 0, 0) != 0; };
    // Answer each collected request with its status once its record resolves.
    17, ack, u8, 0 => |s, d, len| { s.ack = p_u8(d, len, 0, 0) != 0; };
    // The width of every raw record on `record_in`, for a fixed-width
    // producer; absent, the `decode` program frames each record by what it
    // reads. Past the record buffer, or without `decode`: a FAULT.
    7, decode_len, u32, 0 => |s, d, len| { s.dec_fixed = p_u32(d, len, 0, 0); };
    // What each request this instance opens asks for: the exchange contract's
    // `op` codes, 1 a CALL and 2 a PUBLISH to a durable destination.
    18, op, u8, 1 => |s, d, len| { s.op = p_u8(d, len, 0, exchange::op::CALL); };
}

fluxor_rt::module_facts! { state: ModuleState }

// The same figure as data, so `pack` records this engine's resident footprint
// in its manifest and a graph's state-arena demand is summable at compose time
// rather than discovered when the device fails to load it.

#[no_mangle]
#[link_section = ".text.module_new"]
#[allow(
    clippy::not_unsafe_ptr_arg_deref,
    reason = "the fluxor module ABI entry point: the runtime owns these pointers and \
              their validity is the ABI's contract, and the signature is fixed by that \
              contract rather than chosen here (`pipeline::module_new`)"
)]
pub extern "C" fn module_new(
    in_chan: i32,
    out_chan: i32,
    ctrl_chan: i32,
    params: *const u8,
    params_len: usize,
    state: *mut u8,
    state_size: usize,
    syscalls: *const c_void,
) -> i32 {
    unsafe {
        if syscalls.is_null() || state.is_null() {
            return -1;
        }
        if state_size < core::mem::size_of::<ModuleState>() {
            return -2;
        }
        let s = &mut *(state as *mut ModuleState);
        let sys = &*(syscalls as *const SyscallTable);
        s.syscalls = sys;
        s.in_chan = in_chan;
        s.out_chan = out_chan;
        s.ctrl_chan = ctrl_chan;
        s.in_buf = [0u8; REC_BUF];
        s.buf_a = [0u8; REC_BUF];
        s.buf_b = [0u8; REC_BUF];
        s.out_buf = [0u8; REC_BUF];
        s.ir_in = BlobIn::new();
        s.enc_in = BlobIn::new();
        s.enc_len = 0;
        s.dec_in = BlobIn::new();
        s.dec_len = 0;
        s.dec_fixed = 0;
        s.in_have = 0;
        s.hunting = false;
        s.resync_bytes = 0;
        s.ver_in = BlobIn::new();
        s.vbin_len = 0;
        s.kinds_in = BlobIn::new();
        s.vbin_cand = [0u8; VBIN_BUF];
        s.pending = Pending { off: 0, len: 0 };
        s.stage_kinds = [STAGE_KIND_COMPUTE; MAX_INSTANCE_STAGES];
        s.stage_kinds_len = 0;
        s.resp_in_chan = dev_channel_port(sys, 0, 1);
        s.req_out_chan = dev_channel_port(sys, 1, 1);
        s.req_in_chan = dev_channel_port(sys, 0, 2);
        s.resp_out_chan = dev_channel_port(sys, 1, 2);
        s.map = FieldMap::default();
        s.method = 0;
        s.op = exchange::op::CALL;
        s.content_type = [0u8; CT_BUF];
        s.content_type_len = 0;
        s.answer = false;
        s.ack = false;
        s.collector = Collector::new();
        s.in_slot = -1;
        s.in_id = ExchangeId::NONE;
        s.in_answered = false;
        s.inflight = Inflight::new();
        // Its exchanges carry its own `request_out` handle, so requesters
        // fanned into one provider each take only their own answers.
        s.inflight.set_tag(s.req_out_chan.to_le_bytes());
        s.link_up = true;
        s.req_box = ExchangeOutbox::new();
        s.resp_box = ExchangeOutbox::new();
        s.exchange_refused = 0;
        s.relay_id = ExchangeId::NONE;
        s.relay_open = false;
        s.owed_id = ExchangeId::NONE;
        s.owed_open = false;
        s.relay_flags = 0;
        s.relay_op = 0;
        s.relay_method = 0;
        s.relay_credit = 0;
        s.relay_body_at = 0;
        s.relay_body_len = 0;
        s.rdec_in = BlobIn::new();
        s.rdec_len = 0;
        s.reply_pending = Pending { off: 0, len: 0 };
        s.refused = 0;
        s.answers = 0;
        s.answers_failed = 0;
        s.replayed = 0;
        s.link_downs = 0;
        s.answered = 0;
        s.requests_refused = 0;
        s.relayed = 0;
        s.carry_refused = 0;
        s.over_bound = 0;
        s.param_overflow = false;
        s.mode = Mode::AwaitingConfig.as_u8();
        // Backdate so the FIRST telemetry publish fires promptly (dev_millis is
        // uptime, near 0 at startup), not only after one full interval.
        s.tlm_last_ms = dev_millis(sys).wrapping_sub(TLM_INTERVAL_MS);
        s.reloads = 0;
        s.rejected = 0;
        s.unavailable = 0;
        s.faulted = 0;
        s.plan = PlanStamp::new();

        parse_tlv(s, params, params_len);
        // A program param given but cut short or past its buffer is a FAULT
        // (below): a truncated program is a different program.
        let mut cut = false;
        if s.kinds_in.given() {
            match s.kinds_in.whole() {
                Some(n) => s.stage_kinds_len = n as u8,
                None => cut = true,
            }
        }

        // Build the version table. A `versions` param is a ready-made table; an
        // `ir` param becomes a single default-version table.
        // Lower the shipped `ir` IR container into the bytecode-stages
        // container `s.prog` (each stage's cost re-derived at load).
        // FAULT DISCIPLINE: a param that was PROVIDED but is broken — a
        // program cut short, a container that fails to lower, a program this build cannot
        // run — is a configuration fault, named once at error level; the
        // instance then refuses input (visible backpressure) rather than sitting
        // inert while records vanish. "No param" stays a distinct message.
        let mut fault: &'static [u8] = b"";
        let prog_n = if !s.ir_in.given() {
            None
        } else {
            match s.ir_in.whole() {
                None => {
                    cut = true;
                    None
                }
                Some(flen) => match lower_stages_kinded(
                    &s.ir_scratch[..flen],
                    &s.stage_kinds[..s.stage_kinds_len as usize],
                    &mut s.prog,
                ) {
                    Err(_) => {
                        fault = b"[pipeline] FAULT: stage IR container failed to lower";
                        None
                    }
                    Ok(n) => Some(n),
                },
            }
        };

        if s.ver_in.given() {
            match s.ver_in.whole() {
                Some(n) => s.vbin_len = n as u16,
                None => cut = true,
            }
        } else if let Some(n) = prog_n {
            // [1][0][digest:8 = 0][tag_len:0][prog_len:u16][prog]
            let mut w = 0usize;
            s.vbin[0] = 1;
            s.vbin[1] = 0;
            w += 2;
            let mut k = 0;
            while k < 8 {
                s.vbin[w] = 0;
                w += 1;
                k += 1;
            }
            s.vbin[w] = 0; // tag_len (empty tag = default only)
            w += 1;
            let pl = (n as u16).to_le_bytes();
            s.vbin[w] = pl[0];
            s.vbin[w + 1] = pl[1];
            w += 2;
            let mut j = 0;
            while j < n && w < VBIN_BUF {
                s.vbin[w] = s.prog[j];
                w += 1;
                j += 1;
            }
            s.vbin_len = w as u16;
        }

        let mut whole = |b: &BlobIn| -> u16 {
            if !b.given() {
                return 0;
            }
            match b.whole() {
                Some(n) => n as u16,
                None => {
                    cut = true;
                    0
                }
            }
        };
        s.enc_len = whole(&s.enc_in);
        s.rdec_len = whole(&s.rdec_in);
        s.dec_len = whole(&s.dec_in);
        // Load-time scan of every version's stage programs: unknown opcodes,
        // truncation, builtins not in this build's variant, a program whose
        // literals alone pass STAGE_SCRATCH_CAP (`scan_stage_code`). Refused here,
        // once — never per-record. (`encode`/`decode` are ser/rd byte-VM
        // programs with their own opcode space; they carry no CALL and are
        // validated by their own evaluators' fail-closed paths.)
        // A DECISION stage's body is a decision container, not VM code, so the
        // opcode scan would reject it for a fault it does not have. Each kind
        // is validated by its own scanner; neither is skipped.
        let kinded = s.stage_kinds_len > 0;
        if s.vbin_len > 0 {
            let bad = if kinded {
                scan_kinded_versions(
                    &s.vbin[..s.vbin_len as usize],
                    &s.stage_kinds[..s.stage_kinds_len as usize],
                )
            } else {
                scan_version_table(&s.vbin[..s.vbin_len as usize]).is_err()
            };
            if bad {
                fault = b"[pipeline] FAULT: a stage needs an opcode/builtin not in this build, or builds more strings than STAGE_SCRATCH_CAP on any record";
            }
        }
        if s.param_overflow || cut {
            fault = b"[pipeline] FAULT: a param exceeded its buffer and was truncated";
        }
        // The exchange wiring must be one the roles define: a provider owes
        // grants and refusals on `response_out`, a requester its answers come
        // back on `response_in`, and every mapped field is a data field.
        let m = s.map;
        let mapped_ok = [m.id, m.method, m.target, m.meta, m.status, m.content_type]
            .iter()
            .all(|n| *n == 0 || is_data_field(*n));
        if !mapped_ok {
            fault = b"[pipeline] FAULT: an exchange field map names a reserved field";
        }
        let relay_req = s.req_in_chan >= 0 && s.req_out_chan >= 0;
        if s.req_in_chan >= 0 && s.resp_out_chan < 0 {
            fault = b"[pipeline] FAULT: request_in is wired without response_out";
        }
        if s.req_out_chan >= 0 && s.resp_in_chan < 0 {
            fault = b"[pipeline] FAULT: request_out is wired without response_in";
        }
        if s.answer && (s.resp_out_chan < 0 || (m.id == 0 && s.req_in_chan < 0)) {
            fault = b"[pipeline] FAULT: answer needs response_out and an id field";
        }
        if s.ack && s.answer {
            fault = b"[pipeline] FAULT: ack and answer are exclusive";
        }
        if relay_req && m.id == 0 {
            fault = b"[pipeline] FAULT: a relay needs an id field";
        }
        if s.dec_fixed > 0 && (s.dec_len == 0 || s.dec_fixed as usize > REC_BUF) {
            fault = b"[pipeline] FAULT: decode_len needs decode and fits one record";
        }
        if s.plan.check() == Stamp::Malformed {
            fault = b"[pipeline] FAULT: plan param is not a 32-byte digest";
        }
        s.acct = Accounting::default();
        if !fault.is_empty() {
            s.vbin_len = 0;
            s.faulted = 1;
            dev_log(sys, 1, fault.as_ptr(), fault.len());
        } else if s.vbin_len == 0
            && s.enc_len == 0
            && s.dec_len == 0
            && s.req_in_chan < 0
            && s.req_out_chan < 0
            && !s.answer
        {
            dev_log(sys, 3, b"[pipeline] no program param".as_ptr(), 27);
        } else if s.plan.check() == Stamp::Held {
            let mut line = [0u8; PLAN_LOG_CAP];
            let n = s.plan.log_line(b"[pipeline] init", &mut line);
            dev_log(sys, 3, line.as_ptr(), n);
        } else {
            dev_log(sys, 3, b"[pipeline] init".as_ptr(), 15);
        }
        0
    }
}

#[no_mangle]
#[link_section = ".text.module_step"]
pub extern "C" fn module_step(state: *mut u8) -> StepReturn {
    unsafe {
        let s = &mut *(state as *mut ModuleState);
        let sys = &*s.syscalls;
        // Nothing wired in: no record, request, answer or reload can ever arrive.
        if s.in_chan < 0 && s.req_in_chan < 0 && s.resp_in_chan < 0 && s.ctrl_chan < 0 {
            return StepReturn::Done;
        }
        let mut w = Wake::new(dev_millis(sys));
        // One unit a step. A step that moved one (`moved`) looks for the next in
        // the next pass; one that moved nothing waits for a write to an input or
        // the drain of an output it found full.
        s.moved = false;
        let r = step(s, sys);
        w.again_if(s.moved);
        if let Some(at) = tlm_next_ms(sys, s.tlm_last_ms) {
            w.at(at);
        }
        w.arm(sys);
        // A record an exchange port can never carry: holding it would wait
        // for a drain that cannot help.
        if s.exchange_refused != 0 {
            return StepReturn::error(s.exchange_refused);
        }
        r
    }
}

unsafe fn step(s: &mut ModuleState, sys: &SyscallTable) -> StepReturn {
    // A relay is on its exchanges' answer path too, so a request it cannot
    // pass on is still answered; the provider's answers pass through it.
    let relay_req = s.req_in_chan >= 0 && s.req_out_chan >= 0;
    let requester = s.req_out_chan >= 0 && s.resp_in_chan >= 0 && !relay_req;
    let relay_resp = s.resp_in_chan >= 0 && s.resp_out_chan >= 0 && !requester;
    // An instance with no program is still configured when it plays an exchange
    // role: a requester or a relay with no stages carries records as they
    // are, and so does a provider.
    let unconfigured = s.vbin_len == 0
        && s.enc_len == 0
        && s.dec_len == 0
        && s.req_in_chan < 0
        && s.req_out_chan < 0
        && !s.answer;

    s.mode = if s.faulted != 0 {
        Mode::Faulted.as_u8()
    } else if unconfigured {
        Mode::AwaitingConfig.as_u8()
    } else if !s.pending.is_empty()
        || s.req_box.holding()
        || s.resp_box.holding()
        || (requester && !s.inflight.has_room())
    {
        // A full in-flight window or a held exchange record blocks exactly
        // as a retained output does: backpressure by channel, never by
        // dropping.
        Mode::OutputBlocked.as_u8()
    } else {
        Mode::Ready.as_u8()
    };
    if let Some((midx, t)) = tlm_tick(sys, &mut s.tlm_last_ms) {
        // ids 0..13: the baseline accounting block.
        acct_emit(sys, midx, t, 0, &s.acct);
        // ids 14..: pipeline's own instruments. module_mode, the init/reload
        // fault flag, the two reload-CONTROL counters (control-plane counters,
        // not record dispositions), and version-unavailable (a split of
        // inputs_failed: records that named a version this instance does not
        // hold, refused rather than run under another).
        let b = ACCT_METRIC_COUNT as u16;
        tlm_gauge(sys, midx, t, b, s.mode as u64);
        tlm_gauge(sys, midx, t, b + 1, s.faulted as u64);
        tlm_counter(sys, midx, t, b + 2, s.reloads as u64);
        tlm_counter(sys, midx, t, b + 3, s.rejected as u64);
        tlm_counter(sys, midx, t, b + 4, s.unavailable as u64);
        // work units — VM instructions across every stage executed (incl. routes).
        tlm_counter(sys, midx, t, b + 5, s.acct.work_units);
        // Requester: the in-flight window, and what became of what left it.
        tlm_gauge(sys, midx, t, b + 6, s.inflight.open_count() as u64);
        tlm_counter(sys, midx, t, b + 7, s.refused as u64);
        tlm_counter(sys, midx, t, b + 8, s.answers as u64);
        tlm_counter(sys, midx, t, b + 9, s.answers_failed as u64);
        tlm_counter(sys, midx, t, b + 10, s.replayed as u64);
        tlm_counter(sys, midx, t, b + 11, s.link_downs as u64);
        // Provider: requests answered as a sink, and requests refused.
        tlm_counter(sys, midx, t, b + 12, s.answered as u64);
        tlm_counter(sys, midx, t, b + 13, s.requests_refused as u64);
        tlm_counter(sys, midx, t, b + 14, s.relayed as u64);
        tlm_counter(sys, midx, t, b + 15, s.carry_refused as u64);
        tlm_counter(sys, midx, t, b + 16, s.over_bound as u64);
        tlm_counter(sys, midx, t, b + 17, s.resync_bytes as u64);
    }

    // 0. A held exchange record goes before anything else: every answer,
    //    grant and request is delivered, never dropped, and in order.
    let clear = match s.req_box.flush(sys, s.req_out_chan, &s.req_buf) {
        Ok(true) => s.resp_box.flush(sys, s.resp_out_chan, &s.resp_buf),
        other => other,
    };
    match clear {
        Ok(true) => {}
        Ok(false) => return StepReturn::Continue,
        Err(rc) => return StepReturn::error(rc),
    }

    // 0b. The requester's answers, and the replays a LINK_DOWN owes.
    if requester {
        requester_step(s, sys);
        replay_step(s, sys);
        if s.req_box.holding() {
            return StepReturn::Continue;
        }
    }
    // 0c. Another instance's responses passing through to the requester.
    if relay_resp {
        relay_response(s, sys);
        if s.resp_box.holding() {
            return StepReturn::Continue;
        }
    }

    // 1. Hot reload — TRANSACTIONAL. Apply the control op to the candidate
    //    table, validate it, and copy it over the active table ONLY on success. A
    //    rejected candidate leaves the active generation byte-identical, so it
    //    cannot fault a healthy instance.
    if s.ctrl_chan >= 0 {
        let cp = (sys.channel_poll)(s.ctrl_chan, 0x01);
        if cp > 0 && (cp as u32 & 0x01) != 0 {
            let cn = (sys.channel_read)(s.ctrl_chan, s.ctrl_buf.as_mut_ptr(), s.ctrl_buf.len());
            if cn > 0 {
                s.moved = true;
                let vbin_len = s.vbin_len as usize;
                let active = core::slice::from_raw_parts(s.vbin.as_ptr(), vbin_len);
                let msg = core::slice::from_raw_parts(s.ctrl_buf.as_ptr(), cn as usize);
                // The candidate is lowered and validated with the stage
                // kinds the running table was loaded with, exactly as at
                // init: a decision or map body is neither lowered as
                // expression IR nor scanned as VM code.
                let kinds = &s.stage_kinds[..s.stage_kinds_len as usize];
                let reloaded = pipeline_reload_kinded(
                    active,
                    &mut s.vbin_cand,
                    VBIN_BUF,
                    msg,
                    kinds,
                    |t: &[u8]| {
                        if kinds.is_empty() {
                            scan_version_table(t).is_ok()
                        } else {
                            !scan_kinded_versions(t, kinds)
                        }
                    },
                );
                match reloaded {
                    Ok(nu) => {
                        // Element by element: a slice copy whose lengths
                        // the compiler cannot prove equal carries a panic
                        // path, and a module image links none.
                        for (d, x) in s.vbin.iter_mut().zip(s.vbin_cand.iter()).take(nu) {
                            *d = *x;
                        }
                        s.vbin_len = nu as u16;
                        s.reloads = s.reloads.wrapping_add(1);
                        dev_log(sys, 3, b"[pipeline] reload".as_ptr(), 17);
                    }
                    // Active table untouched — a rejected reload cannot damage it.
                    Err(_) => s.rejected = s.rejected.wrapping_add(1),
                }
            }
        }
    }

    if (s.in_chan < 0 && s.req_in_chan < 0) || s.faulted != 0 || unconfigured {
        return StepReturn::Continue;
    }
    let outch = SysChan::new(sys, s.out_chan);

    // 2. Deliver any retained output before admitting new input. One record
    //    is in flight at a time, so a blocked write can never lose a mid-batch
    //    frame.
    if !s.pending.is_empty() {
        let plen = s.pending.len as u32;
        match s.pending.drain(&outch, &s.out_buf) {
            // The retained frame is this in-flight record's one defined output;
            // its delivery resolves the record.
            Staged::Delivered => {
                s.moved = true;
                s.acct.output_drained(plen);
                record_succeeded(s, sys);
            }
            Staged::Pending => return StepReturn::Continue,
            Staged::Failed(_) => {
                s.moved = true;
                s.pending = Pending { off: 0, len: 0 };
                s.acct.output_failed_pending(plen);
                record_failed(s, sys);
            }
        }
        return StepReturn::Continue;
    }

    // A full in-flight window is backpressure: nothing is admitted until the
    // provider answers, so this module never runs ahead of it.
    if requester && !s.inflight.has_room() {
        return StepReturn::Continue;
    }

    // 3. Admit ONE input unit: a whole collected request (provider), a
    //    request HEAD to rewrite (relay), or a record on `record_in` —
    //    mode (a) no decoder: a whole typed frame, peeked whole; mode (b)
    //    decoder: the next record of a raw byte stream, framed by the
    //    decoder or by `decode_len` (`raw_intake`).
    let frame_ptr: *const u8;
    let frame_bytes: usize;
    if relay_req {
        match relay_intake(s, sys) {
            Some(n) => {
                frame_ptr = s.xframe.as_ptr();
                frame_bytes = n;
            }
            None => return StepReturn::Continue,
        }
    } else if s.req_in_chan >= 0 {
        match provider_intake(s, sys) {
            Some(n) => {
                frame_ptr = s.xframe.as_ptr();
                frame_bytes = n;
            }
            None => return StepReturn::Continue,
        }
    } else if s.dec_len > 0 {
        match raw_intake(s, sys) {
            Some(rl) => {
                frame_ptr = s.dec_out.as_ptr();
                frame_bytes = rl;
            }
            None => return StepReturn::Continue,
        }
    } else {
        let inch = SysChan::new(sys, s.in_chan);
        match admit_frame(&inch, &mut s.in_buf, frame_len) {
            Admit::Complete(nn) => {
                s.moved = true;
                s.acct.admit_input(nn as u64);
                frame_ptr = s.in_buf.as_ptr();
                frame_bytes = nn;
            }
            Admit::Empty | Admit::NeedMore => return StepReturn::Continue,
            Admit::BoundaryLost => {
                // A frame beyond max_record: a complete-but-untrusted unit,
                // observed and rejected; nothing was read (no input bytes).
                let _ = drain_all(&inch, &mut s.in_buf);
                s.acct.reject_input(0);
                s.moved = true;
                return StepReturn::Continue;
            }
            // A channel fault before a frame is framed is a dependency error,
            // not a received record — it enters no input bucket.
            Admit::ChanError(_) => return StepReturn::Continue,
        }
    }
    let frame_in = core::slice::from_raw_parts(frame_ptr, frame_bytes);
    // An answering pipeline's record names the exchange it answers. Should the
    // record fail before its answer is written, that exchange is still
    // owed one, and it is read here, before any stage can lose it.
    if s.answer && s.in_slot < 0 && s.map.id != 0 {
        if let Some(Ok(id)) =
            frame_field_bytes(frame_in, s.map.id).map(<[u8; exchange::ID_LEN]>::try_from)
        {
            s.owed_id = ExchangeId(id);
            s.owed_open = true;
        }
    }

    // 4. Resolve the version for this record and thread it through that version's
    //    stages, or fail it closed (`record_unavailable`).
    // Read the version selector straight from the raw frame — `run_stages`
    // decodes the frame again for stage 0, so a full pre-decode just to find
    // field 255 is duplicate hot-path work.
    let selector = version_selector_from_frame(frame_in);
    let vbin = core::slice::from_raw_parts(s.vbin.as_ptr(), s.vbin_len as usize);
    // No version table is an instance of codecs alone: zero stages, so the record
    // passes through them unchanged. A record that names a version still
    // fails closed, since this instance holds none.
    let prog: Option<&[u8]> = if vbin.is_empty() {
        selector.is_empty().then_some(&[0u8][..])
    } else {
        parse_version_table(vbin)
            .and_then(|t| t.resolve(selector).and_then(|i| t.entry(i).map(|e| e.prog)))
    };

    let out_len = match prog {
        Some(prog) => {
            let ns = stage_count(prog);
            if ns > MAX_INSTANCE_STAGES {
                // Reject an over-cap stage container rather than silently skipping
                // the trailing stages: a valid container that declares more
                // stages than this build runs is an error, not a truncation.
                record_failed(s, sys);
                0
            } else {
                let mut stages = [Stage {
                    code: &[],
                    max_cost: 0,
                    on_failure: None,
                    kind: STAGE_KIND_COMPUTE,
                }; MAX_INSTANCE_STAGES];
                let mut ok = true;
                for (i, st) in stages.iter_mut().enumerate().take(ns) {
                    match stage_at(prog, i) {
                        Some(stage) => *st = stage,
                        None => ok = false,
                    }
                }
                // Kinds are declared alongside the container, not in it,
                // so an absent or short vector leaves stages COMPUTE.
                for (i, st) in stages.iter_mut().enumerate().take(ns) {
                    if i < s.stage_kinds_len as usize {
                        st.kind = s.stage_kinds[i];
                    }
                }
                if !ok {
                    record_failed(s, sys);
                    0
                } else {
                    {
                        let mut spent = 0u64;
                        let r = run_stages_with(
                            &KindedEval,
                            &stages[..ns],
                            frame_in,
                            &mut s.buf_a,
                            &mut s.buf_b,
                            &mut s.out_buf,
                            &mut spent,
                        );
                        s.acct.add_work(spent);
                        r.unwrap_or_else(|e| {
                            if e.over_bound() {
                                s.over_bound = s.over_bound.wrapping_add(1);
                            }
                            record_failed(s, sys);
                            0
                        })
                    }
                }
            }
        }
        None => {
            // Fail closed: a record pinned to a version this instance does not
            // hold is never run under another one. Its exchange, if any, is
            // answered 503 so the requester can ask another instance.
            record_unavailable(s, sys);
            0
        }
    };
    if out_len == 0 {
        return StepReturn::Continue;
    }

    // 5. The record's one defined output, by role: a request on
    //    `request_out`, an answer on `response_out`, or a frame on
    //    `result_out`. Immediate delivery resolves the record now; a
    //    retained output leaves it in flight until it drains.
    // A collected or relayed request whose stages named a status is
    // answered here with it rather than passed on: a stage refuses by
    // saying how.
    if s.req_in_chan >= 0 && !s.answer && names_status(s, out_len) {
        emit_answer(s, sys, out_len, false);
        return StepReturn::Continue;
    }
    if s.req_out_chan >= 0 {
        emit_request(s, sys, out_len, relay_req);
        return StepReturn::Continue;
    }
    if s.answer {
        emit_answer(s, sys, out_len, true);
        return StepReturn::Continue;
    }

    // Optional trailing encoder → a wire payload in `enc_out`, copied into
    // `out_buf` so delivery always retries from one stable buffer.
    let final_len = if s.enc_len > 0 {
        match encode_body(s, out_len) {
            Some(m) => {
                for (d, x) in s.out_buf.iter_mut().zip(s.enc_out.iter()).take(m) {
                    *d = *x;
                }
                m
            }
            None => {
                record_failed(s, sys);
                return StepReturn::Continue;
            }
        }
    } else {
        out_len
    };
    match s.pending.stage(&outch, &s.out_buf, final_len) {
        Staged::Delivered => {
            s.acct.output_delivered_now(final_len as u32);
            record_succeeded(s, sys);
        }
        Staged::Pending => s.acct.output_staged(final_len as u32),
        Staged::Failed(_) => {
            s.pending = Pending { off: 0, len: 0 };
            s.acct.output_failed_now();
            record_failed(s, sys);
        }
    }
    StepReturn::Continue
}

/// The result record in `out_buf` as a request on `request_out`.
///
/// A relay rewrites the HEAD it took — its id from the mapped field, its flags
/// and inline body as they arrived — and the provider answers the original
/// requester. A requester opens an exchange of its own: the record's carry is
/// kept in the in-flight slot (refused when it does not fit), the body is the
/// `encode` program's output or the record frame itself, and the request is
/// kept for a replay.
#[inline(never)]
unsafe fn emit_request(s: &mut ModuleState, sys: &SyscallTable, out_len: usize, relay: bool) {
    let mut fields = [Field {
        number: 0,
        value: Value::Null,
    }; MAX_PIPE_FIELDS];
    let frame = core::slice::from_raw_parts(s.out_buf.as_ptr(), out_len);
    let Ok(nf) = decode_frame(frame, &mut fields) else {
        record_failed(s, sys);
        return;
    };
    let fields = &fields[..nf];
    let map = s.map;
    if relay {
        let Ok(id) = record_id(&map, fields) else {
            record_failed(s, sys);
            return;
        };
        let at = s.relay_body_at as usize;
        let body = core::slice::from_raw_parts(s.xrec.as_ptr().add(at), s.relay_body_len as usize);
        match request_head(
            &map,
            fields,
            id,
            s.relay_flags,
            s.relay_op,
            s.relay_method,
            s.relay_credit,
            body,
            &mut s.req_buf,
        ) {
            Ok(n) => {
                s.relayed = s.relayed.wrapping_add(1);
                s.acct.output_delivered_now(n as u32);
                send_req(s, sys, n);
                record_succeeded(s, sys);
            }
            Err(_) => {
                s.acct.output_failed_now();
                record_failed(s, sys);
            }
        }
        return;
    }
    let carry = frame_field_bytes(frame, CARRY_FIELD as u8).unwrap_or(&[]);
    let Some((slot, id)) = s.inflight.reserve(carry) else {
        s.carry_refused = s.carry_refused.wrapping_add(1);
        record_failed(s, sys);
        return;
    };
    let body: &[u8] = if s.enc_len > 0 {
        match encode_body(s, out_len) {
            Some(m) => core::slice::from_raw_parts(s.enc_out.as_ptr(), m),
            None => {
                s.inflight.cancel(slot);
                record_failed(s, sys);
                return;
            }
        }
    } else {
        // The record without its carry: the carry stays here, beside the
        // open exchange, and comes back on the response record.
        match frame_without(frame, CARRY_FIELD as u8, &mut s.enc_out) {
            Some(m) => core::slice::from_raw_parts(s.enc_out.as_ptr(), m),
            None => {
                s.inflight.cancel(slot);
                record_failed(s, sys);
                return;
            }
        }
    };
    let resp_credit = XBODY as u32;
    let method = s.method;
    let built = request_head(
        &map,
        fields,
        id,
        0,
        s.op,
        method,
        resp_credit,
        body,
        s.inflight.request_buf(slot),
    );
    let n = match built {
        Ok(n) => n,
        Err(_) => {
            s.inflight.cancel(slot);
            s.acct.output_failed_now();
            record_failed(s, sys);
            return;
        }
    };
    // With the link down the request is owed, not sent: a provider drops what
    // arrives before its LINK_UP, and `replay_step` sends it after.
    let held = !s.link_up;
    s.inflight.commit(slot, n, held);
    if held {
        s.acct.output_delivered_now(n as u32);
        record_succeeded(s, sys);
        return;
    }
    let req = s.inflight.request_buf(slot);
    for (d, x) in s.req_buf.iter_mut().zip(req.iter()).take(n) {
        *d = *x;
    }
    s.acct.output_delivered_now(n as u32);
    send_req(s, sys, n);
    record_succeeded(s, sys);
}

/// The result record in `out_buf` as the answer on `response_out`: the
/// exchange its id field names (or the collected request it came from), its
/// status and content type from the mapped fields, its body the `encode`
/// program's output — or, when the record is itself the answer
/// (`record_body`), the record frame; otherwise empty. One HEAD, whole.
#[inline(never)]
unsafe fn emit_answer(s: &mut ModuleState, sys: &SyscallTable, out_len: usize, record_body: bool) {
    let mut fields = [Field {
        number: 0,
        value: Value::Null,
    }; MAX_PIPE_FIELDS];
    let frame = core::slice::from_raw_parts(s.out_buf.as_ptr(), out_len);
    let Ok(nf) = decode_frame(frame, &mut fields) else {
        record_failed(s, sys);
        return;
    };
    let fields = &fields[..nf];
    let map = s.map;
    let id = match record_id(&map, fields) {
        Ok(id) => id,
        Err(_) if s.in_slot >= 0 => s.in_id,
        Err(_) => {
            record_failed(s, sys);
            return;
        }
    };
    let body: &[u8] = if s.enc_len > 0 {
        match encode_body(s, out_len) {
            Some(m) => core::slice::from_raw_parts(s.enc_out.as_ptr(), m),
            None => {
                record_failed(s, sys);
                return;
            }
        }
    } else if record_body {
        frame
    } else {
        &[]
    };
    let ct = core::slice::from_raw_parts(s.content_type.as_ptr(), s.content_type_len as usize);
    match response_head(&map, fields, id, status::OK, ct, body, &mut s.resp_buf) {
        Ok(n) => {
            s.acct.output_delivered_now(n as u32);
            send_resp(s, sys, n);
            s.in_answered = s.in_slot >= 0;
            record_succeeded(s, sys);
        }
        Err(_) => {
            s.acct.output_failed_now();
            record_failed(s, sys);
        }
    }
}

/// The most bytes one step drops resynchronising before it yields: a run of
/// garbage is worked through a bounded slice at a time, never in one step.
const RESYNC_STEP: usize = 64;

/// The next record of the raw byte stream on `record_in`, decoded into
/// `dec_out` as a record frame and admitted; `None` when there is none to
/// process this step.
///
/// Bytes are held in `in_buf` across reads (`in_have`), and the decoder
/// frames records out of what is held (`rd_core::rd_frame`): several
/// records in one read are decoded one per step, in order, before the channel
/// is read again; a record split across reads waits for the rest. Only when
/// the held bytes cannot yield a record is the channel read, once a step.
///
/// What is not a record is accounted, never silently lost:
///   * a fixed-width record (`decode_len`) the program refuses is admitted
///     and failed, and its bytes dropped whole, keeping the next aligned;
///   * a byte no record starts with is dropped and decoding resumes at the
///     next (resync); a run of them, up to the record that ends it, is ONE
///     rejected input, its bytes counted in `resync_bytes`;
///   * held bytes that fill the buffer without completing a record are
///     dropped whole and counted `over_bound`; what follows is resynchronised
///     on in the same run.
#[inline(never)]
unsafe fn raw_intake(s: &mut ModuleState, sys: &SyscallTable) -> Option<usize> {
    let mut read = false;
    let mut dropped = 0usize;
    loop {
        let have = s.in_have as usize;
        let mut b = Builder::new();
        let dec = core::slice::from_raw_parts(s.dec.as_ptr(), s.dec_len as usize);
        let held = core::slice::from_raw_parts(s.in_buf.as_ptr(), have);
        let scr = core::slice::from_raw_parts_mut(s.dec_scratch.as_mut_ptr(), DEC_SCRATCH);
        let framed = rd_frame(
            dec,
            held,
            s.dec_fixed as usize,
            REC_BUF,
            scr,
            &mut b,
            100_000,
        );
        match framed {
            RdFrame::Record(n) => {
                let frame = encode_frame(&b.message(), &mut s.dec_out);
                // Held bytes may hold the next record already.
                s.moved = true;
                take_held(s, n);
                s.hunting = false;
                s.acct.admit_input(n as u64);
                return match frame {
                    Ok(fl) => Some(fl),
                    Err(_) => {
                        record_failed(s, sys);
                        None
                    }
                };
            }
            RdFrame::Malformed(n, e) => {
                if e == EvalError::BuildOverflow {
                    s.over_bound = s.over_bound.wrapping_add(1);
                }
                s.moved = true;
                take_held(s, n);
                if s.dec_fixed > 0 {
                    s.acct.admit_input(n as u64);
                    record_failed(s, sys);
                    return None;
                }
                resync_drop(s, n);
                dropped += n;
                if dropped >= RESYNC_STEP {
                    return None;
                }
            }
            RdFrame::Overflow => {
                s.over_bound = s.over_bound.wrapping_add(1);
                s.moved = true;
                take_held(s, have);
                resync_drop(s, have);
                return None;
            }
            RdFrame::Need => {
                if read || have >= REC_BUF || !readable(sys, s.in_chan) {
                    return None;
                }
                read = true;
                let n =
                    (sys.channel_read)(s.in_chan, s.in_buf.as_mut_ptr().add(have), REC_BUF - have);
                if n <= 0 {
                    return None;
                }
                s.moved = true;
                s.in_have = (have + n as usize) as u16;
            }
        }
    }
}

/// Drop the first `n` held bytes, keeping the rest at the front.
fn take_held(s: &mut ModuleState, n: usize) {
    let have = s.in_have as usize;
    let n = n.min(have);
    s.in_buf.copy_within(n..have, 0);
    s.in_have = (have - n) as u16;
}

/// Account `n` raw bytes dropped resynchronising: the first of a run is a
/// rejected input, the rest of the run only bytes.
fn resync_drop(s: &mut ModuleState, n: usize) {
    if s.hunting {
        s.acct.bytes_in = s.acct.bytes_in.wrapping_add(n as u64);
    } else {
        s.hunting = true;
        s.acct.reject_input(n as u64);
    }
    s.resync_bytes = s.resync_bytes.wrapping_add(n as u32);
}

/// Run the trailing encoder over the record in `out_buf`, leaving the bytes in
/// `enc_out`. `None` when the record does not decode or the encoder fails —
/// refused, never cut short.
#[inline(never)]
unsafe fn encode_body(s: &mut ModuleState, out_len: usize) -> Option<usize> {
    let mut fields = [Field {
        number: 0,
        value: Value::Null,
    }; MAX_PIPE_FIELDS];
    let enc = core::slice::from_raw_parts(s.enc.as_ptr(), s.enc_len as usize);
    let frame = core::slice::from_raw_parts(s.out_buf.as_ptr(), out_len);
    let nf = decode_frame(frame, &mut fields).ok()?;
    let params = [Message {
        fields: &fields[..nf],
    }];
    eval_bytes(enc, &params, &mut s.enc_out, 100_000).ok()
}
