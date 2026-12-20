// No-alloc CEL front end: parse + type-check + checked-IR emission in ONE pass.
//
// This is the CEL compiler, the only implementation: the device CLI, the
// authoring and registry cores and the host test harness all `include!` this
// source. It exploits the fact that the flat checked-IR encoding
// (`lower_core.rs` `ir`) is a POST-ORDER token stream — operands precede
// operators — so a recursive descent over the source can emit IR bytes
// directly as it reduces, carry each subexpression's type in its return value,
// and never allocate. Errors are codes plus spans; a renderer slices names
// from the input buffers.
//
// Grammar and semantics:
//   expr := or ; or := and ('||' and)* ; and := cmp ('&&' cmp)*
//   cmp := add (CMPOP add)? ; add := mul (('+'|'-') mul)*
//   mul := unary (('*'|'/'|'%') unary)* ; unary := '!' unary | '-' INT | primary
//   primary := (INT | STR | 'true' | 'false' | '(' expr ')'
//            | IDENT '(' args ')'                  — `size`, `int`, `string`, `has`
//            | DOTTED ('{' name ':' expr, … '}')?
//            | DOTTED '(' args ')') ('.' IDENT '(' args ')')*
// Comparisons require two operands of a kind — integers, bools, or strings and
// bytes — arithmetic requires int/uint except `+` on two strings
// (concatenation), logical ops and `!` require bool, and a field's value must
// be of the type the field declares (`cty_fits`). A construct used as a field value is packed as a
// nested message frame; a construct anywhere else but the root is refused.
//
// Deliberate bounds (all fail closed): identifiers are ASCII-only, expression
// nesting depth is capped (`CELC_MAX_DEPTH` — a PIC stack cannot recurse
// unboundedly), source, schema and params are each at most `u16::MAX` bytes
// (spans are u16; longer input is `Capacity`), and on inputs with several independent errors the streaming
// pass surfaces a value's inner error before the enclosing field-name check.
//
// The schema/param environment arrives as TEXT (no builder API on device):
//   schema : defs separated by ';'. A message def is `Name{f:ty@N,…}` where
//            ty ∈ int|uint|bool|str|bytes or a (dotted) message name;
//            an enum def is `NAME=INT`. Message names may be dotted.
//   params : `name:Type,…` in declaration order (order IS the runtime index).
// Lookups scan the text on demand — no tables, no interning, no allocation.

/// Nesting-depth cap for expressions and the schema-free recursion below.
pub const CELC_MAX_DEPTH: usize = 16;
/// Maximum `.`-separated segments in one dotted name.
pub const CELC_MAX_SEGS: usize = 8;

/// Which text buffer a span points into.
pub const BUF_SRC: u8 = 0;
pub const BUF_SCHEMA: u8 = 1;
pub const BUF_PARAMS: u8 = 2;

/// Structured, deterministic compile errors. Codes plus SPANS, never strings —
/// a renderer slices names from the referenced buffer. The entry points refuse
/// with a [`CelcFault`], which adds the source byte the refusal points at. `Parse`/`BadSchema` carry the
/// byte offset that stopped the scan.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum CelcErr {
    Empty,
    Parse(u16),
    BadInteger,
    Trailing,
    /// Bare identifier that is neither a parameter nor an enum (src span).
    UnknownName(u16, u16),
    /// Dotted path whose root is not a parameter (src span of the root).
    UnknownParam(u16, u16),
    /// No such field: message-name span (in `buf`) + field span (in src).
    UnknownField {
        buf: u8,
        msg_s: u16,
        msg_e: u16,
        field_s: u16,
        field_e: u16,
    },
    /// Message name that resolves to nothing: span in `buf` (src for a
    /// construct's type name; schema/params for a path's current type).
    UnknownMessageType {
        buf: u8,
        s: u16,
        e: u16,
    },
    /// Selected into a scalar: src span of the path SO FAR + the scalar's CTy
    /// discriminant (for rendering the type name).
    NotAMessage {
        path_s: u16,
        path_e: u16,
        scalar: u8,
    },
    NotBool,
    NotInteger,
    /// A comparison of two kinds of value, or of messages.
    NotComparable,
    /// A field given a value of another type: the field's name (src span), and
    /// the declared and given types' codes ([`cty_scalar_code`]).
    FieldType {
        field_s: u16,
        field_e: u16,
        want: u8,
        got: u8,
    },
    /// A construction that names a field it has already given a value: the
    /// second name's span in src.
    DuplicateField {
        field_s: u16,
        field_e: u16,
    },
    /// The whole source came to another type than it was asked for.
    ResultType {
        want: u8,
        got: u8,
    },
    NestedConstruction,
    Depth,
    Capacity,
    BadSchema(u16),
    /// A call to a name that is not in the pinned builtin table (src span of
    /// the function name).
    UnknownFunction(u16, u16),
    /// A builtin exists but the argument count or types do not match any of
    /// its pinned overloads (src span of the function name).
    BadCallArgs(u16, u16),
    /// `cel.bind` nesting exceeded the VM's local-slot file (`MAX_LOCALS`).
    LocalDepth,
    /// A field numbered in the engine's reserved block (`240..=255`) other
    /// than as that number's fixed type: schema offset of the number.
    ReservedField(u16),
}

/// A compile refusal and WHERE it happened: `at` is the byte of the source the
/// refusal points at — the start of the name it could not resolve (an unknown
/// name, parameter, field, construct type, function, or a call no overload
/// takes), the byte a parse stopped on, or for a refusal with no span of its
/// own (an ill-typed operand, nesting, capacity…) the byte the compiler had
/// reached. Every `celc_compile*` entry point refuses with one, so a renderer
/// can always say where, not just what.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct CelcFault {
    pub err: CelcErr,
    pub at: u16,
}

impl CelcFault {
    /// `err` raised with the compiler `stopped` at this byte of the source.
    fn new(err: CelcErr, stopped: usize) -> Self {
        let at = match err {
            CelcErr::Parse(o) => o,
            CelcErr::UnknownName(s, _)
            | CelcErr::UnknownParam(s, _)
            | CelcErr::UnknownFunction(s, _)
            | CelcErr::BadCallArgs(s, _) => s,
            CelcErr::UnknownField { field_s, .. }
            | CelcErr::FieldType { field_s, .. }
            | CelcErr::DuplicateField { field_s, .. } => field_s,
            CelcErr::UnknownMessageType {
                buf: BUF_SRC, s, ..
            } => s,
            CelcErr::NotAMessage { path_s, .. } => path_s,
            _ => stopped.min(u16::MAX as usize) as u16,
        };
        Self { err, at }
    }
}

/// The first of the field numbers the engines reserve. `253` (the exchange
/// status) is an `int`, `254` (the carry) a message and `255` (the version
/// selector) a string or bytes; `240..=252` are held for meanings to come.
/// A schema may declare a reserved number only as its fixed type — anything
/// else would be read, overwritten or acted on by an engine under a name that
/// says otherwise.
pub const RESERVED_FIELD_MIN: u32 = 240;

fn reserved_use_ok(number: u32, ty: CTy) -> bool {
    match number {
        253 => ty == CTy::Int,
        254 => matches!(ty, CTy::Msg(..)),
        255 => matches!(ty, CTy::Str | CTy::Bytes),
        n => !(RESERVED_FIELD_MIN..=255).contains(&n),
    }
}

/// A subexpression's type. Message identity is a span into the schema (canonical
/// def-site name) or the params text (a message the schema never defines — only
/// an error if it is ever selected into).
#[derive(Clone, Copy, PartialEq, Eq)]
pub enum CTy {
    Int,
    Uint,
    Bool,
    Str,
    Bytes,
    /// (in_params, start, end) — name span in schema (false) or params (true).
    Msg(bool, u16, u16),
}

fn cty_is_int(t: &CTy) -> bool {
    matches!(t, CTy::Int | CTy::Uint)
}

/// The result type of arithmetic on `a` and `b`: integers only.
fn arith_ty(a: &CTy, b: &CTy) -> Result<CTy, CelcErr> {
    if cty_is_int(a) && cty_is_int(b) {
        Ok(CTy::Int)
    } else {
        Err(CelcErr::NotInteger)
    }
}

/// Whether a value of type `got` may stand where `want` is declared. `int` and
/// `uint` are one kind (a frame carries either as the same integer), and every
/// string is its bytes; bytes become a string only through `string()`. A
/// message is its name, `wname` and `gname`.
fn cty_fits(want: &CTy, wname: &[u8], got: &CTy, gname: &[u8]) -> bool {
    match (want, got) {
        (CTy::Msg(..), CTy::Msg(..)) => wname == gname,
        (CTy::Bytes, CTy::Str) => true,
        (a, b) => a == b || cty_is_int(a) && cty_is_int(b),
    }
}

/// Whether `a` and `b` compare: two integers, two bools, or two strings or bytes.
fn cty_compare(a: &CTy, b: &CTy) -> bool {
    cty_is_int(a) && cty_is_int(b)
        || cty_stringish(a) && cty_stringish(b)
        || *a == CTy::Bool && *b == CTy::Bool
}

/// The code [`Want::Key`] carries in a [`CelcErr::ResultType`].
pub const WANT_KEY: u8 = 6;

/// What a source must come to.
#[derive(Clone, Copy)]
pub enum Want<'t> {
    Any,
    /// A value of the type so named in the schema or params text.
    Type(&'t [u8]),
    /// Something to group by: an integer, a string or bytes.
    Key,
}

/// Discriminant for a scalar `CTy` (carried in the type errors for rendering).
pub fn cty_scalar_code(t: &CTy) -> u8 {
    match t {
        CTy::Int => 0,
        CTy::Uint => 1,
        CTy::Bool => 2,
        CTy::Str => 3,
        CTy::Bytes => 4,
        CTy::Msg(..) => 5,
    }
}

/// Compile `src` against the textual environment into flat checked IR written to
/// `out`. Returns `(len, result_type)`. NO `RET` terminator is appended — see
/// [`celc_compile_auto`] for the scalar-terminator convention.
pub fn celc_compile_ty(
    schema: &[u8],
    params: &[u8],
    src: &[u8],
    out: &mut [u8],
) -> Result<(usize, CTy), CelcFault> {
    celc_compile_scoped(schema, params, src, out, false)
}

/// [`celc_compile_ty`] with the first parameter as the IMPLICIT RECEIVER: a
/// name that is not a `cel.bind` local or a parameter resolves as a field of
/// parameter 0, so `size > 4096` means `it.size > 4096` when `params` is
/// `it:File`. Explicit names still win — a local or a parameter is never
/// shadowed by a field — and enum constants resolve after fields. The IR is
/// the same `PATH` a spelled-out path compiles to; only name resolution
/// differs, so an implicit program lowers, costs and runs exactly like its
/// explicit spelling.
pub fn celc_compile_implicit(
    schema: &[u8],
    params: &[u8],
    src: &[u8],
    out: &mut [u8],
) -> Result<(usize, CTy), CelcFault> {
    celc_compile_scoped(schema, params, src, out, true)
}

fn celc_compile_scoped(
    schema: &[u8],
    params: &[u8],
    src: &[u8],
    out: &mut [u8],
    receiver: bool,
) -> Result<(usize, CTy), CelcFault> {
    // Every span is a u16; a longer buffer would wrap one and slice backwards.
    let max = u16::MAX as usize;
    if src.len() > max || schema.len() > max || params.len() > max {
        return Err(CelcFault::new(CelcErr::Capacity, 0));
    }
    let mut p = Celc {
        schema,
        params,
        src,
        pos: 0,
        out,
        w: 0,
        depth: 0,
        locals: [None; CELC_MAX_LOCALS],
        nlocals: 0,
        in_field: 0,
        bare_path: false,
        receiver,
    };
    p.skip_ws();
    if p.pos >= p.src.len() {
        return Err(CelcFault::new(CelcErr::Empty, 0));
    }
    let ty = match p.expr() {
        Ok((ty, _)) => ty,
        Err(e) => return Err(CelcFault::new(e, p.pos)),
    };
    p.skip_ws();
    if p.pos != p.src.len() {
        return Err(CelcFault::new(CelcErr::Trailing, p.pos));
    }
    Ok((p.w, ty))
}

/// [`celc_compile_ty`] reduced to `(len, is_message_result)`.
pub fn celc_compile(
    schema: &[u8],
    params: &[u8],
    src: &[u8],
    out: &mut [u8],
) -> Result<(usize, bool), CelcFault> {
    let (n, ty) = celc_compile_ty(schema, params, src, out)?;
    Ok((n, matches!(ty, CTy::Msg(..))))
}

/// [`celc_compile`] plus the scalar-terminator convention: a non-message
/// result gets the `ir::RET` terminator appended.
pub fn celc_compile_auto(
    schema: &[u8],
    params: &[u8],
    src: &[u8],
    out: &mut [u8],
) -> Result<usize, CelcFault> {
    let (mut n, is_msg) = celc_compile(schema, params, src, out)?;
    if !is_msg {
        if n >= out.len() {
            return Err(CelcFault::new(CelcErr::Capacity, src.len()));
        }
        out[n] = ir::RET;
        n += 1;
    }
    Ok(n)
}

/// [`celc_compile_auto`] for a source that must come to `want`, refused
/// otherwise. Returns the length and the type it came to.
pub fn celc_compile_as(
    schema: &[u8],
    params: &[u8],
    src: &[u8],
    want: Want,
    out: &mut [u8],
) -> Result<(usize, CTy), CelcFault> {
    let (mut n, ty) = celc_compile_ty(schema, params, src, out)?;
    let refused = match want {
        Want::Any => None,
        Want::Type(name) => {
            let w = cty_named(name);
            (!cty_fits(&w, name, &ty, cty_name(schema, params, &ty))).then(|| cty_scalar_code(&w))
        }
        Want::Key => (!cty_is_int(&ty) && !cty_stringish(&ty)).then_some(WANT_KEY),
    };
    if let Some(want) = refused {
        let got = cty_scalar_code(&ty);
        return Err(CelcFault::new(CelcErr::ResultType { want, got }, 0));
    }
    if !matches!(ty, CTy::Msg(..)) {
        let end = CelcFault::new(CelcErr::Capacity, src.len());
        *out.get_mut(n).ok_or(end)? = ir::RET;
        n += 1;
    }
    Ok((n, ty))
}

/// The type the schema text calls `name`; a message's span is the name itself.
fn cty_named(name: &[u8]) -> CTy {
    resolve_schema_type(name, 0, name.len())
}

/// The message name `ty` refers to, or empty for a scalar.
fn cty_name<'t>(schema: &'t [u8], params: &'t [u8], ty: &CTy) -> &'t [u8] {
    match *ty {
        CTy::Msg(in_params, s, e) => {
            let buf = if in_params { params } else { schema };
            buf.get(s as usize..e as usize).unwrap_or(&[])
        }
        _ => &[],
    }
}

/// One dotted-name segment: a span into the source.
#[derive(Clone, Copy)]
struct Seg {
    s: u16,
    e: u16,
}

/// One live `cel.bind` binding: the bound name's src span, its VM local slot,
/// and the init expression's type.
#[derive(Clone, Copy)]
struct Binding {
    name: Seg,
    slot: u8,
    ty: CTy,
}

/// Local-slot budget mirrored from the VM (`vm_core::MAX_LOCALS`).
const CELC_MAX_LOCALS: usize = 8;

struct Celc<'a> {
    schema: &'a [u8],
    params: &'a [u8],
    src: &'a [u8],
    pos: usize,
    out: &'a mut [u8],
    w: usize,
    depth: usize,
    /// Live `cel.bind` bindings, innermost last (shadowing = last match wins).
    locals: [Option<Binding>; CELC_MAX_LOCALS],
    nlocals: usize,
    /// Parameter 0 is the implicit receiver ([`celc_compile_implicit`]).
    receiver: bool,
    /// Non-zero while compiling a construction's FIELD VALUE: a construction
    /// met there is a nested message, packed into its frame, not built.
    in_field: usize,
    /// Set while compiling `has()`'s argument, which asks whether the field is
    /// there, so a bool field is left as the path to it.
    bare_path: bool,
}

impl Celc<'_> {
    // ---- emission -------------------------------------------------------

    fn put(&mut self, b: &[u8]) -> Result<(), CelcErr> {
        if self.w + b.len() > self.out.len() {
            return Err(CelcErr::Capacity);
        }
        self.out[self.w..self.w + b.len()].copy_from_slice(b);
        self.w += b.len();
        Ok(())
    }
    fn put1(&mut self, b: u8) -> Result<(), CelcErr> {
        self.put(&[b])
    }

    // ---- source scanning ------------------------------------------------

    fn skip_ws(&mut self) {
        while self.pos < self.src.len() && self.src[self.pos].is_ascii_whitespace() {
            self.pos += 1;
        }
    }
    fn peek(&mut self) -> Option<u8> {
        self.skip_ws();
        self.src.get(self.pos).copied()
    }
    /// Consume `lit` (post-whitespace) if present.
    fn eat(&mut self, lit: &[u8]) -> bool {
        self.skip_ws();
        if self.src[self.pos..].starts_with(lit) {
            self.pos += lit.len();
            true
        } else {
            false
        }
    }
    fn err_here(&self) -> CelcErr {
        CelcErr::Parse(self.pos as u16)
    }

    fn ident(&mut self) -> Option<Seg> {
        self.skip_ws();
        let s = self.pos;
        let first = *self.src.get(self.pos)?;
        if !(first.is_ascii_alphabetic() || first == b'_') {
            return None;
        }
        while self
            .src
            .get(self.pos)
            .is_some_and(|c| c.is_ascii_alphanumeric() || *c == b'_')
        {
            self.pos += 1;
        }
        Some(Seg {
            s: s as u16,
            e: self.pos as u16,
        })
    }

    /// An integer literal (overflow is `BadInteger`). `neg` folds the unary-minus literal case. A fractional
    /// literal (`1.5`) is a parse error: there are no non-integer numbers.
    fn num_lit(&mut self, neg: bool) -> Result<(CTy, bool), CelcErr> {
        self.skip_ws();
        let start = self.pos;
        let mut end = start;
        while self.src.get(end).is_some_and(u8::is_ascii_digit) {
            end += 1;
        }
        if self.src.get(end) == Some(&b'.') && self.src.get(end + 1).is_some_and(u8::is_ascii_digit)
        {
            return Err(CelcErr::Parse(start as u16));
        }
        let v = self.int_lit(neg)?;
        self.put1(ir::INT)?;
        self.put(&v.to_le_bytes())?;
        Ok((CTy::Int, false))
    }

    fn int_lit(&mut self, neg: bool) -> Result<i64, CelcErr> {
        self.skip_ws();
        if !self.src.get(self.pos).is_some_and(u8::is_ascii_digit) {
            return Err(self.err_here());
        }
        let mut v: i64 = 0;
        while let Some(c) = self.src.get(self.pos).filter(|c| c.is_ascii_digit()) {
            v = v
                .checked_mul(10)
                .and_then(|v| v.checked_add((c - b'0') as i64))
                .ok_or(CelcErr::BadInteger)?;
            self.pos += 1;
        }
        Ok(if neg { -v } else { v })
    }

    // ---- expression grammar (each level emits post-order + returns type) --
    // The bool in the return is "the root of this subexpression is a message
    // construction" — parens are transparent to it.

    fn expr(&mut self) -> Result<(CTy, bool), CelcErr> {
        if self.depth >= CELC_MAX_DEPTH {
            return Err(CelcErr::Depth);
        }
        self.depth += 1;
        let r = self.or_level();
        self.depth -= 1;
        r
    }

    fn or_level(&mut self) -> Result<(CTy, bool), CelcErr> {
        let (mut lt, mut root) = self.and_level()?;
        while self.eat(b"||") {
            let (rt, _) = self.and_level()?;
            if lt != CTy::Bool || rt != CTy::Bool {
                return Err(CelcErr::NotBool);
            }
            self.put1(ir::OR)?;
            lt = CTy::Bool;
            root = false;
        }
        Ok((lt, root))
    }

    fn and_level(&mut self) -> Result<(CTy, bool), CelcErr> {
        let (mut lt, mut root) = self.cmp_level()?;
        loop {
            // Careful: `&&` only — a single `&` is a parse error, and `&&` must
            // not be consumed as two failed singles.
            self.skip_ws();
            if !self.src[self.pos..].starts_with(b"&&") {
                break;
            }
            self.pos += 2;
            let (rt, _) = self.cmp_level()?;
            if lt != CTy::Bool || rt != CTy::Bool {
                return Err(CelcErr::NotBool);
            }
            self.put1(ir::AND)?;
            lt = CTy::Bool;
            root = false;
        }
        Ok((lt, root))
    }

    fn cmp_level(&mut self) -> Result<(CTy, bool), CelcErr> {
        let (lt, root) = self.add_level()?;
        self.skip_ws();
        let rest = &self.src[self.pos..];
        // Two-char forms first; lone `=` is a parse error. A
        // `!` here would be `!=` only — bare `!` cannot follow an operand.
        let (tag, len) = if rest.starts_with(b">=") {
            (ir::CMP_GE, 2)
        } else if rest.starts_with(b"<=") {
            (ir::CMP_LE, 2)
        } else if rest.starts_with(b"==") {
            (ir::CMP_EQ, 2)
        } else if rest.starts_with(b"!=") {
            (ir::CMP_NE, 2)
        } else if rest.starts_with(b"=") {
            return Err(self.err_here());
        } else if rest.starts_with(b">") {
            (ir::CMP_GT, 1)
        } else if rest.starts_with(b"<") {
            (ir::CMP_LT, 1)
        } else {
            return Ok((lt, root));
        };
        self.pos += len;
        let (rt, rroot) = self.add_level()?;
        // A construction is no operand: it ends the program with its message,
        // so nothing after it would run.
        if root || rroot {
            return Err(CelcErr::NestedConstruction);
        }
        if !cty_compare(&lt, &rt) {
            return Err(CelcErr::NotComparable);
        }
        self.put1(tag)?;
        Ok((CTy::Bool, false))
    }

    fn add_level(&mut self) -> Result<(CTy, bool), CelcErr> {
        let (mut lt, mut root) = self.mul_level()?;
        loop {
            self.skip_ws();
            let tag = match self.src.get(self.pos) {
                Some(b'+') => ir::ADD,
                Some(b'-') => ir::SUB,
                _ => break,
            };
            self.pos += 1;
            let (rt, _) = self.mul_level()?;
            // CEL's string `+`: concatenation, as a builtin into scratch (the
            // VM's ADD is integer arithmetic).
            if tag == ir::ADD && cty_stringish(&lt) && cty_stringish(&rt) {
                self.put1(ir::CALL)?;
                self.put(&builtin::CONCAT.to_le_bytes())?;
                lt = CTy::Str;
                root = false;
                continue;
            }
            lt = arith_ty(&lt, &rt)?;
            self.put1(tag)?;
            root = false;
        }
        Ok((lt, root))
    }

    fn mul_level(&mut self) -> Result<(CTy, bool), CelcErr> {
        let (mut lt, mut root) = self.unary()?;
        loop {
            let tag = if self.eat(b"*") {
                ir::MUL
            } else if self.eat(b"/") {
                ir::DIV
            } else if self.eat(b"%") {
                ir::REM
            } else {
                break;
            };
            let (rt, _) = self.unary()?;
            lt = arith_ty(&lt, &rt)?;
            self.put1(tag)?;
            root = false;
        }
        Ok((lt, root))
    }

    fn unary(&mut self) -> Result<(CTy, bool), CelcErr> {
        if self.depth >= CELC_MAX_DEPTH {
            return Err(CelcErr::Depth);
        }
        self.skip_ws();
        match self.src.get(self.pos) {
            Some(b'!') if self.src.get(self.pos + 1) != Some(&b'=') => {
                self.pos += 1;
                self.depth += 1;
                let r = self.unary();
                self.depth -= 1;
                let (t, _) = r?;
                if t != CTy::Bool {
                    return Err(CelcErr::NotBool);
                }
                self.put1(ir::NOT)?;
                Ok((CTy::Bool, false))
            }
            Some(b'-') => {
                // A negative number LITERAL only: unary minus takes no
                // other operand.
                self.pos += 1;
                self.num_lit(true)
            }
            _ => self.primary(),
        }
    }

    fn primary(&mut self) -> Result<(CTy, bool), CelcErr> {
        let (ty, root) = match self.peek().ok_or(CelcErr::Parse(self.pos as u16))? {
            b'0'..=b'9' => self.num_lit(false),
            b'"' => self.str_lit(),
            b'(' => {
                self.pos += 1;
                let (t, root) = self.expr()?;
                if !self.eat(b")") {
                    return Err(self.err_here());
                }
                // Parens are transparent, including for the construct-root flag.
                Ok((t, root))
            }
            c if c.is_ascii_alphabetic() || c == b'_' => self.dotted_or_construct(),
            _ => Err(self.err_here()),
        }?;
        // Postfix method calls on any completed primary: `"a b".size()`,
        // `(x.name).trim().reverse()`. Dotted paths never leave a trailing
        // `.` behind (their own loop consumes `.ident(` as a method), so
        // this only fires on literal/paren/call receivers.
        self.postfix_chain(ty, root)
    }

    /// Zero or more `.method(args)` postfix calls on an already-emitted value.
    /// A `.ident` NOT followed by `(` is a parse error here — outside a field
    /// path, a bare selection has no meaning in this subset.
    fn postfix_chain(&mut self, mut ty: CTy, mut root: bool) -> Result<(CTy, bool), CelcErr> {
        loop {
            self.skip_ws();
            if self.src.get(self.pos) != Some(&b'.') {
                return Ok((ty, root));
            }
            self.pos += 1;
            let name = self.ident().ok_or(CelcErr::Parse(self.pos as u16))?;
            self.skip_ws();
            if self.src.get(self.pos) != Some(&b'(') {
                return Err(self.err_here());
            }
            self.pos += 1;
            let rty = self.call_and_emit(NS_METHOD, name, Some(ty))?;
            ty = rty;
            root = false;
        }
    }

    /// String literal with the escape set `\n` `\r` `\t`; anything else
    /// escaped maps to itself. Emits `STR [len:u16][bytes]`.
    fn str_lit(&mut self) -> Result<(CTy, bool), CelcErr> {
        self.pos += 1; // opening quote
        self.put1(ir::STR)?;
        let len_at = self.w;
        self.put(&[0, 0])?; // length backfilled below
        loop {
            let c = *self
                .src
                .get(self.pos)
                .ok_or(CelcErr::Parse(self.pos as u16))?;
            self.pos += 1;
            match c {
                b'"' => break,
                b'\\' => {
                    let esc = *self
                        .src
                        .get(self.pos)
                        .ok_or(CelcErr::Parse(self.pos as u16))?;
                    self.pos += 1;
                    self.put1(match esc {
                        b'n' => b'\n',
                        b'r' => b'\r',
                        b't' => b'\t',
                        other => other,
                    })?;
                }
                other => self.put1(other)?,
            }
        }
        let n = self.w - len_at - 2;
        let nb = (n as u16).to_le_bytes();
        self.out[len_at] = nb[0];
        self.out[len_at + 1] = nb[1];
        Ok((CTy::Str, false))
    }

    /// `has(<param>.<field>…)` — CEL's presence macro. The argument must be a
    /// field SELECTION (exactly one `PATH` token), as in CEL: presence is a
    /// question about a field, not about a computed value. Compiles to the
    /// path and one `HAS`, which is never an error: it is how a predicate asks
    /// about absence instead of being made unknown by it.
    fn has_macro(&mut self, name: Seg) -> Result<(CTy, bool), CelcErr> {
        let mark = self.w;
        self.depth += 1;
        self.bare_path = true;
        let r = self.expr();
        self.bare_path = false;
        self.depth -= 1;
        r?;
        let emitted = &self.out[mark..self.w];
        let is_path = emitted.len() >= 3
            && emitted[0] == ir::PATH
            && emitted.len() == 3 + 4 * emitted[2] as usize
            && emitted[2] > 0;
        if !is_path {
            return Err(CelcErr::BadCallArgs(name.s, name.e));
        }
        if !self.eat(b")") {
            return Err(self.err_here());
        }
        self.put1(ir::HAS)?;
        Ok((CTy::Bool, false))
    }

    fn dotted_or_construct(&mut self) -> Result<(CTy, bool), CelcErr> {
        let mut segs = [Seg { s: 0, e: 0 }; CELC_MAX_SEGS];
        let first = self.ident().ok_or(CelcErr::Parse(self.pos as u16))?;

        // Global function form: `ident(` — `size(x)`, `int(x)`, `string(x)`, and CEL's `has(m.f)`.
        self.skip_ws();
        if self.src.get(self.pos) == Some(&b'(') {
            self.pos += 1;
            if self.seg_bytes(first) == b"has" {
                return self.has_macro(first);
            }
            let rty = self.call_and_emit(NS_GLOBAL, first, None)?;
            return Ok((rty, false));
        }

        segs[0] = first;
        let mut nsegs = 1usize;
        while self.eat(b".") {
            let seg = self.ident().ok_or(CelcErr::Parse(self.pos as u16))?;
            // `.ident(` terminates the path: `seg` is a call, not a field.
            self.skip_ws();
            if self.src.get(self.pos) == Some(&b'(') {
                self.pos += 1;
                // Namespace calls hang off a single reserved root segment;
                // reserved before parameter lookup, so `math`/`base64`/`cel`
                // are not usable as parameter names in call position.
                if nsegs == 1 {
                    match self.seg_bytes(segs[0]) {
                        b"math" => {
                            let rty = self.call_and_emit(NS_MATH, seg, None)?;
                            return Ok((rty, false));
                        }
                        b"base64" => {
                            let rty = self.call_and_emit(NS_B64, seg, None)?;
                            return Ok((rty, false));
                        }
                        b"cel" => return self.cel_macro(seg),
                        _ => {}
                    }
                }
                // Method call: emit the receiver path, then the call.
                let (recv_ty, _) = self.emit_name(&segs[..nsegs])?;
                let rty = self.call_and_emit(NS_METHOD, seg, Some(recv_ty))?;
                return Ok((rty, false));
            }
            if nsegs >= CELC_MAX_SEGS {
                return Err(CelcErr::Capacity);
            }
            segs[nsegs] = seg;
            nsegs += 1;
        }

        if self.eat(b"{") {
            return self.construct(&segs[..nsegs]);
        }

        self.emit_name(&segs[..nsegs])
    }

    /// Emit a bare identifier (keyword literal, `cel.bind` local, parameter,
    /// enum constant) or a field path — the non-call tail of
    /// [`dotted_or_construct`], factored so method receivers reuse it.
    fn emit_name(&mut self, segs: &[Seg]) -> Result<(CTy, bool), CelcErr> {
        let nsegs = segs.len();

        // Keyword literals.
        if nsegs == 1 {
            let is_true = self.seg_bytes(segs[0]) == b"true";
            if is_true || self.seg_bytes(segs[0]) == b"false" {
                self.put1(ir::BOOL)?;
                self.put1(u8::from(is_true))?;
                return Ok((CTy::Bool, false));
            }
        }

        // Bare identifier: `cel.bind` local (innermost first — shadowing),
        // then parameter, then enum constant.
        if nsegs == 1 {
            let name = segs[0];
            let nb = self.seg_bytes(name);
            let mut i = self.nlocals;
            while i > 0 {
                i -= 1;
                if let Some(b) = self.locals[i] {
                    if self.seg_bytes(b.name) == nb {
                        self.put1(ir::LOAD_LOCAL)?;
                        self.put1(b.slot)?;
                        return Ok((b.ty, false));
                    }
                }
            }
            if let Some((idx, ty)) = self.lookup_param(name) {
                self.put1(ir::LOADPARAM)?;
                self.put1(idx)?;
                return Ok((ty?, false));
            }
            if let Some(found) = self.receiver_path(segs)? {
                return Ok(found);
            }
            if let Some(v) = self.lookup_enum(name) {
                self.put1(ir::INT)?;
                self.put(&v.to_le_bytes())?;
                return Ok((CTy::Int, false));
            }
            return Err(CelcErr::UnknownName(name.s, name.e));
        }

        // Field path: root must be a message-typed parameter — or, with an
        // implicit receiver, a field of parameter 0.
        let Some((idx, ty)) = self.lookup_param(segs[0]) else {
            if let Some(found) = self.receiver_path(segs)? {
                return Ok(found);
            }
            return Err(CelcErr::UnknownParam(segs[0].s, segs[0].e));
        };
        self.emit_path(idx, ty?, segs[0].s, segs[0].e, &segs[1..])
    }

    /// Resolve `segs` as a path under the implicit receiver. `None` when there
    /// is no receiver or its message has no field named `segs[0]`, so the
    /// caller falls through to its own resolution and error.
    fn receiver_path(&mut self, segs: &[Seg]) -> Result<Option<(CTy, bool)>, CelcErr> {
        if !self.receiver {
            return Ok(None);
        }
        let Some(rty) = self.param_type_at(0) else {
            return Ok(None);
        };
        let CTy::Msg(in_params, ms, me) = rty else {
            return Ok(None);
        };
        let mname_buf = if in_params { self.params } else { self.schema };
        let Some(body) = find_message(self.schema, &mname_buf[ms as usize..me as usize]) else {
            return Ok(None);
        };
        match find_field(self.schema, body, self.seg_bytes(segs[0])) {
            Ok(Some(_)) => {}
            Ok(None) => return Ok(None),
            Err(e) => return Err(e),
        }
        // The receiver has no source span; errors inside the path render from
        // the first field, which is what the author wrote.
        self.emit_path(0, rty, segs[0].s, segs[0].s, segs).map(Some)
    }

    /// The declared type of the parameter at `index`, or `None` past the end.
    fn param_type_at(&self, index: u8) -> Option<CTy> {
        let mut pos = 0usize;
        let mut idx = 0u8;
        loop {
            skip_ws_at(self.params, &mut pos);
            scan_ident(self.params, &mut pos)?;
            skip_ws_at(self.params, &mut pos);
            if self.params.get(pos) != Some(&b':') {
                return None;
            }
            pos += 1;
            skip_ws_at(self.params, &mut pos);
            let ts = pos;
            let te = scan_dotted(self.params, &mut pos)?;
            if idx == index {
                return Some(self.resolve_type_name(true, ts as u16, te as u16));
            }
            skip_ws_at(self.params, &mut pos);
            if self.params.get(pos) != Some(&b',') {
                return None;
            }
            pos += 1;
            idx = idx.checked_add(1)?;
        }
    }

    /// Walk `tail` field-by-field from parameter `idx` of type `root` and emit
    /// one `PATH`. `path_s..path_e` is the source span of the path so far.
    fn emit_path(
        &mut self,
        idx: u8,
        root: CTy,
        path_s: u16,
        mut path_e: u16,
        tail: &[Seg],
    ) -> Result<(CTy, bool), CelcErr> {
        if tail.len() > CELC_MAX_SEGS {
            return Err(CelcErr::Capacity);
        }
        let mut current = root;
        let mut numbers = [0u32; CELC_MAX_SEGS];
        for (i, seg) in tail.iter().enumerate() {
            let CTy::Msg(in_params, ms, me) = current else {
                return Err(CelcErr::NotAMessage {
                    path_s,
                    path_e,
                    scalar: cty_scalar_code(&current),
                });
            };
            let mbuf = if in_params { BUF_PARAMS } else { BUF_SCHEMA };
            let mname_buf = if in_params { self.params } else { self.schema };
            let body = find_message(self.schema, &mname_buf[ms as usize..me as usize]).ok_or(
                CelcErr::UnknownMessageType {
                    buf: mbuf,
                    s: ms,
                    e: me,
                },
            )?;
            let (number, fty) = find_field(self.schema, body, self.seg_bytes(*seg))?.ok_or(
                CelcErr::UnknownField {
                    buf: mbuf,
                    msg_s: ms,
                    msg_e: me,
                    field_s: seg.s,
                    field_e: seg.e,
                },
            )?;
            numbers[i] = number;
            current = fty;
            path_e = seg.e;
        }
        if tail.is_empty() {
            self.put1(ir::LOADPARAM)?;
            self.put1(idx)?;
            return Ok((current, false));
        }
        self.put1(ir::PATH)?;
        self.put1(idx)?;
        self.put1(tail.len() as u8)?;
        for n in &numbers[..tail.len()] {
            self.put(&n.to_le_bytes())?;
        }
        // A frame carries a bool as an integer, 0 or 1; read, it is the bool it
        // says. One that is absent stays absent.
        if current == CTy::Bool && !self.bare_path {
            self.put1(ir::INT)?;
            self.put(&0i64.to_le_bytes())?;
            self.put1(ir::CMP_NE)?;
        }
        Ok((current, false))
    }

    // ---- builtin calls (the pinned CEL extension surface) ----------------

    /// Parse `args…)` (the `(` is already consumed), resolve the overload
    /// against the pinned table, emit `CALL`, and return the result type.
    /// Argument expressions are emitted in order — post-order stack layout,
    /// receiver (if any) already emitted deepest.
    fn call_and_emit(&mut self, ns: u8, name: Seg, recv: Option<CTy>) -> Result<CTy, CelcErr> {
        // No pinned overload takes more than two arguments (a method's
        // receiver is not counted); a third slot lets an extra argument reach
        // `resolve_builtin` and be reported as `BadCallArgs`.
        let mut args = [CTy::Int; 3];
        let mut nargs = 0usize;
        self.skip_ws();
        if self.src.get(self.pos) == Some(&b')') {
            self.pos += 1;
        } else {
            loop {
                let (aty, aroot) = self.expr()?;
                if aroot {
                    return Err(CelcErr::NestedConstruction);
                }
                if nargs >= args.len() {
                    return Err(CelcErr::BadCallArgs(name.s, name.e));
                }
                args[nargs] = aty;
                nargs += 1;
                if self.eat(b",") {
                    continue;
                }
                if !self.eat(b")") {
                    return Err(self.err_here());
                }
                break;
            }
        }
        let (id, rty) = resolve_builtin(ns, self.seg_bytes(name), recv.as_ref(), &args[..nargs])
            .map_err(|bad_args| {
                if bad_args {
                    CelcErr::BadCallArgs(name.s, name.e)
                } else {
                    CelcErr::UnknownFunction(name.s, name.e)
                }
            })?;
        self.put1(ir::CALL)?;
        self.put(&id.to_le_bytes())?;
        Ok(rty)
    }

    /// `cel.<name>(…)` macros — only `cel.bind(x, init, result)`,
    /// which stores `init` in a VM local and makes `x` name it inside
    /// `result`. Purely compiler machinery plus two opcodes; the binding is
    /// lexically scoped and shadowing is innermost-wins.
    fn cel_macro(&mut self, name: Seg) -> Result<(CTy, bool), CelcErr> {
        if self.seg_bytes(name) != b"bind" {
            return Err(CelcErr::UnknownFunction(name.s, name.e));
        }
        let var = self.ident().ok_or(CelcErr::Parse(self.pos as u16))?;
        if !self.eat(b",") {
            return Err(self.err_here());
        }
        let (ity, iroot) = self.expr()?;
        if iroot {
            return Err(CelcErr::NestedConstruction);
        }
        if self.nlocals >= CELC_MAX_LOCALS {
            return Err(CelcErr::LocalDepth);
        }
        let slot = self.nlocals as u8;
        self.put1(ir::STORE_LOCAL)?;
        self.put1(slot)?;
        self.locals[self.nlocals] = Some(Binding {
            name: var,
            slot,
            ty: ity,
        });
        self.nlocals += 1;
        if !self.eat(b",") {
            return Err(self.err_here());
        }
        let r = self.expr();
        // Unwind the binding on every path so an error inside `result`
        // cannot leak the local into a sibling expression.
        self.nlocals -= 1;
        self.locals[self.nlocals] = None;
        let (rty, rroot) = r?;
        if rroot {
            return Err(CelcErr::NestedConstruction);
        }
        if !self.eat(b")") {
            return Err(self.err_here());
        }
        Ok((rty, false))
    }

    fn construct(&mut self, type_segs: &[Seg]) -> Result<(CTy, bool), CelcErr> {
        // The message must exist before any field is examined.
        let src_span = (type_segs[0].s, type_segs[type_segs.len() - 1].e);
        let not_found = CelcErr::UnknownMessageType {
            buf: BUF_SRC,
            s: src_span.0,
            e: src_span.1,
        };
        let name_span = self.find_message_by_segs(type_segs).ok_or(not_found)?;
        let body = find_message(
            self.schema,
            &self.schema[name_span.0 as usize..name_span.1 as usize],
        )
        .ok_or(not_found)?;

        // A construction that is itself a field's value is a NESTED message:
        // its values stay on the stack and one PACK makes them its frame (the
        // form a nested message takes across a frame boundary). Only the
        // outermost construction builds the result.
        let nested = self.in_field > 0;
        let mut nums = [0u8; 32];
        let mut n = 0usize;
        // The field numbers given so far: a record reads the first occurrence
        // of a number, so a second value for one would be silently lost.
        let mut given = [0u8; 32];
        if !self.eat(b"}") {
            loop {
                let fname = self.ident().ok_or(CelcErr::Parse(self.pos as u16))?;
                if !self.eat(b":") {
                    return Err(self.err_here());
                }
                self.in_field += 1;
                let r = self.expr();
                self.in_field -= 1;
                // A construction here is nested (packed, root flag clear),
                // so the value is never a construction root.
                let (vty, _) = r?;
                let (number, fty) = find_field(self.schema, body, self.seg_bytes(fname))?.ok_or(
                    CelcErr::UnknownField {
                        buf: BUF_SCHEMA,
                        msg_s: name_span.0,
                        msg_e: name_span.1,
                        field_s: fname.s,
                        field_e: fname.e,
                    },
                )?;
                let vname = cty_name(self.schema, self.params, &vty);
                let fname_ty = cty_name(self.schema, self.params, &fty);
                if !cty_fits(&fty, fname_ty, &vty, vname) {
                    return Err(CelcErr::FieldType {
                        field_s: fname.s,
                        field_e: fname.e,
                        want: cty_scalar_code(&fty),
                        got: cty_scalar_code(&vty),
                    });
                }
                if number <= u8::MAX as u32 {
                    let (byte, bit) = ((number / 8) as usize, 1u8 << (number % 8));
                    if given[byte] & bit != 0 {
                        return Err(CelcErr::DuplicateField {
                            field_s: fname.s,
                            field_e: fname.e,
                        });
                    }
                    given[byte] |= bit;
                }
                if nested {
                    // A frame numbers its fields in one byte.
                    if number > u8::MAX as u32 || n >= nums.len() {
                        return Err(CelcErr::Capacity);
                    }
                    nums[n] = number as u8;
                    n += 1;
                } else {
                    self.put1(ir::SETFIELD)?;
                    self.put(&number.to_le_bytes())?;
                }
                if self.eat(b",") {
                    continue;
                }
                if !self.eat(b"}") {
                    return Err(self.err_here());
                }
                break;
            }
        }
        if nested {
            self.put1(ir::PACK)?;
            self.put1(n as u8)?;
            self.put(&nums[..n])?;
            return Ok((CTy::Msg(false, name_span.0, name_span.1), false));
        }
        self.put1(ir::FINISHMSG)?;
        Ok((CTy::Msg(false, name_span.0, name_span.1), true))
    }

    // ---- environment lookups (scans over the raw text, zero-copy) --------

    fn seg_bytes(&self, seg: Seg) -> &[u8] {
        &self.src[seg.s as usize..seg.e as usize]
    }

    /// Does the dotted source name (segments) equal `candidate` (schema bytes,
    /// dots included)? Compared segment-wise so whitespace around source dots
    /// cannot matter.
    fn segs_eq_name(&self, segs: &[Seg], candidate: &[u8]) -> bool {
        let mut c = 0usize;
        for (i, seg) in segs.iter().enumerate() {
            if i > 0 {
                if candidate.get(c) != Some(&b'.') {
                    return false;
                }
                c += 1;
            }
            let sb = self.seg_bytes(*seg);
            if candidate.len() < c + sb.len() || &candidate[c..c + sb.len()] != sb {
                return false;
            }
            c += sb.len();
        }
        c == candidate.len()
    }

    fn find_message_by_segs(&self, segs: &[Seg]) -> Option<(u16, u16)> {
        let mut iter = SchemaDefs::new(self.schema);
        while let Some(def) = iter.next_def() {
            if let SchemaDef::Message { name_s, name_e, .. } = def {
                if self.segs_eq_name(segs, &self.schema[name_s..name_e]) {
                    return Some((name_s as u16, name_e as u16));
                }
            }
        }
        None
    }

    /// Parameter lookup: `name:Type,…` — position is the runtime index. The
    /// inner Result defers a malformed-params error until the param is used.
    #[allow(
        clippy::type_complexity,
        reason = "the inner Result defers a malformed-params error to the use site"
    )]
    fn lookup_param(&self, name: Seg) -> Option<(u8, Result<CTy, CelcErr>)> {
        let nb = self.seg_bytes(name);
        let mut pos = 0usize;
        let mut idx = 0u8;
        loop {
            skip_ws_at(self.params, &mut pos);
            if pos >= self.params.len() {
                return None;
            }
            let ps = pos;
            let pe = scan_ident(self.params, &mut pos)?;
            skip_ws_at(self.params, &mut pos);
            if self.params.get(pos) != Some(&b':') {
                return None;
            }
            pos += 1;
            skip_ws_at(self.params, &mut pos);
            let ts = pos;
            let te = scan_dotted(self.params, &mut pos)?;
            let matched = &self.params[ps..pe] == nb;
            if matched {
                let ty = self.resolve_type_name(true, ts as u16, te as u16);
                return Some((idx, Ok(ty)));
            }
            skip_ws_at(self.params, &mut pos);
            if self.params.get(pos) == Some(&b',') {
                pos += 1;
                idx = idx.saturating_add(1);
                continue;
            }
            return None;
        }
    }

    /// Map a type NAME span to a `CTy`. Scalars by keyword; anything else is a
    /// message — canonicalized to its schema def-site span when defined there.
    fn resolve_type_name(&self, in_params: bool, s: u16, e: u16) -> CTy {
        let buf = if in_params { self.params } else { self.schema };
        match &buf[s as usize..e as usize] {
            b"int" => CTy::Int,
            b"uint" => CTy::Uint,
            b"bool" => CTy::Bool,
            b"str" => CTy::Str,
            b"bytes" => CTy::Bytes,
            name => {
                let mut iter = SchemaDefs::new(self.schema);
                while let Some(def) = iter.next_def() {
                    if let SchemaDef::Message { name_s, name_e, .. } = def {
                        if &self.schema[name_s..name_e] == name {
                            return CTy::Msg(false, name_s as u16, name_e as u16);
                        }
                    }
                }
                CTy::Msg(in_params, s, e)
            }
        }
    }

    fn lookup_enum(&self, name: Seg) -> Option<i64> {
        let nb = self.seg_bytes(name);
        let mut iter = SchemaDefs::new(self.schema);
        while let Some(def) = iter.next_def() {
            if let SchemaDef::Enum {
                name_s,
                name_e,
                value,
            } = def
            {
                if &self.schema[name_s..name_e] == nb {
                    return Some(value);
                }
            }
        }
        None
    }
}

// ---- builtin signature table ----------------------------------------------
//
// The compiler face of the pinned surface: name + call form + static types →
// (builtin id, result type). Overloads resolve HERE, statically — `reverse`
// on `str` and on `bytes` are different ids, so the runtime never sniffs
// content. The compiler accepts the FULL pinned surface unconditionally; the
// engine variants gate what a target's runtime carries, and a program calling
// a builtin its engine lacks fails closed at runtime (`BadBuiltin`), exactly
// like any other artifact/instance version mismatch.

/// Call forms for [`resolve_builtin`].
const NS_METHOD: u8 = 0; // recv.name(args)
const NS_GLOBAL: u8 = 1; // name(args)         — `size`, `int`, `string`
const NS_MATH: u8 = 2; // math.name(args)
const NS_B64: u8 = 3; // base64.name(args)

fn cty_stringish(t: &CTy) -> bool {
    matches!(t, CTy::Str | CTy::Bytes)
}

/// Resolve one call. `Err(false)` = unknown name (in this form); `Err(true)` =
/// known name, wrong arity or argument types.
#[allow(
    clippy::result_unit_err,
    reason = "the bool distinguishes unknown-name from bad-args; the caller maps both to spanned errors"
)]
fn resolve_builtin(
    ns: u8,
    name: &[u8],
    recv: Option<&CTy>,
    args: &[CTy],
) -> Result<(u16, CTy), bool> {
    use builtin as b;
    // (want_stringish per arg is the common case; ints are the exception.)
    let all_str = |n: usize| -> Result<(), bool> {
        if args.len() != n {
            return Err(true);
        }
        if args.iter().all(cty_stringish) {
            Ok(())
        } else {
            Err(true)
        }
    };
    let all_int = |n: usize| -> Result<(), bool> {
        if args.len() != n {
            return Err(true);
        }
        if args.iter().all(cty_is_int) {
            Ok(())
        } else {
            Err(true)
        }
    };

    match ns {
        NS_METHOD => {
            let r = recv.ok_or(false)?;
            if !cty_stringish(r) {
                // Every method takes a string-ish receiver; a known name on a wrong
                // receiver is bad-args, an unknown name is unknown.
                return match name {
                    b"size" | b"contains" | b"startsWith" | b"endsWith" | b"indexOf"
                    | b"lastIndexOf" | b"charAt" | b"substring" | b"trim" | b"reverse"
                    | b"lowerAscii" | b"upperAscii" | b"replace" => Err(true),
                    _ => Err(false),
                };
            }
            match name {
                b"size" => {
                    all_str(0)?;
                    Ok((b::SIZE, CTy::Int))
                }
                b"contains" => {
                    all_str(1)?;
                    Ok((b::CONTAINS, CTy::Bool))
                }
                b"startsWith" => {
                    all_str(1)?;
                    Ok((b::STARTS_WITH, CTy::Bool))
                }
                b"endsWith" => {
                    all_str(1)?;
                    Ok((b::ENDS_WITH, CTy::Bool))
                }
                b"indexOf" => {
                    all_str(1)?;
                    Ok((b::INDEX_OF, CTy::Int))
                }
                b"lastIndexOf" => {
                    all_str(1)?;
                    Ok((b::LAST_INDEX_OF, CTy::Int))
                }
                b"charAt" => {
                    all_int(1)?;
                    Ok((b::CHAR_AT, CTy::Str))
                }
                b"substring" => match args.len() {
                    1 => {
                        all_int(1)?;
                        Ok((b::SUBSTRING, *r))
                    }
                    2 => {
                        all_int(2)?;
                        Ok((b::SUBSTRING_RANGE, *r))
                    }
                    _ => Err(true),
                },
                b"trim" => {
                    all_str(0)?;
                    Ok((b::TRIM, *r))
                }
                b"reverse" => {
                    all_str(0)?;
                    // The static-type overload: code-point reverse for str,
                    // byte reverse for bytes.
                    Ok(match r {
                        CTy::Bytes => (b::REVERSE_BYTES, CTy::Bytes),
                        _ => (b::REVERSE_STR, CTy::Str),
                    })
                }
                b"lowerAscii" => {
                    all_str(0)?;
                    Ok((b::LOWER_ASCII, *r))
                }
                b"upperAscii" => {
                    all_str(0)?;
                    Ok((b::UPPER_ASCII, *r))
                }
                b"replace" => {
                    all_str(2)?;
                    Ok((b::REPLACE, *r))
                }
                _ => Err(false),
            }
        }
        NS_GLOBAL => match name {
            b"size" => {
                all_str(1)?;
                Ok((b::SIZE, CTy::Int))
            }
            // CEL's conversion to an integer.
            b"int" => {
                if args.len() != 1 || !(cty_is_int(&args[0]) || cty_stringish(&args[0])) {
                    return Err(true);
                }
                Ok((b::INT_OF, CTy::Int))
            }
            // CEL's conversion to a string: decimal text of an int or uint,
            // `true`/`false`, a string unchanged, bytes as (UTF-8) text. There
            // is no `double` here to convert — every number is an integer —
            // so CEL's `string(double)` overload has no argument to take.
            b"string" => {
                if args.len() != 1 || matches!(args[0], CTy::Msg(..)) {
                    return Err(true);
                }
                Ok((b::STRING_OF, CTy::Str))
            }
            _ => Err(false),
        },
        NS_MATH => match name {
            b"greatest" => {
                all_int(2)?;
                Ok((b::MATH_GREATEST, CTy::Int))
            }
            b"least" => {
                all_int(2)?;
                Ok((b::MATH_LEAST, CTy::Int))
            }
            b"abs" => {
                all_int(1)?;
                Ok((b::MATH_ABS, CTy::Int))
            }
            b"sign" => {
                all_int(1)?;
                Ok((b::MATH_SIGN, CTy::Int))
            }
            b"bitAnd" => {
                all_int(2)?;
                Ok((b::BIT_AND, CTy::Int))
            }
            b"bitOr" => {
                all_int(2)?;
                Ok((b::BIT_OR, CTy::Int))
            }
            b"bitXor" => {
                all_int(2)?;
                Ok((b::BIT_XOR, CTy::Int))
            }
            b"bitShiftLeft" => {
                all_int(2)?;
                Ok((b::BIT_SHL, CTy::Int))
            }
            b"bitShiftRight" => {
                all_int(2)?;
                Ok((b::BIT_SHR, CTy::Int))
            }
            _ => Err(false),
        },
        _ => match name {
            // NS_B64
            b"encode" => {
                all_str(1)?;
                Ok((b::B64_ENCODE, CTy::Str))
            }
            b"decode" => {
                all_str(1)?;
                Ok((b::B64_DECODE, CTy::Bytes))
            }
            _ => Err(false),
        },
    }
}

// ---- schema text scanning ------------------------------------------------

fn skip_ws_at(buf: &[u8], pos: &mut usize) {
    while buf.get(*pos).is_some_and(u8::is_ascii_whitespace) {
        *pos += 1;
    }
}

/// Scan one identifier `[A-Za-z_][A-Za-z0-9_]*`; returns its end.
fn scan_ident(buf: &[u8], pos: &mut usize) -> Option<usize> {
    let first = *buf.get(*pos)?;
    if !(first.is_ascii_alphabetic() || first == b'_') {
        return None;
    }
    while buf
        .get(*pos)
        .is_some_and(|c| c.is_ascii_alphanumeric() || *c == b'_')
    {
        *pos += 1;
    }
    Some(*pos)
}

/// Scan a dotted name `ident(.ident)*`; returns its end.
fn scan_dotted(buf: &[u8], pos: &mut usize) -> Option<usize> {
    let mut end = scan_ident(buf, pos)?;
    while buf.get(*pos) == Some(&b'.') {
        *pos += 1;
        end = scan_ident(buf, pos)?;
    }
    Some(end)
}

enum SchemaDef {
    /// `Name{…}` — body is the byte range INSIDE the braces.
    Message {
        name_s: usize,
        name_e: usize,
        body_s: usize,
        body_e: usize,
    },
    /// `NAME=INT`.
    Enum {
        name_s: usize,
        name_e: usize,
        value: i64,
    },
}

/// Iterator over `;`-separated schema defs. Malformed text simply ends the
/// iteration — a def that never parses can never be found, and every "not
/// found" is a structured error at the use site.
struct SchemaDefs<'a> {
    buf: &'a [u8],
    pos: usize,
}

impl<'a> SchemaDefs<'a> {
    fn new(buf: &'a [u8]) -> Self {
        Self { buf, pos: 0 }
    }

    fn next_def(&mut self) -> Option<SchemaDef> {
        loop {
            skip_ws_at(self.buf, &mut self.pos);
            if self.buf.get(self.pos) == Some(&b';') {
                self.pos += 1;
                continue;
            }
            break;
        }
        if self.pos >= self.buf.len() {
            return None;
        }
        let name_s = self.pos;
        let name_e = scan_dotted(self.buf, &mut self.pos)?;
        skip_ws_at(self.buf, &mut self.pos);
        match self.buf.get(self.pos) {
            Some(&b'{') => {
                self.pos += 1;
                let body_s = self.pos;
                while self.buf.get(self.pos).is_some_and(|c| *c != b'}') {
                    self.pos += 1;
                }
                let body_e = self.pos;
                if self.buf.get(self.pos) != Some(&b'}') {
                    return None; // unterminated — stop iterating
                }
                self.pos += 1;
                Some(SchemaDef::Message {
                    name_s,
                    name_e,
                    body_s,
                    body_e,
                })
            }
            Some(&b'=') => {
                self.pos += 1;
                skip_ws_at(self.buf, &mut self.pos);
                let neg = self.buf.get(self.pos) == Some(&b'-');
                if neg {
                    self.pos += 1;
                }
                let mut v: i64 = 0;
                let mut any = false;
                while let Some(c) = self.buf.get(self.pos).filter(|c| c.is_ascii_digit()) {
                    v = v.checked_mul(10)?.checked_add((c - b'0') as i64)?;
                    self.pos += 1;
                    any = true;
                }
                if !any {
                    return None;
                }
                Some(SchemaDef::Enum {
                    name_s,
                    name_e,
                    value: if neg { -v } else { v },
                })
            }
            _ => None,
        }
    }
}

/// Find a message def by exact name; returns the body span inside the braces.
fn find_message(schema: &[u8], name: &[u8]) -> Option<(usize, usize)> {
    let mut iter = SchemaDefs::new(schema);
    while let Some(def) = iter.next_def() {
        if let SchemaDef::Message {
            name_s,
            name_e,
            body_s,
            body_e,
        } = def
        {
            if &schema[name_s..name_e] == name {
                return Some((body_s, body_e));
            }
        }
    }
    None
}

/// Find `field:ty@N` in a message body. `Ok(None)` = no such field;
/// `BadSchema(offset)` = the body text itself is malformed at `offset`;
/// `ReservedField` = the field takes a reserved number as the wrong type.
fn find_field(
    schema: &[u8],
    body: (usize, usize),
    name: &[u8],
) -> Result<Option<(u32, CTy)>, CelcErr> {
    let bad = |at: usize| CelcErr::BadSchema(at as u16);
    let mut pos = body.0;
    loop {
        skip_ws_at(schema, &mut pos);
        if pos >= body.1 {
            return Ok(None);
        }
        let fs = pos;
        let fe = scan_ident(schema, &mut pos).ok_or(bad(pos))?;
        skip_ws_at(schema, &mut pos);
        if schema.get(pos) != Some(&b':') {
            return Err(bad(pos));
        }
        pos += 1;
        skip_ws_at(schema, &mut pos);
        let ts = pos;
        let te = scan_dotted(schema, &mut pos).ok_or(bad(pos))?;
        skip_ws_at(schema, &mut pos);
        if schema.get(pos) != Some(&b'@') {
            return Err(bad(pos));
        }
        pos += 1;
        skip_ws_at(schema, &mut pos);
        let ns = pos;
        let mut number: u32 = 0;
        let mut any = false;
        while let Some(c) = schema.get(pos).filter(|c| c.is_ascii_digit()) {
            number = number
                .checked_mul(10)
                .and_then(|n| n.checked_add((c - b'0') as u32))
                .ok_or(bad(pos))?;
            pos += 1;
            any = true;
        }
        if !any {
            return Err(bad(pos));
        }
        if &schema[fs..fe] == name {
            let ty = resolve_schema_type(schema, ts, te);
            if !reserved_use_ok(number, ty) {
                return Err(CelcErr::ReservedField(ns as u16));
            }
            return Ok(Some((number, ty)));
        }
        skip_ws_at(schema, &mut pos);
        if schema.get(pos) == Some(&b',') {
            pos += 1;
            continue;
        }
        if pos >= body.1 {
            return Ok(None);
        }
        return Err(bad(pos));
    }
}

/// Field-type resolution: scalar keywords, else a message named by this span.
fn resolve_schema_type(schema: &[u8], s: usize, e: usize) -> CTy {
    match &schema[s..e] {
        b"int" => CTy::Int,
        b"uint" => CTy::Uint,
        b"bool" => CTy::Bool,
        b"str" => CTy::Str,
        b"bytes" => CTy::Bytes,
        _ => CTy::Msg(false, s as u16, e as u16),
    }
}
