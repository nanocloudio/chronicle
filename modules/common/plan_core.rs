// The `.plan` authoring DSL document parser, on device: a `.plan` file goes
// in, a structured document of declaration spans comes out.
//
// This is deliberately THIN. It recognizes document
// structure and captures every expression body as a verbatim span; the spans go
// to `celc_core` unchanged, so the DSL reuses the proven CEL grammar,
// type-checker and lowerer rather than growing a second one.
//
// SPANS, NOT STRINGS. With no allocator there is nothing to own a `String`, and
// nothing needs one: every name, type and body is a byte range in the caller's
// source buffer. That is not a compromise — it is strictly better, because a
// span also carries the position an error should point at.
//
// The caller supplies the declaration arrays (`PlanArena`), so this core has no
// ceiling of its own and a node parses whatever its memory allows. Overflowing
// an array is reported as `TooMany` rather than truncated: a document parsed in
// part is a document silently missing artefacts. For the same reason a clause
// given twice is `DuplicateClause`, two artefacts sharing a name are
// `DuplicateName`, and an integer outside the range its field can hold is
// `OutOfRange` — none is resolved by silently keeping one reading.
//
// Grammar:
//   document      := 'plan' QNAME '{' decl* '}'
//   message       := 'message' QNAME '{' field* '}'
//   field         := IDENT ':' type '=' INT ';'
//   enumconst     := 'enum' IDENT '=' INT ';'
//   expression    := 'expression' IDENT '(' IDENT ':' type ')' '->' type BODY
//   transformation:= 'transformation' IDENT '(' IDENT ':' type ')' '->' type
//                    ['requires' IDENT (',' IDENT)*] ['ensures' IDENT (',' IDENT)*] BODY
//   decision      := 'decision' IDENT '(' IDENT ':' type ')' '->' type '{' rule* '}'
//   rule          := 'when' EXPR '->' EXPR ';' | 'default' '->' EXPR ';'
//   resource      := 'resource' QNAME ['required'] (';' | '{' rclause+ '}')
//   rclause       := 'kind' IDENT ';' | 'operation' IDENT IDENT type '->' type ';'
//   import        := 'import' QNAME '@' 'sha256:' HEX64 ';'
//   pipeline      := 'pipeline' IDENT '(' IDENT ':' type ')' '->' type '{' stage* '}'
//   stage         := 'call' IDENT '=' QNAME '(' args ')' ['else' IDENT] ';'
//                  | 'effect' IDENT '=' '@' IDENT ['.' IDENT] '(' IDENT ')' ';'
//                  | 'return' IDENT ';'
//   aggregation   := 'aggregation' IDENT '(' IDENT ':' type ')' '->' type '{' aclause* '}'
//   aclause       := 'key' EXPR ';' | 'event_time' EXPR ';'
//                  | 'window' ('tumbling' INT | 'sliding' INT INT
//                             | 'rolling' INT 'events' INT) ';'
//                  | 'lateness' INT ';' | 'horizon' INT ';' | 'lanes' INT ';'
//                  | 'trigger' ('continuous' | 'count' INT | 'events' INT) ';'
//                  | 'operator' IDENT '=' opkind ['where' EXPR] ';' | 'emit' EXPR ';'
//   opkind        := 'count' | ('sum'|'avg'|'min'|'max'|'distinct') '(' EXPR ')'
//                  | ('topk'|'quantile') '(' INT ',' EXPR ')'
//   map           := 'map' IDENT '(' IDENT ':' type ')' '->' type '{' mclause* '}'
//   mclause       := 'over' IDENT '.' IDENT 'as' IDENT ':' type 'max' INT ';'
//                  | 'count' IDENT '.' IDENT ',' IDENT '.' IDENT ',' IDENT '.' IDENT ';'
//                  | 'when' EXPR ';'
//   entry         := 'entry' IDENT '=' IDENT ';'
//   provenance    := 'provenance' 'revision' STRING 'toolchain' STRING ';'
//
// Scanning is byte-level, which is safe for UTF-8: braces, quotes, backslash and
// `->` are all ASCII, and continuation bytes (>= 0x80) never collide with them,
// so a string body containing `{` or `}` is skipped correctly.

/// A byte range in the source document.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub struct Span {
    pub start: u32,
    pub len: u32,
}

impl Span {
    pub fn is_empty(&self) -> bool {
        self.len == 0
    }
    /// The bytes this span names, given the document it came from.
    pub fn of<'a>(&self, src: &'a [u8]) -> &'a [u8] {
        let s = self.start as usize;
        let e = s + self.len as usize;
        if e <= src.len() {
            &src[s..e]
        } else {
            &[]
        }
    }
}

/// Why parsing failed, and where. The offset maps back to a line/column for
/// display by whatever has the source.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct PlanError {
    pub kind: PlanErrorKind,
    pub offset: usize,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum PlanErrorKind {
    ExpectedPlan,
    ExpectedIdent,
    ExpectedByte(u8),
    ExpectedType,
    ExpectedInt,
    ExpectedString,
    ExpectedArrow,
    UnknownDeclaration,
    UnknownOperator,
    UnterminatedBody,
    /// Content after the plan's closing brace.
    TrailingInput,
    MissingClause,
    /// A declaration array in the arena is full.
    TooMany,
    /// A clause that may appear once in its declaration appeared again.
    DuplicateClause,
    /// Two artefact declarations (expression, transformation, decision, map,
    /// aggregation, pipeline) share a name, or two entries do.
    DuplicateName,
    /// An integer outside the range the field it sets can hold.
    OutOfRange,
    /// A type this toolchain has no scalar for (`double`, `float`) — refused
    /// rather than read as a message of that name.
    UnsupportedType,
    /// A second collection operator (`distinct`, `topk`, `quantile`) in one
    /// aggregation. A pane holds one collection cell, so the engine would
    /// refuse the definition at load; it is refused here instead.
    TooManyCollections,
    /// An `import` whose pin is not `sha256:` and 64 lowercase hex digits.
    ExpectedDigest,
    /// A resource `kind` the contract vocabulary does not name.
    UnknownResourceKind,
    /// A sliding window whose step passes its size.
    WindowShape,
    /// A rolling window with a trigger, a horizon or a collection operator.
    RollingWindow,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub struct FieldDecl {
    pub name: Span,
    pub ty: Span,
    pub number: u32,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub struct MessageDecl {
    pub name: Span,
    pub first_field: u16,
    pub n_fields: u16,
}

/// Shared by `expression` and `transformation` — identical shape, different
/// keyword and different downstream artefact.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub struct FnDecl {
    pub name: Span,
    pub param_name: Span,
    pub param_type: Span,
    pub result_type: Span,
    pub body: Span,
    /// A transformation's guards, in the arena's `args`: `n_requires`
    /// expression names from `first_guard`, then `n_ensures` more. None for
    /// an expression.
    pub first_guard: u16,
    pub n_requires: u16,
    pub n_ensures: u16,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub struct RuleDecl {
    pub when: Span,
    pub result: Span,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub struct DecisionDecl {
    pub name: Span,
    pub param_name: Span,
    pub input_type: Span,
    pub output_type: Span,
    pub first_rule: u16,
    pub n_rules: u16,
    pub default: Span,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub struct ResourceDecl {
    pub name: Span,
    pub required: bool,
    /// The contract's `kind` (`RESOURCE_KIND_*`, 0 when not stated).
    pub kind: u8,
    /// The contract's operations, in the arena's `resource_ops`. A resource
    /// declared without a body has none, and seals no contract.
    pub first_op: u16,
    pub n_ops: u16,
    /// Whether it was declared with a `{ … }` body: a contract.
    pub contract: bool,
}

/// `operation NAME METHOD REQUEST -> RESPONSE [raw];` in a resource's
/// contract: an effect `@resource.NAME(x)` asks METHOD (an HTTP method token,
/// `CALL` or `PUBLISH`) with a REQUEST and is answered a RESPONSE.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub struct ResourceOpDecl {
    pub name: Span,
    pub method: Span,
    pub request: Span,
    pub response: Span,
    /// The bodies are the types' one string or bytes field as it stands, not
    /// a record frame.
    pub raw: bool,
}

/// `import QNAME @ sha256:HEX;`: a Plan this one depends on, pinned by
/// digest. `digest` spans the 64 hex digits.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub struct ImportDecl {
    pub name: Span,
    pub digest: Span,
}

/// The `ResourceKind` number a contract's `kind` word names. A `match` on
/// the word rather than a table of names: a module holds no pointer tables.
pub fn resource_kind(word: &[u8]) -> Option<u8> {
    Some(match word {
        b"listener" => 1,
        b"subscription" => 2,
        b"stream" => 3,
        b"upstream" => 4,
        b"publisher" => 5,
        b"database" => 6,
        b"state_backend" => 7,
        b"discovery" => 8,
        b"identity" => 9,
        b"secret" => 10,
        b"telemetry" => 11,
        _ => return None,
    })
}

/// Stage kinds. `Call` uses `artefact` + the arg range; `Effect` uses
/// `resource`, `operation` and `arg0`.
pub const STAGE_CALL: u8 = 0;
pub const STAGE_EFFECT: u8 = 1;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub struct StageDecl {
    pub kind: u8,
    pub name: Span,
    /// Call: the artefact QNAME. Effect: the resource identifier.
    pub target: Span,
    /// Effect only: the operation after `.` (empty when absent).
    pub operation: Span,
    /// Effect only: the single argument.
    pub arg0: Span,
    /// Call only: range into the arena's `args`.
    pub first_arg: u16,
    pub n_args: u16,
    /// Call only: the stage `else` names, which the pipeline continues from
    /// when this one fails; empty for none.
    pub on_failure: Span,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub struct PipelineDecl {
    pub name: Span,
    pub port_name: Span,
    pub input_type: Span,
    pub output_type: Span,
    pub first_stage: u16,
    pub n_stages: u16,
    pub return_stage: Span,
}

/// Operator kinds, in the DSL's declaration order (`agg_kind_to_op` maps
/// them to the proto's `OperatorKind`).
pub const AGG_SUM: u8 = 0;
pub const AGG_COUNT: u8 = 1;
pub const AGG_AVG: u8 = 2;
pub const AGG_MIN: u8 = 3;
pub const AGG_MAX: u8 = 4;
pub const AGG_DISTINCT: u8 = 5;
pub const AGG_TOPK: u8 = 6;
pub const AGG_QUANTILE: u8 = 7;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub struct OperatorDecl {
    pub name: Span,
    pub kind: u8,
    /// `k` for TopK, permille for Quantile; 0 otherwise.
    pub param: u32,
    /// Value selector (empty for Count).
    pub selector: Span,
    /// `where` filter (empty: the operator folds every event).
    pub filter: Span,
}

pub const WINDOW_TUMBLING: u8 = 0;
pub const WINDOW_SLIDING: u8 = 1;
pub const WINDOW_ROLLING: u8 = 2;

/// `trigger` kinds, in the engine's numbering (`agg_core::EmitTrigger`). No
/// `trigger` clause is on close only.
pub const TRIGGER_CLOSE: u8 = 0;
pub const TRIGGER_CONTINUOUS: u8 = 1;
pub const TRIGGER_COUNT: u8 = 2;
pub const TRIGGER_EVENTS: u8 = 3;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub struct AggregationDecl {
    pub name: Span,
    pub param_name: Span,
    pub input_type: Span,
    pub output_type: Span,
    pub key: Span,
    pub event_time: Span,
    pub window_kind: u8,
    pub window_size_ms: i64,
    pub window_step_ms: i64,
    /// A rolling window's `events`: the latest events kept a key. 0 for the
    /// other kinds.
    pub window_events: u32,
    pub lateness_ms: i64,
    pub horizon_ms: i64,
    pub trigger_kind: u8,
    /// The trigger's event count; 0 for close and continuous.
    pub trigger_count: u32,
    pub max_lanes: u32,
    pub first_op: u16,
    pub n_ops: u16,
    pub emit: Span,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub struct EnumDecl {
    pub name: Span,
    pub value: i64,
}

/// `map NAME(r: T) -> T { over r.F as e: E max N; count r.A, r.B, r.C;
/// when PRED; }` — a bounded map stage: PRED (an expression over `e` and `r`)
/// is applied to every element of the repeated field `r.F`, at most N of them,
/// and its true/false/unknown verdicts are counted into `r.A`/`r.B`/`r.C`.
/// Every name is a span; the lowering resolves them against the schema.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub struct MapDecl {
    pub name: Span,
    pub param_name: Span,
    pub param_type: Span,
    pub result_type: Span,
    pub over_param: Span,
    pub over: Span,
    pub elem_name: Span,
    pub elem_type: Span,
    pub max: i64,
    pub counts: [Span; 3],
    pub count_params: [Span; 3],
    pub when: Span,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub struct EntryDecl {
    pub name: Span,
    pub pipeline: Span,
}

/// Caller-provided storage for the parsed declarations.
pub struct PlanArena<'a> {
    pub messages: &'a mut [MessageDecl],
    pub fields: &'a mut [FieldDecl],
    pub enums: &'a mut [EnumDecl],
    pub expressions: &'a mut [FnDecl],
    pub transformations: &'a mut [FnDecl],
    pub decisions: &'a mut [DecisionDecl],
    pub rules: &'a mut [RuleDecl],
    pub resources: &'a mut [ResourceDecl],
    pub pipelines: &'a mut [PipelineDecl],
    pub stages: &'a mut [StageDecl],
    pub args: &'a mut [Span],
    pub aggregations: &'a mut [AggregationDecl],
    pub operators: &'a mut [OperatorDecl],
    pub entries: &'a mut [EntryDecl],
    pub maps: &'a mut [MapDecl],
    pub resource_ops: &'a mut [ResourceOpDecl],
    pub imports: &'a mut [ImportDecl],
}

/// How much of each arena array the parse filled.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub struct Doc {
    pub name: Span,
    pub n_messages: usize,
    pub n_fields: usize,
    pub n_enums: usize,
    pub n_expressions: usize,
    pub n_transformations: usize,
    pub n_decisions: usize,
    pub n_rules: usize,
    pub n_resources: usize,
    pub n_pipelines: usize,
    pub n_stages: usize,
    pub n_args: usize,
    pub n_aggregations: usize,
    pub n_operators: usize,
    pub n_entries: usize,
    pub n_maps: usize,
    pub n_resource_ops: usize,
    pub n_imports: usize,
    /// `provenance revision "..." toolchain "..."`; empty when absent.
    pub provenance_revision: Span,
    pub provenance_toolchain: Span,
}

// ------------------------------------------------------------------ scanner

struct P<'a> {
    s: &'a [u8],
    i: usize,
}

fn is_ident_start(b: u8) -> bool {
    b.is_ascii_alphabetic() || b == b'_'
}
fn is_ident_continue(b: u8) -> bool {
    b.is_ascii_alphanumeric() || b == b'_'
}

impl<'a> P<'a> {
    fn new(s: &'a [u8]) -> Self {
        P { s, i: 0 }
    }

    fn err<T>(&self, kind: PlanErrorKind) -> Result<T, PlanError> {
        Err(PlanError {
            kind,
            offset: self.i,
        })
    }

    /// Skip whitespace and `//` line comments.
    fn ws(&mut self) {
        loop {
            while self.i < self.s.len() && self.s[self.i].is_ascii_whitespace() {
                self.i += 1;
            }
            if self.i + 1 < self.s.len() && self.s[self.i] == b'/' && self.s[self.i + 1] == b'/' {
                while self.i < self.s.len() && self.s[self.i] != b'\n' {
                    self.i += 1;
                }
                continue;
            }
            break;
        }
    }

    fn peek(&mut self) -> Option<u8> {
        self.ws();
        self.s.get(self.i).copied()
    }

    /// Match `kw` on a word boundary, consuming it on success.
    fn keyword(&mut self, kw: &[u8]) -> bool {
        self.ws();
        if self.i < self.s.len() && self.s[self.i..].starts_with(kw) {
            let after = self.i + kw.len();
            if after >= self.s.len() || !is_ident_continue(self.s[after]) {
                self.i = after;
                return true;
            }
        }
        false
    }

    fn expect_byte(&mut self, b: u8) -> Result<(), PlanError> {
        self.ws();
        if self.s.get(self.i) == Some(&b) {
            self.i += 1;
            Ok(())
        } else {
            self.err(PlanErrorKind::ExpectedByte(b))
        }
    }

    fn eat_byte(&mut self, b: u8) -> bool {
        self.ws();
        if self.s.get(self.i) == Some(&b) {
            self.i += 1;
            true
        } else {
            false
        }
    }

    fn arrow(&mut self) -> Result<(), PlanError> {
        self.ws();
        if self.i + 1 < self.s.len() && self.s[self.i] == b'-' && self.s[self.i + 1] == b'>' {
            self.i += 2;
            Ok(())
        } else {
            self.err(PlanErrorKind::ExpectedArrow)
        }
    }

    fn ident(&mut self) -> Result<Span, PlanError> {
        self.ws();
        let start = self.i;
        if self.i >= self.s.len() || !is_ident_start(self.s[self.i]) {
            return self.err(PlanErrorKind::ExpectedIdent);
        }
        self.i += 1;
        while self.i < self.s.len() && is_ident_continue(self.s[self.i]) {
            self.i += 1;
        }
        Ok(Span {
            start: start as u32,
            len: (self.i - start) as u32,
        })
    }

    /// `sha256:` and 64 lowercase hex digits; the span covers the digits.
    fn sha256_pin(&mut self) -> Result<Span, PlanError> {
        self.ws();
        let at = self.i;
        if !self.s[self.i..].starts_with(b"sha256:") {
            return self.err(PlanErrorKind::ExpectedDigest);
        }
        let start = self.i + 7;
        let hex = self.s.get(start..start + 64);
        let ok = hex.is_some_and(|h| {
            h.iter()
                .all(|c| c.is_ascii_digit() || (b'a'..=b'f').contains(c))
        }) && self
            .s
            .get(start + 64)
            .is_none_or(|c| !is_ident_continue(*c));
        if !ok {
            self.i = at;
            return self.err(PlanErrorKind::ExpectedDigest);
        }
        self.i = start + 64;
        Ok(Span {
            start: start as u32,
            len: 64,
        })
    }

    /// A dotted qualified name: `a.b.c`.
    fn qname(&mut self) -> Result<Span, PlanError> {
        self.ws();
        let start = self.i;
        self.ident()?;
        loop {
            let save = self.i;
            if self.i < self.s.len() && self.s[self.i] == b'.' {
                self.i += 1;
                if self.ident().is_err() {
                    self.i = save;
                    break;
                }
            } else {
                break;
            }
        }
        Ok(Span {
            start: start as u32,
            len: (self.i - start) as u32,
        })
    }

    /// A type: a builtin keyword or a qualified message name. Either way the
    /// span is the verbatim text, which is what `celc_core` consumes.
    fn ty(&mut self) -> Result<Span, PlanError> {
        self.ws();
        if self.i >= self.s.len() || !is_ident_start(self.s[self.i]) {
            return self.err(PlanErrorKind::ExpectedType);
        }
        let at = self.i;
        let t = self.qname()?;
        if matches!(t.of(self.s), b"double" | b"float") {
            return Err(PlanError {
                kind: PlanErrorKind::UnsupportedType,
                offset: at,
            });
        }
        Ok(t)
    }

    fn int(&mut self) -> Result<i64, PlanError> {
        self.ws();
        let neg = if self.i < self.s.len() && self.s[self.i] == b'-' {
            self.i += 1;
            true
        } else {
            false
        };
        let start = self.i;
        while self.i < self.s.len() && self.s[self.i].is_ascii_digit() {
            self.i += 1;
        }
        if self.i == start {
            return self.err(PlanErrorKind::ExpectedInt);
        }
        let mut v: i64 = 0;
        for k in start..self.i {
            v = match v
                .checked_mul(10)
                .and_then(|x| x.checked_add((self.s[k] - b'0') as i64))
            {
                Some(x) => x,
                None => return self.err(PlanErrorKind::ExpectedInt),
            };
        }
        Ok(if neg { -v } else { v })
    }

    /// An integer that must lie in `min..=max`; outside it is `OutOfRange`,
    /// never wrapped or clamped into the field that holds it.
    fn int_in(&mut self, min: i64, max: i64) -> Result<i64, PlanError> {
        self.ws();
        let at = self.i;
        let v = self.int()?;
        if v < min || v > max {
            return Err(PlanError {
                kind: PlanErrorKind::OutOfRange,
                offset: at,
            });
        }
        Ok(v)
    }

    /// Refuse a clause already seen in this declaration.
    fn once(&self, seen: &mut bool) -> Result<(), PlanError> {
        if *seen {
            return self.err(PlanErrorKind::DuplicateClause);
        }
        *seen = true;
        Ok(())
    }

    /// A double-quoted string; the span excludes the quotes.
    fn string(&mut self) -> Result<Span, PlanError> {
        self.ws();
        if self.s.get(self.i) != Some(&b'"') {
            return self.err(PlanErrorKind::ExpectedString);
        }
        self.i += 1;
        let start = self.i;
        while self.i < self.s.len() && self.s[self.i] != b'"' {
            if self.s[self.i] == b'\\' {
                self.i += 1;
            }
            self.i += 1;
        }
        if self.i >= self.s.len() {
            return self.err(PlanErrorKind::ExpectedString);
        }
        let span = Span {
            start: start as u32,
            len: (self.i - start) as u32,
        };
        self.i += 1;
        Ok(span)
    }

    /// A `{ … }` body captured verbatim between the braces, with surrounding
    /// whitespace TRIMMED. Tracks nesting and skips string literals so a `}`
    /// inside a string does not close it.
    fn body(&mut self) -> Result<Span, PlanError> {
        self.expect_byte(b'{')?;
        let start = self.i;
        let mut depth = 1usize;
        while self.i < self.s.len() {
            match self.s[self.i] {
                b'"' => {
                    self.i += 1;
                    while self.i < self.s.len() && self.s[self.i] != b'"' {
                        if self.s[self.i] == b'\\' {
                            self.i += 1;
                        }
                        self.i += 1;
                    }
                }
                b'{' => depth += 1,
                b'}' => {
                    depth -= 1;
                    if depth == 0 {
                        // TRIM both ends. The body is sealed into the artefact as
                        // its `source`, so leading/trailing layout would change
                        // the content digest — two documents differing only in
                        // indentation would produce different identities.
                        let mut b = start;
                        let mut e = self.i;
                        while b < e && self.s[b].is_ascii_whitespace() {
                            b += 1;
                        }
                        while e > b && self.s[e - 1].is_ascii_whitespace() {
                            e -= 1;
                        }
                        let span = Span {
                            start: b as u32,
                            len: (e - b) as u32,
                        };
                        self.i += 1;
                        return Ok(span);
                    }
                }
                _ => {}
            }
            self.i += 1;
        }
        self.err(PlanErrorKind::UnterminatedBody)
    }

    /// An expression running to the next `->` at depth 0, captured verbatim.
    ///
    /// A `when` expression cannot simply stop at `>`: a comparison like
    /// `units >= 1000` contains one, and stopping there would truncate the
    /// predicate to `units` — which still parses as CEL, so the mistake would
    /// survive as a silently wrong rule rather than an error.
    fn expr_until_arrow(&mut self) -> Result<Span, PlanError> {
        self.ws();
        let start = self.i;
        let mut depth = 0usize;
        while self.i < self.s.len() {
            match self.s[self.i] {
                b'"' => {
                    self.i += 1;
                    while self.i < self.s.len() && self.s[self.i] != b'"' {
                        if self.s[self.i] == b'\\' {
                            self.i += 1;
                        }
                        self.i += 1;
                    }
                }
                b'{' | b'(' | b'[' => depth += 1,
                b'}' | b')' | b']' => {
                    if depth == 0 {
                        break;
                    }
                    depth -= 1;
                }
                b'-' if depth == 0 && self.i + 1 < self.s.len() && self.s[self.i + 1] == b'>' => {
                    break
                }
                _ => {}
            }
            self.i += 1;
        }
        let mut end = self.i;
        while end > start && self.s[end - 1].is_ascii_whitespace() {
            end -= 1;
        }
        Ok(Span {
            start: start as u32,
            len: (end - start) as u32,
        })
    }

    /// An expression running to `terminator` at depth 0, captured verbatim.
    /// Used for rule/clause expressions, which are not brace-delimited but may
    /// CONTAIN braces (a message construction).
    fn expr_until(&mut self, terminator: u8) -> Result<Span, PlanError> {
        self.ws();
        let start = self.i;
        let mut depth = 0usize;
        while self.i < self.s.len() {
            let b = self.s[self.i];
            match b {
                b'"' => {
                    self.i += 1;
                    while self.i < self.s.len() && self.s[self.i] != b'"' {
                        if self.s[self.i] == b'\\' {
                            self.i += 1;
                        }
                        self.i += 1;
                    }
                }
                b'{' | b'(' | b'[' => depth += 1,
                b'}' | b')' | b']' => {
                    if depth == 0 {
                        break;
                    }
                    depth -= 1;
                }
                _ if b == terminator && depth == 0 => break,
                _ => {}
            }
            self.i += 1;
        }
        let mut end = self.i;
        while end > start && self.s[end - 1].is_ascii_whitespace() {
            end -= 1;
        }
        Ok(Span {
            start: start as u32,
            len: (end - start) as u32,
        })
    }
}

/// Push into an arena array, reporting `TooMany` rather than truncating.
macro_rules! push {
    ($p:expr, $arr:expr, $n:expr, $val:expr) => {{
        if $n >= $arr.len() {
            return $p.err(PlanErrorKind::TooMany);
        }
        $arr[$n] = $val;
        $n += 1;
    }};
}

/// Parse a `.plan` document into `arena`.
pub fn plan_parse(src: &[u8], arena: &mut PlanArena) -> Result<Doc, PlanError> {
    let mut p = P::new(src);
    let mut doc = Doc::default();

    if !p.keyword(b"plan") {
        return p.err(PlanErrorKind::ExpectedPlan);
    }
    doc.name = p.qname()?;
    p.expect_byte(b'{')?;
    let mut seen_provenance = false;

    loop {
        if p.eat_byte(b'}') {
            break;
        }
        if p.peek().is_none() {
            return p.err(PlanErrorKind::ExpectedByte(b'}'));
        }

        if p.keyword(b"message") {
            let name = p.qname()?;
            p.expect_byte(b'{')?;
            let first = doc.n_fields;
            while !p.eat_byte(b'}') {
                let fname = p.ident()?;
                p.expect_byte(b':')?;
                let fty = p.ty()?;
                p.expect_byte(b'=')?;
                let num = p.int_in(1, u32::MAX as i64)? as u32;
                p.expect_byte(b';')?;
                push!(
                    p,
                    arena.fields,
                    doc.n_fields,
                    FieldDecl {
                        name: fname,
                        ty: fty,
                        number: num,
                    }
                );
            }
            push!(
                p,
                arena.messages,
                doc.n_messages,
                MessageDecl {
                    name,
                    first_field: first as u16,
                    n_fields: (doc.n_fields - first) as u16,
                }
            );
        } else if p.keyword(b"enum") {
            let name = p.ident()?;
            p.expect_byte(b'=')?;
            let value = p.int()?;
            p.expect_byte(b';')?;
            push!(p, arena.enums, doc.n_enums, EnumDecl { name, value });
        } else if p.keyword(b"expression") {
            let d = parse_fn(&mut p, None)?;
            push!(p, arena.expressions, doc.n_expressions, d);
        } else if p.keyword(b"transformation") {
            let d = parse_fn(&mut p, Some((&mut *arena, &mut doc)))?;
            push!(p, arena.transformations, doc.n_transformations, d);
        } else if p.keyword(b"decision") {
            let name = p.ident()?;
            p.expect_byte(b'(')?;
            let param_name = p.ident()?;
            p.expect_byte(b':')?;
            let input_type = p.ty()?;
            p.expect_byte(b')')?;
            p.arrow()?;
            let output_type = p.ty()?;
            p.expect_byte(b'{')?;
            let first = doc.n_rules;
            let mut default = Span::default();
            let mut seen_default = false;
            while !p.eat_byte(b'}') {
                if p.keyword(b"when") {
                    let when = p.expr_until_arrow()?;
                    p.arrow()?;
                    let result = p.expr_until(b';')?;
                    p.expect_byte(b';')?;
                    push!(p, arena.rules, doc.n_rules, RuleDecl { when, result });
                } else if p.keyword(b"default") {
                    p.once(&mut seen_default)?;
                    p.arrow()?;
                    default = p.expr_until(b';')?;
                    p.expect_byte(b';')?;
                } else {
                    return p.err(PlanErrorKind::UnknownDeclaration);
                }
            }
            if default.is_empty() {
                return p.err(PlanErrorKind::MissingClause);
            }
            push!(
                p,
                arena.decisions,
                doc.n_decisions,
                DecisionDecl {
                    name,
                    param_name,
                    input_type,
                    output_type,
                    first_rule: first as u16,
                    n_rules: (doc.n_rules - first) as u16,
                    default,
                }
            );
        } else if p.keyword(b"resource") {
            let d = parse_resource(&mut p, arena, &mut doc)?;
            push!(p, arena.resources, doc.n_resources, d);
        } else if p.keyword(b"import") {
            let name = p.qname()?;
            p.expect_byte(b'@')?;
            let digest = p.sha256_pin()?;
            p.expect_byte(b';')?;
            push!(p, arena.imports, doc.n_imports, ImportDecl { name, digest });
        } else if p.keyword(b"pipeline") {
            let d = parse_pipeline(&mut p, arena, &mut doc)?;
            push!(p, arena.pipelines, doc.n_pipelines, d);
        } else if p.keyword(b"aggregation") {
            let d = parse_aggregation(&mut p, arena, &mut doc)?;
            push!(p, arena.aggregations, doc.n_aggregations, d);
        } else if p.keyword(b"map") {
            let d = parse_map(&mut p)?;
            push!(p, arena.maps, doc.n_maps, d);
        } else if p.keyword(b"entry") {
            let name = p.ident()?;
            p.expect_byte(b'=')?;
            let pipeline = p.ident()?;
            p.expect_byte(b';')?;
            push!(
                p,
                arena.entries,
                doc.n_entries,
                EntryDecl { name, pipeline }
            );
        } else if p.keyword(b"provenance") {
            p.once(&mut seen_provenance)?;
            if !p.keyword(b"revision") {
                return p.err(PlanErrorKind::UnknownDeclaration);
            }
            doc.provenance_revision = p.string()?;
            if !p.keyword(b"toolchain") {
                return p.err(PlanErrorKind::UnknownDeclaration);
            }
            doc.provenance_toolchain = p.string()?;
            p.expect_byte(b';')?;
        } else {
            return p.err(PlanErrorKind::UnknownDeclaration);
        }
    }
    // Nothing may follow the plan's closing brace. Without this, a document
    // with junk appended parses as though the junk were not there — so a file
    // and that file plus arbitrary trailing bytes would seal to the SAME
    // digests, and a content digest would no longer identify one source.
    p.ws();
    if p.peek().is_some() {
        return p.err(PlanErrorKind::TrailingInput);
    }
    check_unique_names(src, arena, &doc)?;
    Ok(doc)
}

/// Refuse two artefact declarations of any kind sharing a name, and two
/// entries sharing one. A stage names its target by bare symbol, so a name
/// declared twice would resolve to whichever lookup ran first — and the
/// sealed Plan would carry two refs under one name.
fn check_unique_names(src: &[u8], arena: &PlanArena, doc: &Doc) -> Result<(), PlanError> {
    // Plain matches, not a table of closures: a PIC module cannot hold a
    // vtable or pointer table, so each kind is reached through code.
    let count = |k: usize| match k {
        0 => doc.n_expressions,
        1 => doc.n_transformations,
        2 => doc.n_decisions,
        3 => doc.n_maps,
        4 => doc.n_aggregations,
        _ => doc.n_pipelines,
    };
    let name = |k: usize, i: usize| match k {
        0 => arena.expressions[i].name,
        1 => arena.transformations[i].name,
        2 => arena.decisions[i].name,
        3 => arena.maps[i].name,
        4 => arena.aggregations[i].name,
        _ => arena.pipelines[i].name,
    };
    for ka in 0..6 {
        for ia in 0..count(ka) {
            let a = name(ka, ia).of(src);
            for kb in ka..6 {
                let from = if kb == ka { ia + 1 } else { 0 };
                for ib in from..count(kb) {
                    let b = name(kb, ib);
                    if b.of(src) == a {
                        return Err(PlanError {
                            kind: PlanErrorKind::DuplicateName,
                            offset: b.start as usize,
                        });
                    }
                }
            }
        }
    }
    for ia in 0..doc.n_entries {
        for ib in ia + 1..doc.n_entries {
            if arena.entries[ib].name.of(src) == arena.entries[ia].name.of(src) {
                return Err(PlanError {
                    kind: PlanErrorKind::DuplicateName,
                    offset: arena.entries[ib].name.start as usize,
                });
            }
        }
    }
    Ok(())
}

/// `IDENT '.' IDENT` — a parameter's field, as two spans.
fn param_field(p: &mut P) -> Result<(Span, Span), PlanError> {
    let a = p.ident()?;
    p.expect_byte(b'.')?;
    let b = p.ident()?;
    Ok((a, b))
}

/// The `map` declaration (see [`MapDecl`]). Clauses may come in any order;
/// `over`, `count` and `when` are each required exactly once.
fn parse_map(p: &mut P) -> Result<MapDecl, PlanError> {
    let mut d = MapDecl {
        name: p.ident()?,
        ..MapDecl::default()
    };
    p.expect_byte(b'(')?;
    d.param_name = p.ident()?;
    p.expect_byte(b':')?;
    d.param_type = p.ty()?;
    p.expect_byte(b')')?;
    p.arrow()?;
    d.result_type = p.ty()?;
    p.expect_byte(b'{')?;
    let (mut over, mut count, mut when) = (false, false, false);
    while !p.eat_byte(b'}') {
        if p.keyword(b"over") {
            p.once(&mut over)?;
            (d.over_param, d.over) = param_field(p)?;
            if !p.keyword(b"as") {
                return p.err(PlanErrorKind::MissingClause);
            }
            d.elem_name = p.ident()?;
            p.expect_byte(b':')?;
            d.elem_type = p.ty()?;
            if !p.keyword(b"max") {
                return p.err(PlanErrorKind::MissingClause);
            }
            d.max = p.int_in(1, u8::MAX as i64)?;
            p.expect_byte(b';')?;
        } else if p.keyword(b"count") {
            p.once(&mut count)?;
            for k in 0..3 {
                if k > 0 {
                    p.expect_byte(b',')?;
                }
                (d.count_params[k], d.counts[k]) = param_field(p)?;
            }
            p.expect_byte(b';')?;
        } else if p.keyword(b"when") {
            p.once(&mut when)?;
            d.when = p.expr_until(b';')?;
            p.expect_byte(b';')?;
        } else {
            return p.err(PlanErrorKind::UnknownDeclaration);
        }
    }
    if !over || !count || d.when.is_empty() {
        return p.err(PlanErrorKind::MissingClause);
    }
    Ok(d)
}

/// `NAME '(' PARAM ':' TYPE ')' '->' TYPE BODY` — expression and transformation.
/// An expression or transformation. `guards` is the arena a transformation's
/// `requires` and `ensures` names are pushed to; `None` for an expression,
/// which takes neither.
fn parse_fn(p: &mut P, guards: Option<(&mut PlanArena, &mut Doc)>) -> Result<FnDecl, PlanError> {
    let name = p.ident()?;
    p.expect_byte(b'(')?;
    let param_name = p.ident()?;
    p.expect_byte(b':')?;
    let param_type = p.ty()?;
    p.expect_byte(b')')?;
    p.arrow()?;
    let result_type = p.ty()?;
    let (mut first_guard, mut n_requires, mut n_ensures) = (0u16, 0u16, 0u16);
    if let Some((arena, doc)) = guards {
        first_guard = doc.n_args as u16;
        for (word, n) in [
            (b"requires".as_slice(), &mut n_requires),
            (b"ensures", &mut n_ensures),
        ] {
            if !p.keyword(word) {
                continue;
            }
            loop {
                let g = p.ident()?;
                push!(p, arena.args, doc.n_args, g);
                *n += 1;
                if !p.eat_byte(b',') {
                    break;
                }
            }
        }
    }
    let body = p.body()?;
    Ok(FnDecl {
        name,
        param_name,
        param_type,
        result_type,
        body,
        first_guard,
        n_requires,
        n_ensures,
    })
}

/// `resource NAME [required] ;` or `resource NAME [required] { rclause* }`.
fn parse_resource(
    p: &mut P,
    arena: &mut PlanArena,
    doc: &mut Doc,
) -> Result<ResourceDecl, PlanError> {
    // An IDENT, as an effect names it (`@name.operation`).
    let name = p.ident()?;
    let required = p.keyword(b"required");
    let mut d = ResourceDecl {
        name,
        required,
        first_op: doc.n_resource_ops as u16,
        ..ResourceDecl::default()
    };
    if p.eat_byte(b';') {
        return Ok(d);
    }
    p.expect_byte(b'{')?;
    d.contract = true;
    let mut seen_kind = false;
    while !p.eat_byte(b'}') {
        if p.keyword(b"kind") {
            p.once(&mut seen_kind)?;
            let w = p.ident()?;
            let word = w.of(p.s);
            d.kind = match resource_kind(word) {
                Some(n) => n,
                None => {
                    p.i = w.start as usize;
                    return p.err(PlanErrorKind::UnknownResourceKind);
                }
            };
            p.expect_byte(b';')?;
        } else if p.keyword(b"operation") {
            let name = p.ident()?;
            let method = p.ident()?;
            let request = p.ty()?;
            p.arrow()?;
            let response = p.ty()?;
            let raw = p.keyword(b"raw");
            p.expect_byte(b';')?;
            push!(
                p,
                arena.resource_ops,
                doc.n_resource_ops,
                ResourceOpDecl {
                    name,
                    method,
                    request,
                    response,
                    raw,
                }
            );
            d.n_ops += 1;
        } else {
            return p.err(PlanErrorKind::UnknownDeclaration);
        }
    }
    // A contract states what the resource is and at least one operation.
    if !seen_kind || d.n_ops == 0 {
        return p.err(PlanErrorKind::MissingClause);
    }
    Ok(d)
}

fn parse_pipeline(
    p: &mut P,
    arena: &mut PlanArena,
    doc: &mut Doc,
) -> Result<PipelineDecl, PlanError> {
    let name = p.ident()?;
    p.expect_byte(b'(')?;
    let port_name = p.ident()?;
    p.expect_byte(b':')?;
    let input_type = p.ty()?;
    p.expect_byte(b')')?;
    p.arrow()?;
    let output_type = p.ty()?;
    p.expect_byte(b'{')?;

    let first = doc.n_stages;
    let mut return_stage = Span::default();
    let mut seen_return = false;
    while !p.eat_byte(b'}') {
        if p.keyword(b"call") {
            let sname = p.ident()?;
            p.expect_byte(b'=')?;
            let artefact = p.qname()?;
            p.expect_byte(b'(')?;
            let arg_first = doc.n_args;
            if !p.eat_byte(b')') {
                loop {
                    let a = p.ident()?;
                    push!(p, arena.args, doc.n_args, a);
                    if p.eat_byte(b',') {
                        continue;
                    }
                    p.expect_byte(b')')?;
                    break;
                }
            }
            let on_failure = if p.keyword(b"else") {
                p.ident()?
            } else {
                Span::default()
            };
            p.expect_byte(b';')?;
            push!(
                p,
                arena.stages,
                doc.n_stages,
                StageDecl {
                    kind: STAGE_CALL,
                    name: sname,
                    target: artefact,
                    operation: Span::default(),
                    arg0: Span::default(),
                    first_arg: arg_first as u16,
                    n_args: (doc.n_args - arg_first) as u16,
                    on_failure,
                }
            );
        } else if p.keyword(b"effect") {
            let sname = p.ident()?;
            p.expect_byte(b'=')?;
            p.expect_byte(b'@')?;
            let resource = p.ident()?;
            let operation = if p.eat_byte(b'.') {
                p.ident()?
            } else {
                Span::default()
            };
            p.expect_byte(b'(')?;
            let arg = p.ident()?;
            p.expect_byte(b')')?;
            p.expect_byte(b';')?;
            push!(
                p,
                arena.stages,
                doc.n_stages,
                StageDecl {
                    kind: STAGE_EFFECT,
                    name: sname,
                    target: resource,
                    operation,
                    arg0: arg,
                    first_arg: 0,
                    n_args: 0,
                    on_failure: Span::default(),
                }
            );
        } else if p.keyword(b"return") {
            p.once(&mut seen_return)?;
            return_stage = p.ident()?;
            p.expect_byte(b';')?;
        } else {
            return p.err(PlanErrorKind::UnknownDeclaration);
        }
    }
    if return_stage.is_empty() {
        return p.err(PlanErrorKind::MissingClause);
    }
    Ok(PipelineDecl {
        name,
        port_name,
        input_type,
        output_type,
        first_stage: first as u16,
        n_stages: (doc.n_stages - first) as u16,
        return_stage,
    })
}

fn parse_aggregation(
    p: &mut P,
    arena: &mut PlanArena,
    doc: &mut Doc,
) -> Result<AggregationDecl, PlanError> {
    let name = p.ident()?;
    p.expect_byte(b'(')?;
    let param_name = p.ident()?;
    p.expect_byte(b':')?;
    let input_type = p.ty()?;
    p.expect_byte(b')')?;
    p.arrow()?;
    let output_type = p.ty()?;
    p.expect_byte(b'{')?;

    let first = doc.n_operators;
    let mut d = AggregationDecl {
        name,
        param_name,
        input_type,
        output_type,
        first_op: first as u16,
        ..Default::default()
    };
    // One flag per clause that may appear once: key, event_time, window,
    // lateness, horizon, lanes, emit, trigger.
    let mut seen = [false; 8];
    // A pane holds one collection cell: see `TooManyCollections`.
    let mut has_collection = false;
    while !p.eat_byte(b'}') {
        if p.keyword(b"key") {
            p.once(&mut seen[0])?;
            d.key = p.expr_until(b';')?;
            p.expect_byte(b';')?;
        } else if p.keyword(b"event_time") {
            p.once(&mut seen[1])?;
            d.event_time = p.expr_until(b';')?;
            p.expect_byte(b';')?;
        } else if p.keyword(b"window") {
            p.once(&mut seen[2])?;
            if p.keyword(b"tumbling") {
                d.window_kind = WINDOW_TUMBLING;
                d.window_size_ms = p.int_in(1, i64::MAX)?;
            } else if p.keyword(b"sliding") {
                d.window_kind = WINDOW_SLIDING;
                d.window_size_ms = p.int_in(1, i64::MAX)?;
                let at = p.i;
                d.window_step_ms = p.int_in(1, i64::MAX)?;
                // Every instant in some window.
                if d.window_step_ms > d.window_size_ms {
                    p.i = at;
                    return p.err(PlanErrorKind::WindowShape);
                }
            } else if p.keyword(b"rolling") {
                d.window_kind = WINDOW_ROLLING;
                d.window_size_ms = p.int_in(1, i64::MAX)?;
                if !p.keyword(b"events") {
                    return p.err(PlanErrorKind::UnknownDeclaration);
                }
                d.window_events = p.int_in(1, u32::MAX as i64)? as u32;
            } else {
                return p.err(PlanErrorKind::UnknownDeclaration);
            }
            p.expect_byte(b';')?;
        } else if p.keyword(b"lateness") {
            p.once(&mut seen[3])?;
            d.lateness_ms = p.int_in(0, i64::MAX)?;
            p.expect_byte(b';')?;
        } else if p.keyword(b"horizon") {
            p.once(&mut seen[4])?;
            d.horizon_ms = p.int_in(0, i64::MAX)?;
            p.expect_byte(b';')?;
        } else if p.keyword(b"trigger") {
            p.once(&mut seen[7])?;
            if p.keyword(b"continuous") {
                d.trigger_kind = TRIGGER_CONTINUOUS;
            } else if p.keyword(b"count") {
                d.trigger_kind = TRIGGER_COUNT;
                d.trigger_count = p.int_in(1, u32::MAX as i64)? as u32;
            } else if p.keyword(b"events") {
                d.trigger_kind = TRIGGER_EVENTS;
                d.trigger_count = p.int_in(1, u32::MAX as i64)? as u32;
            } else {
                return p.err(PlanErrorKind::UnknownDeclaration);
            }
            p.expect_byte(b';')?;
        } else if p.keyword(b"lanes") {
            p.once(&mut seen[5])?;
            d.max_lanes = p.int_in(1, u32::MAX as i64)? as u32;
            p.expect_byte(b';')?;
        } else if p.keyword(b"operator") {
            let oname = p.ident()?;
            p.expect_byte(b'=')?;
            let op = parse_opkind(p)?;
            if matches!(op.0, AGG_DISTINCT | AGG_TOPK | AGG_QUANTILE) {
                if has_collection {
                    return p.err(PlanErrorKind::TooManyCollections);
                }
                has_collection = true;
            }
            let filter = if p.keyword(b"where") {
                p.expr_until(b';')?
            } else {
                Span::default()
            };
            p.expect_byte(b';')?;
            push!(
                p,
                arena.operators,
                doc.n_operators,
                OperatorDecl {
                    name: oname,
                    kind: op.0,
                    param: op.1,
                    selector: op.2,
                    filter,
                }
            );
        } else if p.keyword(b"emit") {
            p.once(&mut seen[6])?;
            d.emit = p.expr_until(b';')?;
            p.expect_byte(b';')?;
        } else {
            return p.err(PlanErrorKind::UnknownDeclaration);
        }
    }
    if !seen[2] || !seen[5] || d.key.is_empty() || d.event_time.is_empty() || d.emit.is_empty() {
        return p.err(PlanErrorKind::MissingClause);
    }
    // A rolling window answers each event once, and for good: nothing to fire
    // early, and no closed window to correct. Its operators fold the events
    // it keeps, which have no collection cell.
    if d.window_kind == WINDOW_ROLLING && (seen[4] || seen[7] || has_collection) {
        return p.err(PlanErrorKind::RollingWindow);
    }
    d.n_ops = (doc.n_operators - first) as u16;
    Ok(d)
}

/// `(kind, param, selector)`.
fn parse_opkind(p: &mut P) -> Result<(u8, u32, Span), PlanError> {
    if p.keyword(b"count") {
        return Ok((AGG_COUNT, 0, Span::default()));
    }
    for (kw, kind) in [
        (b"sum".as_slice(), AGG_SUM),
        (b"avg".as_slice(), AGG_AVG),
        (b"min".as_slice(), AGG_MIN),
        (b"max".as_slice(), AGG_MAX),
        (b"distinct".as_slice(), AGG_DISTINCT),
    ] {
        if p.keyword(kw) {
            p.expect_byte(b'(')?;
            let sel = p.expr_until(b')')?;
            p.expect_byte(b')')?;
            return Ok((kind, 0, sel));
        }
    }
    for (kw, kind) in [
        (b"topk".as_slice(), AGG_TOPK),
        (b"quantile".as_slice(), AGG_QUANTILE),
    ] {
        if p.keyword(kw) {
            p.expect_byte(b'(')?;
            // TOPK's k is 1..=65535, the `u16` the execution container
            // carries; QUANTILE's permille is 0..=1000.
            let n = if kind == AGG_TOPK {
                p.int_in(1, u16::MAX as i64)?
            } else {
                p.int_in(0, 1000)?
            } as u32;
            p.expect_byte(b',')?;
            let sel = p.expr_until(b')')?;
            p.expect_byte(b')')?;
            return Ok((kind, n, sel));
        }
    }
    p.err(PlanErrorKind::UnknownOperator)
}

/// Map a byte offset to a 1-based (line, column) for error display.
pub fn plan_line_col(src: &[u8], offset: usize) -> (usize, usize) {
    let mut line = 1usize;
    let mut col = 1usize;
    let end = offset.min(src.len());
    let mut i = 0;
    while i < end {
        if src[i] == b'\n' {
            line += 1;
            col = 1;
        } else {
            col += 1;
        }
        i += 1;
    }
    (line, col)
}
