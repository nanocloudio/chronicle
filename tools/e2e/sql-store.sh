#!/usr/bin/env bash
# A PLAN STORING IN A DATABASE, live: `chronicle graph` lowers
# examples/authoring/process_order.plan onto Lattice's `pg_client`, and the
# graph runs exactly as it was printed against Lattice's own store
# (examples/sql_store/).
#
# The plan's `put` is a `raw` operation, so the statement it builds is the
# whole request and the answer's text a whole field. What is asserted is the
# acknowledgement, byte for byte, and what the store then holds, read back over
# a connection of this script's own.
. "$(dirname "$0")/../lib.sh"
modules_ready || { no sql-store "fluxor modules build failed"; finish; exit; }

mkdir -p "$E2E_GEN"
build_graph packaging/applet/chronicle/linux.yaml || { no sql-store "cli build"; finish; exit; }
PG_PORT=$(free_port)
DOC=$(xxd -p examples/authoring/process_order.plan | tr -d '\n')
APP=$E2E_GEN/orders.yaml
run_text "" 10 -- graph "$DOC" process linux \
  "orders_store,pg,pg_client,0.0.1,,authority=127.0.0.1:$PG_PORT;user=app;database=orders" --stdio >"$APP"

STORE=$(mktemp -d)
store_log=$E2E_GEN/store.log
if ! start_graph examples/sql_store/linux.yaml \
     "s|default: 15432|default: $PG_PORT|" "s|default: kv|default: $STORE|"; then
  no sql-store "store graph build failed"; rm -rf "$STORE"; finish; exit
fi
sql() { python3 tools/support/pg_query.py "$PG_PORT" "$@" 2>>"$store_log"; }
for _ in $(seq 1 60); do
  sql "CREATE TABLE routes (order_id TEXT PRIMARY KEY, kind INT)" && break
  sleep 0.5
done

# order(id, units) -> its record; ack(id, route) -> the acknowledgement's. The
# id is a Python literal, so a test can write any character into it.
record() {
  python3 - "$@" <<'PY'
import ast, struct, sys
def frame(fields):
    out = bytes([len(fields)])
    for n, ty, v in fields:
        out += struct.pack('<BBH', n, ty, len(v)) + v
    return out
def text(n, v): return (n, 0, v.encode())
def number(n, v): return (n, 1, struct.pack('<q', v))
kind, ident, value = sys.argv[1], ast.literal_eval(sys.argv[2]), int(sys.argv[3])
if kind == 'order':
    total = (3, 2, frame([number(1, value)]))
    print(frame([text(1, ident), text(2, 'c-1'), total]).hex())
else:
    print(frame([text(1, ident), number(2, value)]).hex())
PY
}

if ! build_graph "$APP"; then
  no sql-store "the printed graph does not build: $(head -1 "$APP")"
else
  stores() { # <what> <id literal> <units> <route>
    local got want
    got=$(run_hex "$(record order "$2" "$3")" 5)
    want=$(record ack "$2" "$4")
    [ "$got" = "$want" ] && ok "$1" || no sql-store "$1: want $want, got '$got'"
  }
  stores "an order is stored and acknowledged with its route" "'o-1'" 500 0
  stores "the same order again is acknowledged again" "'o-1'" 1500 1
  stores "a quote in an order's id stays data" "\"o'); DROP TABLE routes; --\"" 1500 1

  rows=$(sql "SELECT order_id, kind FROM routes ORDER BY order_id")
  want=$(printf "o'); DROP TABLE routes; --\t1\no-1\t1")
  [ "$rows" = "$want" ] && ok "the store holds each order once, as sent" \
    || no sql-store "rows: want '$want', got '$rows'"

  # `pg_client` refuses a statement holding a NUL. The refusal's text is an
  # answer too, and the plan's guard on the status is what stops it.
  got=$(run_hex "$(record order "'o\\0x'" 500)" 5)
  [ -z "$got" ] && ok "an order the store refused is not acknowledged" \
    || no sql-store "a refused order answered '$got'"
fi

reap_graph "$GRAPH_PID"
rm -rf "$STORE"
finish
