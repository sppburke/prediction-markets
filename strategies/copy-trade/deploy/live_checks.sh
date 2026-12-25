#!/usr/bin/env bash
# Source this file. d3_v2_prearm is the last check before the owner arms an account for live trading. It only reads the
# values and receipts named below and returns 0 when all of them agree; strategies/copy-trade/docs/service-runbook.md "Live trading" says how to collect them.
#   variables: running_revision, verified_808_revision, requested_mode, effective_mode (both off),
#              router_operator (true), autoredeemer_operator (false), receipt_tx_hash
#   files:     onchain_readback, l2_readback (pUSD balance and allowances, from the chain and from the CLOB),
#              chain_readback, receipt_readback, finalized_readback, canonical_readback (Polygon RPC answers)
d3_v2_prearm() {
  [[ -n "$running_revision" && "$running_revision" == "$verified_808_revision" &&
     "$requested_mode" == off && "$effective_mode" == off &&
     "$router_operator" == true && "$autoredeemer_operator" == false ]] || return 1
  python3 -I - "$onchain_readback" "$l2_readback" "$chain_readback" "$receipt_readback" \
    "$finalized_readback" "$canonical_readback" "$receipt_tx_hash" <<'PY'
import json
import re
import sys

*paths, requested_hash = sys.argv[1:]
onchain, l2, chain, receipt, finalized, canonical = [
    json.load(open(path), parse_float=str) for path in paths
]
spenders = (
    "0xe111180000d2663c0091e4f400237545b87b996b",
    "0xe2222d279d744050d28e00520010520000310f59",
    "0xd91e80cf2e7be2e162c6513ced06f1dd0da35296",
    "0xe3333700ca9d93003f00f0f71f8515005f6c00aa",
)
balance = int(onchain["balance"])
for read in (onchain, l2):
    allowances = {address.lower(): int(amount) for address, amount in read["allowances"].items()}
    if int(read["balance"]) != balance or any(allowances[spender] < balance for spender in spenders):
        sys.exit("pUSD balance or allowance readback failed")
receipt, finalized, canonical = (response["result"] for response in (receipt, finalized, canonical))
height = int(receipt["blockNumber"], 16)
finalized_height = int(finalized["number"], 16)
hashes = (receipt.get("blockHash"), finalized.get("hash"), canonical.get("hash"))
block_hash, finalized_hash, canonical_hash = hashes
sys.exit(not (
    int(chain["result"], 16) == 137 and int(receipt["status"], 16) == 1
    and receipt.get("transactionHash") == requested_hash
    and all(isinstance(value, str) and re.fullmatch(r"0x[0-9a-f]{64}", value) for value in hashes)
    and height <= finalized_height and height == int(canonical["number"], 16)
    and block_hash == canonical_hash
    and (height < finalized_height or block_hash == finalized_hash)
))
PY
}
