#!/bin/sh
set -e

RST_PORTS_RULE_MARK="openflux-rst"
ADDRESSES="13.143.65.15 13.143.65.27"

ensure() {
    if ! iptables -C "$@" 2>/dev/null; then
        iptables -A "$@"
    fi
}

for addr in $ADDRESSES; do
    while iptables -C OUTPUT -p tcp -s "$addr" --tcp-flags RST RST -m comment --comment "$RST_PORTS_RULE_MARK" -j DROP 2>/dev/null; do
        iptables -D OUTPUT -p tcp -s "$addr" --tcp-flags RST RST -m comment --comment "$RST_PORTS_RULE_MARK" -j DROP
    done
    ensure OUTPUT -p tcp -s "$addr" --tcp-flags RST RST -m mark ! --mark 0x2547 -m comment --comment "$RST_PORTS_RULE_MARK" -j DROP
    ensure OUTPUT -p icmp -s "$addr" --icmp-type port-unreachable -m comment --comment "$RST_PORTS_RULE_MARK" -j DROP
done
