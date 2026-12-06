#!/usr/bin/env bash
# Shared functions for ops/baseline/collect.sh, compare.sh and their tests.
# Every function reads stdin and writes stdout unless noted.

# redact_text: masks credentials in text/YAML before anything is written.
#  1. user:pass@ in URLs      -> REDACTED@
#  2. any key containing token -> key: REDACTED
#  3. any line matching password|secret|key= (case-insensitive)
#     -> leading whitespace/dash kept, rest replaced by REDACTED-LINE
redact_text() {
    perl -pe '
        s{(://)[^/@\s]+@}{${1}REDACTED@}g;
        s{^(\s*-?\s*["\x27]?[\w.-]*token[\w.-]*["\x27]?\s*[:=]).*$}{$1 REDACTED}i;
        s{^(\s*-?\s*).*(?:password|secret|key=).*$}{${1}REDACTED-LINE}i;
    '
}

# redact_json: string values matching the pattern become "REDACTED";
# object keys get the matching part replaced with REDACTED. Output: jq -S.
redact_json() {
    jq -S 'walk(
        if type == "object" then
            with_entries(.key |= gsub("password|secret|key="; "REDACTED"; "i"))
        elif type == "string" and test("password|secret|key="; "i") then
            "REDACTED"
        else . end)'
}

# strip_conf: drops comments and blank lines, collapses whitespace.
strip_conf() {
    grep -vE '^[[:space:]]*(#|$)' | awk '{$1 = $1; print}' || true
}

# norm_nats_streams: input = one `nats stream info --json` document per line.
norm_nats_streams() {
    jq -s 'map({key: .config.name, value: {
        created: .created,
        config: .config,
        cluster: {
            name: .cluster.name,
            raft_group: .cluster.raft_group,
            peers: ([.cluster.leader] + [.cluster.replicas[]?.name] | map(select(. != null)) | sort)
        }}}) | from_entries'
}

# norm_pgbackrest: input = `pgbackrest info --output=json`.
norm_pgbackrest() {
    jq '[.[] | {
        name: .name,
        cipher: .cipher,
        status: {code: .status.code, message: .status.message},
        repo: [.repo[] | {key: .key, cipher: .cipher, status: .status}],
        db: [.db[] | {id: .id, "system-id": ."system-id", version: .version}]
    }]'
}

# norm_etcd_members: input = k3s /db/info JSON.
norm_etcd_members() {
    jq '.members | map({name, peerURLs, clientURLs}) | sort_by(.name)'
}

# hosts_state_entry HOST: input = output of remote hosts-state script
# (sections "## files", "## procs", "## listen"); output = {HOST: {...}}.
hosts_state_entry() {
    jq -R -s --arg host "$1" '
        split("\n") | map(select(length > 0)) as $lines
        | reduce $lines[] as $l ({sec: null, out: {files: [], procs: [], listen: []}};
            if ($l | startswith("## ")) then .sec = ($l | ltrimstr("## "))
            elif .sec != null then .out[.sec] += [$l]
            else . end)
        | {($host): ({reachable: true} + .out)}'
}

# apply_exceptions EXCEPTIONS_FILE REL_PATH: filters stdin, removing lines
# that match any ERE listed for REL_PATH. Format: "<rel-path>\t<ERE>".
apply_exceptions() {
    local file=$1 rel=$2 path ere
    local -a eres=()
    if [[ -n $file ]]; then
        while IFS=$'\t' read -r path ere; do
            [[ -z $path || $path == \#* ]] && continue
            [[ $path == "$rel" ]] && eres+=("$ere")
        done < "$file"
    fi
    if ((${#eres[@]} == 0)); then
        cat
        return
    fi
    local args=()
    for ere in "${eres[@]}"; do args+=(-e "$ere"); done
    grep -vE "${args[@]}" || true
}
