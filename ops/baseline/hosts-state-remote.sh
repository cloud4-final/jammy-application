#!/usr/bin/env bash
# Runs on each host/VM over `ssh <host> bash -s`. No sudo. Prints three
# sorted sections: home entries (depth 2), names of processes alive >= 600 s
# (short-lived jobs such as ping or apt checks are not state), listeners.
set -u
echo '## files'
find "$HOME" -mindepth 1 -maxdepth 2 \( -path "$HOME/.cache" -o -path "$HOME/.cache/*" \) -prune -o -printf '%y %P\n' 2>/dev/null \
    | grep -vE ' (\.bash_history|\.lesshst|\.viminfo|\.sudo_as_admin_successful|\.wget-hsts|\.python_history|\.psql_history)$' \
    | LC_ALL=C sort
echo '## procs'
ps --ppid 2 -p 2 -N -o etimes=,comm= \
    | awk '$1 >= 600 { $1 = ""; sub(/^ /, ""); print }' \
    | grep -vxE 'sshd|sshd-session|sshd-auth|sudo|bash|sh|ps|sort|grep|find|ss|awk|sed|sleep|systemd|\(sd-pam\)|cron|timeout|fwupd|packagekitd' \
    | LC_ALL=C sort -u
echo '## listen'
# UDP sockets on Linux ephemeral ports (32768-60999) come and go (seen on jammy-b2);
# keep only the fixed ones (tailscale 41641, wireguard 51820/51821).
ss -H -ltnu | awk '{print $1, $5}' \
    | awk '{ n = split($2, a, ":"); p = a[n] + 0 }
           !($1 == "udp" && p >= 32768 && p <= 60999 && p != 41641 && p != 51820 && p != 51821)' \
    | LC_ALL=C sort -u
