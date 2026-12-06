"""Sets etcd's users and turns its authentication on (#140), then exits.

Run by compose on every `up`, once the etcd nodes have started (it waits for
them to answer) and before the TimescaleDB nodes start. Anyone who can write
Patroni's keys can rewrite its config (pg_hba included), so only the patroni
user may, and only under Patroni's namespace; root may do anything. The
healthcheck user, which the etcd nodes' health check logs in as, has no role,
so it can do nothing. Safe to re-run: the patroni and healthcheck passwords
changed in infra/.env are set again, as kafka-init does for Kafka's users.

Uses etcd's JSON gateway with the standard library only: the etcd image has
no shell, so this runs in the TimescaleDB image.
"""

import base64
import json
import os
import sys
import time
import urllib.error
import urllib.request

HOSTS = ["etcd-1:2379", "etcd-2:2379", "etcd-3:2379"]
# How long to wait for an etcd node to answer: they've only just started.
WAIT_SECONDS = 120

# Patroni's keys: namespace /pulsesync/ in patroni.yml. "0" follows "/", so
# [PREFIX, PREFIX_END) is every key starting with PREFIX.
PREFIX = "/pulsesync/"
PREFIX_END = "/pulsesync0"


class EtcdError(Exception):
    pass


def call(path, body, token=None):
    """POSTs body to path on the first etcd node that can serve it.

    A node that's down or can't serve it yet (5xx: the cluster has no leader
    until the nodes have held an election, which can be after /version
    answers) is skipped; while every node is, the call is retried until
    WAIT_SECONDS pass. A refusal (4xx: a wrong password, say), which every
    node would repeat, fails at once.
    """
    data = json.dumps(body).encode()
    deadline = time.monotonic() + WAIT_SECONDS
    while True:
        for host in HOSTS:
            req = urllib.request.Request(f"http://{host}/v3/{path}", data=data, method="POST")
            req.add_header("Content-Type", "application/json")
            if token:
                req.add_header("Authorization", token)
            try:
                with urllib.request.urlopen(req, timeout=10) as resp:
                    return json.load(resp)
            except urllib.error.HTTPError as e:
                try:
                    msg = json.load(e).get("message", "")
                except ValueError:
                    msg = ""
                if e.code < 500:
                    raise EtcdError(msg or f"HTTP {e.code}") from None
                last = f"HTTP {e.code} {msg}"
            except OSError as e:
                last = e
        if time.monotonic() > deadline:
            raise EtcdError(f"no etcd node could serve {path} within {WAIT_SECONDS} s: {last}")
        time.sleep(1)


def wait_for_etcd():
    """Waits until an etcd node answers (/version needs no login)."""
    deadline = time.monotonic() + WAIT_SECONDS
    while True:
        for host in HOSTS:
            try:
                with urllib.request.urlopen(f"http://{host}/version", timeout=5):
                    return
            except OSError as e:
                last = e
        if time.monotonic() > deadline:
            raise EtcdError(f"no etcd node answered within {WAIT_SECONDS} s: {last}")
        time.sleep(1)


def b64(s):
    return base64.b64encode(s.encode()).decode()


def ignoring(fragment, path, body, token):
    """Calls path, treating an error containing fragment as success."""
    try:
        call(path, body, token)
    except EtcdError as e:
        if fragment not in str(e):
            raise


def set_user(name, password, role, token):
    """Adds user name, or sets its password, and grants it role if given."""
    try:
        call("auth/user/add", {"name": name, "password": password}, token)
    except EtcdError as e:
        if "already exists" not in str(e):
            raise
        call("auth/user/changepw", {"name": name, "password": password}, token)
    if role:
        ignoring("already", "auth/user/grant", {"user": name, "role": role}, token)


def main():
    root_pw = os.environ["ETCD_ROOT_PASSWORD"]
    patroni_pw = os.environ["ETCD_PATRONI_PASSWORD"]
    healthcheck_pw = os.environ["ETCD_HEALTHCHECK_PASSWORD"]
    if not root_pw or not patroni_pw or not healthcheck_pw:
        sys.exit("ETCD_ROOT_PASSWORD, ETCD_PATRONI_PASSWORD and ETCD_HEALTHCHECK_PASSWORD must be set")

    wait_for_etcd()
    # Once authentication is on, every change needs root's token; before,
    # none does.
    token = None
    try:
        token = call("auth/authenticate", {"name": "root", "password": root_pw})["token"]
    except EtcdError as e:
        if "authentication is not enabled" not in str(e):
            sys.exit(f"etcd-init: logging in to etcd as root failed: {e}")

    # root's role exists from the start, but not its user. Once it exists,
    # logging in above has shown its password is already root_pw, and
    # changing it would end the session in hand. So, unlike the others, root's
    # password can't be changed by editing infra/.env alone: see "TimescaleDB
    # failover" in infra/README.md.
    if token is None:
        set_user("root", root_pw, "root", token)
    ignoring("already exists", "auth/role/add", {"name": "patroni"}, token)
    call(
        "auth/role/grant",
        {"name": "patroni", "perm": {"permType": "READWRITE", "key": b64(PREFIX), "range_end": b64(PREFIX_END)}},
        token,
    )
    set_user("patroni", patroni_pw, "patroni", token)
    set_user("healthcheck", healthcheck_pw, None, token)
    call("auth/enable", {}, token)
    print("etcd-init: users set and authentication enabled")


if __name__ == "__main__":
    try:
        main()
    except EtcdError as e:
        sys.exit(f"etcd-init: {e}")
