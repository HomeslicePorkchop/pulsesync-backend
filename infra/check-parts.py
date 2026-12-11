#!/usr/bin/env python3
"""Checks the data and app parts' VM configs fit together (#176): `make parts-check`.

Renders compose.data.yml with compose.data-vm.yml and compose.app.yml with
compose.app-vm.yml, with documentation addresses for the VMs, and checks:

- the data VM publishes only the data stores the app VMs use and
  Prometheus (for the sim VM), only on DATA_BIND_IP, and only Grafana on
  127.0.0.1 (an allowlist, so a newly published service fails until it's
  added here);
- every name and port an app VM's services use (Kafka's brokers, the
  Sentinels, the TimescaleDB nodes) is mapped to the data VM and is where the
  data VM publishes that container, at the port it listens on or advertises;
- each Redis server and Sentinel listens on the port REDIS_PORTS gives it,
  and the local stack's services use those ports too;
- an app VM runs only Kong, redis-ratelimit and the five services, one copy
  each, publishes only Kong's proxy and status ports (the status port for
  the load balancer's health check, #180, and the data VM's Prometheus),
  the services' metrics ports, and ingest's and the API's proxy ports for
  the other app VM's Kong (#198), on APP_BIND_IP; gives Kong the other app
  VM's address; and waits for no data service;
- the data VM's Prometheus scrapes those ports at app-1 and app-2, which it
  maps to APP_1_IP and APP_2_IP, with the same jobs and ports as the local
  stack's compose-DNS jobs (#178).

Settings come from infra/.env (or PARTS_CHECK_ENV_FILE), as for make up.
"""
import json
import os
import re
import subprocess
import sys
from urllib.parse import urlsplit

INFRA = os.path.dirname(os.path.abspath(__file__))
DATA_IP = "192.0.2.10"
APP_IP = "192.0.2.20"
PEER_IP = "192.0.2.21"
APP_1_IP, APP_2_IP = "192.0.2.21", "192.0.2.22"
APP_SERVICES = {"ingest", "persist", "workers", "alerts", "api"}
# The proxy ports the other app VM's Kong reaches (#198).
PEER_PORTS = {"ingest": 8081, "api": 8082}
errors = []


def fail(msg):
    errors.append(msg)


def render(files, profiles, extra_env):
    env = dict(os.environ, **extra_env)
    # Nothing in the caller's environment may change which files, profiles
    # or settings are checked.
    for k in ("COMPOSE_FILE", "COMPOSE_PROFILES", "COMPOSE_ENV_FILES", "COMPOSE_PROJECT_NAME"):
        env.pop(k, None)
    env_file = os.environ.get("PARTS_CHECK_ENV_FILE", os.path.join(INFRA, ".env"))
    cmd = ["docker", "compose", "--env-file", env_file, "-p", "partscheck"]
    for f in files:
        cmd += ["-f", os.path.join(INFRA, f)]
    for p in profiles:
        cmd += ["--profile", p]
    cmd += ["config", "--format", "json"]
    out = subprocess.run(cmd, env=env, capture_output=True, text=True)
    if out.returncode != 0:
        sys.exit(f"{' '.join(cmd)} failed:\n{out.stderr}")
    return json.loads(out.stdout)["services"]


def published(svc):
    """(host_ip, published port, target port) for each published port."""
    return [(p.get("host_ip", ""), int(p["published"]), int(p["target"])) for p in svc.get("ports") or []]


def hostport(addr):
    host, _, port = addr.rpartition(":")
    return host, int(port)


local = render(["docker-compose.yml"], ["app", "init"], {})
data = render(["compose.data.yml", "compose.data-vm.yml"], ["init"],
              {"DATA_BIND_IP": DATA_IP, "APP_1_IP": APP_1_IP, "APP_2_IP": APP_2_IP})
app = render(["compose.app.yml", "compose.app-vm.yml"], ["app"], {"DATA_HOST_IP": DATA_IP, "APP_BIND_IP": APP_IP, "APP_PEER_IP": PEER_IP})

# What the data VM may publish: (service, address, container port). Only the
# data stores the app VMs use, at the ports they listen on (Kafka's EXTERNAL
# listener, 9094, on every node), Prometheus for the sim VM (#178), and
# Grafana on 127.0.0.1, for an SSH tunnel.
ALLOWED = {("kafka-1", DATA_IP, 9094), ("kafka-2", DATA_IP, 9094), ("kafka-3", DATA_IP, 9094),
           ("redis", DATA_IP, 6379), ("redis-replica", DATA_IP, 6380),
           ("redis-sentinel-1", DATA_IP, 26379), ("redis-sentinel-2", DATA_IP, 26380),
           ("redis-sentinel-3", DATA_IP, 26381),
           ("timescaledb-1", DATA_IP, 5432), ("timescaledb-2", DATA_IP, 5433),
           ("prometheus", DATA_IP, 9090), ("grafana", "127.0.0.1", 3000)}

# Where the data VM publishes each name the app VMs use: name -> port.
data_addr = {}
for name, svc in data.items():
    env = svc.get("environment") or {}
    for host_ip, pub, target in published(svc):
        if (name, host_ip, target) not in ALLOWED:
            fail(f"data VM: {name} publishes container port {target} at {host_ip or 'every address'}:{pub}, "
                 "which isn't one of the data stores the app VMs use (check-parts.py's ALLOWED)")
    if name.startswith("kafka-") and name != "kafka-init":
        adv = dict(re.findall(r"(\w+)://([^,]+)", env.get("KAFKA_ADVERTISED_LISTENERS", "")))
        h, p = hostport(adv.get("EXTERNAL", ":0"))
        pubs = [pub for ip, pub, t in published(svc) if ip == DATA_IP and t == 9094]
        if h != name or pubs != [p]:
            fail(f"data VM: {name} advertises EXTERNAL as {h}:{p} but publishes 9094 at {pubs}")
        data_addr[name] = p
    for key in ("REDIS_ANNOUNCE_HOST", "SENTINEL_ANNOUNCE_HOST"):
        if key in env:
            port = int(env["REDIS_PORT"])
            ports = dict(hostport(a) for a in env["REDIS_PORTS"].split(","))
            if ports.get(env[key]) != port:
                fail(f"{name}: REDIS_PORTS gives {env[key]} {ports.get(env[key])}, but REDIS_PORT is {port}")
            if (DATA_IP, port, port) not in published(svc):
                fail(f"data VM: {name} doesn't publish {port}:{port} on DATA_BIND_IP")
            data_addr[env[key]] = port
    if name.startswith("timescaledb-"):
        _, port = hostport(env["PATRONI_POSTGRESQL_LISTEN"])
        connect_host, connect_port = hostport(env["PATRONI_POSTGRESQL_CONNECT_ADDRESS"])
        if connect_port != port or (DATA_IP, port, port) not in published(svc):
            fail(f"data VM: {name} listens on {port} but connects at {connect_port} or doesn't publish {port}:{port}")
        data_addr[connect_host] = port

# The app VM.
expected = APP_SERVICES | {"kong", "redis-ratelimit"}
if set(app) != expected:
    fail(f"app VM runs {sorted(app)}, not {sorted(expected)}")
for name, svc in app.items():
    deps = set(svc.get("depends_on") or {})
    if deps - {"redis-ratelimit"} or (deps and name != "kong"):
        fail(f"app VM: {name} waits for {sorted(deps)}")
    if name in APP_SERVICES | {"kong"} and (svc.get("deploy") or {}).get("replicas") != 1:
        fail(f"app VM: {name} doesn't run one copy")
    pubs = published(svc)
    if name == "kong":
        # The proxy port, and the status port: the load balancer's health
        # check (#180) and the data VM's Prometheus (#178).
        if sorted((ip, p, t) for ip, p, t in pubs if t == 8100) != [(APP_IP, 8100, 8100)] or \
                sorted((ip, t) for ip, _, t in pubs if t != 8100) != [(APP_IP, 8000)]:
            fail(f"app VM: kong publishes {pubs}, not 8000 and 8100 on APP_BIND_IP")
        if (svc.get("environment") or {}).get("KONG_LB_HOST") != "":
            fail("app VM: kong still trusts an lb container")
        # The other app VM, whose ingest and API it falls back to (#198).
        if (svc.get("environment") or {}).get("KONG_PEER_HOST") != PEER_IP:
            fail("app VM: kong isn't given the other app VM's address as KONG_PEER_HOST")
    elif name in APP_SERVICES:
        # Its metrics port, and for ingest and the API their proxy port, for
        # the other app VM's Kong (#198); all on APP_BIND_IP, unmoved.
        want = 1 + (name in PEER_PORTS)
        if len(pubs) != want or any(ip != APP_IP or p != t for ip, p, t in pubs) or \
                (name in PEER_PORTS and PEER_PORTS[name] not in [t for _, _, t in pubs]):
            fail(f"app VM: {name} publishes {pubs}, not just its metrics port"
                 f"{' and ' + str(PEER_PORTS[name]) if name in PEER_PORTS else ''} on APP_BIND_IP")
    elif pubs:
        fail(f"app VM: {name} publishes {pubs}")
    if name not in APP_SERVICES:
        continue
    env = svc["environment"]
    hosts = dict(h.split("=", 1) if "=" in h else h.split(":", 1) for h in svc.get("extra_hosts") or [])
    used = [hostport(a) for a in env["KAFKA_BROKERS"].split(",")]
    used += [hostport(a) for a in env.get("REDIS_SENTINEL_ADDRS", "").split(",") if a]
    url = urlsplit(env["DATABASE_URL"])
    used += [hostport(a) for a in url.netloc.rpartition("@")[2].split(",")]
    for h, p in used:
        if hosts.get(h) != DATA_IP:
            fail(f"app VM: {name} reaches {h}, which isn't mapped to DATA_HOST_IP")
        if data_addr.get(h) != p:
            fail(f"app VM: {name} uses {h}:{p}, but the data VM publishes {h} at {data_addr.get(h)}")

# An app VM must never need a data-tier secret: check-app-vm.sh refuses to
# start one that holds any, and app-env.sh copies only what the app files
# name.
with open(os.path.join(INFRA, "check-app-vm.sh")) as f:
    m = re.search(r'data_secrets="([^"]*)"', f.read())
data_secrets = set(m.group(1).split()) if m else set()
if not data_secrets:
    fail("couldn't find data_secrets in check-app-vm.sh")
app_named = set()
for fname in ("compose.app.yml", "compose.app-vm.yml"):
    with open(os.path.join(INFRA, fname)) as f:
        named = set(re.findall(r"\$\{([A-Z0-9_]+)", f.read()))
    app_named |= named
    for k in sorted(named & data_secrets):
        fail(f"{fname} names {k}, a data-tier secret an app VM refuses to hold (check-app-vm.sh)")
# And the list stays complete: every secret .env.example has (generated, a
# password or a URL) is either one the app part uses or on that list, so a
# new data-tier secret can't be missed by check-app-vm.sh.
with open(os.path.join(INFRA, ".env.example")) as f:
    for line in f:
        m = re.match(r"\s*([A-Z0-9_]+)=(.*)", line)
        if not m:
            continue
        key, value = m.group(1), m.group(2).strip()
        if value == "generate" or key.endswith(("_PASSWORD", "_URL")):
            if key not in app_named and key not in data_secrets:
                fail(f".env.example's {key} is neither used by the app part nor in check-app-vm.sh's data_secrets")

# Prometheus (#178): on the data VM, scrape/vms.yml's targets at app-1 and
# app-2, which it maps to the app VMs; locally, scrape/local.yml's
# compose-DNS jobs. Same jobs and ports, and each is a port the app VMs
# publish for that service.
def mounted(svc, target):
    for v in svc.get("volumes") or []:
        if v.get("target") == target:
            return os.path.basename(v.get("source", ""))
    return None


def job_blocks(fname):
    """Each job in a scrape file: name -> the text of its block."""
    with open(os.path.join(INFRA, "prometheus", "scrape", fname)) as f:
        text = f.read()
    return {b.split("\n", 1)[0].strip(): b for b in re.split(r"\n  - job_name: ", text)[1:]}


def jobs(fname, pattern):
    return {name: sorted(set(int(p) for p in re.findall(pattern, block)))
            for name, block in job_blocks(fname).items()}


if mounted(data["prometheus"], "/etc/prometheus/scrape/apps.yml") != "vms.yml":
    fail("data VM: Prometheus doesn't mount prometheus/scrape/vms.yml as its app jobs")
if mounted(local["prometheus"], "/etc/prometheus/scrape/apps.yml") != "local.yml":
    fail("local: Prometheus doesn't mount prometheus/scrape/local.yml as its app jobs")
prom_hosts = dict(h.split("=", 1) if "=" in h else h.split(":", 1) for h in data["prometheus"].get("extra_hosts") or [])
if prom_hosts.get("app-1") != APP_1_IP or prom_hosts.get("app-2") != APP_2_IP:
    fail(f"data VM: Prometheus maps app-1/app-2 to {prom_hosts}, not APP_1_IP and APP_2_IP")
vm_jobs = jobs("vms.yml", r'"app-[12]:(\d+)"')
local_jobs = jobs("local.yml", r"port: (\d+)")
local_jobs.pop("lb", None)
if set(vm_jobs) != APP_SERVICES | {"kong"}:
    fail(f"scrape/vms.yml has jobs {sorted(vm_jobs)}, not Kong and the five services")
if set(local_jobs) != set(vm_jobs):
    fail(f"scrape/local.yml has jobs {sorted(local_jobs)} (lb aside), scrape/vms.yml {sorted(vm_jobs)}")
vm_blocks = job_blocks("vms.yml")
for name, ports in vm_jobs.items():
    if local_jobs.get(name) != ports or len(ports) != 1:
        fail(f"scrape/vms.yml's {name} job scrapes {ports}, scrape/local.yml's {local_jobs.get(name)}")
        continue
    for vm in ("app-1", "app-2"):
        if f'"{vm}:{ports[0]}"' not in vm_blocks[name]:
            fail(f"scrape/vms.yml's {name} job doesn't scrape {vm}")
    if name in app and (APP_IP, ports[0], ports[0]) not in published(app[name]):
        fail(f"data VM scrapes {name} at {ports[0]}, which the app VMs don't publish")

# The local stack: the services use each Redis and TimescaleDB name at the
# port its container listens on.
for name in APP_SERVICES:
    env = local[name]["environment"]
    url = urlsplit(env["DATABASE_URL"])
    used = [hostport(a) for a in url.netloc.rpartition("@")[2].split(",")]
    used += [hostport(a) for a in env.get("REDIS_SENTINEL_ADDRS", "").split(",") if a]
    for h, p in used:
        if data_addr.get(h) != p:
            fail(f"local: {name} uses {h}:{p}, but it listens on {data_addr.get(h)}")

if errors:
    sys.exit("\n".join(errors))
print(f"data and app parts fit together: {len(data)} data services, {len(app)} app services")
