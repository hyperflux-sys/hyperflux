#!/usr/bin/env python3
"""Reserve and launch a two-node Chameleon testbed with one command.

  chameleon.py up --days 2                           reserve now and launch
  chameleon.py up --days 2 --start "2026-12-20 14:00"   reserve for later; run the
                                                     same command then to launch
  chameleon.py status                                lease, nodes, SSH config
  chameleon.py extend --days 1                       move the end of the lease
  chameleon.py down                                  delete the nodes and lease
  chameleon.py available                             count free nodes by type

One lease holds two bare-metal nodes, a private VLAN and a public IP, so all of
them go away together. <name>-server and <name>-client each get:

  first NIC    sharednet1: SSH and Internet; the public IP is on the server
  second NIC   the private VLAN, for experiment traffic

Everything is found by --name; there is no local state. `up` can be rerun: it
keeps what exists and adds what is missing. Times are UTC. Setup (login and
packages) is in eval/common/testbeds/README.md, "Chameleon".
"""

import argparse
import ipaddress
import json
import socket
import sys
import time
from collections import Counter
from datetime import datetime, timedelta, timezone
from pathlib import Path

try:
    import openstack
    from keystoneauth1 import adapter
    from keystoneauth1.exceptions import ClientException
except ImportError:
    sys.exit("missing packages: run with ~/.venvs/chameleon/bin/python "
             "(eval/common/testbeds/README.md, \"Chameleon\")")

ROLES = ("server", "client")
DATE = "%Y-%m-%d %H:%M"


class Failed(Exception):
    """An expected problem, reported without a traceback."""


def note(message):
    print(f"[chameleon] {message}", file=sys.stderr, flush=True)


def now():
    return datetime.now(timezone.utc).replace(tzinfo=None)


def parse_time(text):
    """A time from the reservation API, e.g. 2026-12-19T18:00:00.000000."""
    return datetime.fromisoformat(text[:19])


def poll(what, check, timeout, interval=15):
    """Call check() every `interval` seconds until it returns something true."""
    deadline = time.monotonic() + timeout
    while not (result := check()):
        if time.monotonic() > deadline:
            raise Failed(f"timed out waiting for {what}; rerun to keep waiting")
        time.sleep(interval)
    return result


class Site:
    """One Chameleon site: compute and network through the SDK, leases (Blazar)
    through its REST API, which the SDK does not cover."""

    def __init__(self, site):
        self.cloud = openstack.connect(cloud=site)
        self.blazar = adapter.Adapter(
            self.cloud.session, service_type="reservation", interface="public",
            region_name=self.cloud.config.region_name)

    def find_lease(self, name):
        leases = [lease for lease in self.blazar.get("/leases").json()["leases"]
                  if lease["name"] == name and parse_time(lease["end_date"]) > now()]
        if len(leases) > 1:
            raise Failed(f"{len(leases)} current leases are named {name}; delete the extra ones")
        return leases[0] if leases else None

    def get_lease(self, name):
        lease = self.find_lease(name)
        if not lease:
            raise Failed(f"no current lease named {name}")
        return lease

    def servers(self, name):
        wanted = {f"{name}-{role}" for role in ROLES}
        return {s.name: s for s in self.cloud.compute.servers() if s.name in wanted}


def reservation_id(lease, resource_type):
    return next(r["id"] for r in lease["reservations"] if r["resource_type"] == resource_type)


# ── up ─────────────────────────────────────────────────────────────────

def create_lease(site, args):
    start = args.start or now()
    end = start + timedelta(days=args.days)
    note(f"reserving {len(ROLES)} {args.node_type} at {args.site}, "
         f"{start:{DATE}} to {end:{DATE}} UTC")
    return site.blazar.post("/leases", json={
        "name": args.name,
        "start_date": start.strftime(DATE),
        "end_date": end.strftime(DATE),
        "before_end_date": None,
        "events": [],
        "reservations": [
            {"resource_type": "physical:host", "min": len(ROLES), "max": len(ROLES),
             "hypervisor_properties": "",
             "resource_properties": json.dumps(["=", "$node_type", args.node_type])},
            {"resource_type": "network", "network_name": f"{args.name}-vlan",
             "network_description": "", "network_properties": "", "resource_properties": ""},
            {"resource_type": "virtual:floatingip", "amount": 1, "required_floatingips": [],
             "network_id": site.cloud.network.find_network("public", ignore_missing=False).id},
        ],
    }).json()["lease"]


def wait_for_lease(site, name):
    def active():
        lease = site.get_lease(name)
        if lease["status"] == "ERROR":
            raise Failed(f"lease {name} failed; remove it with: down")
        return lease if lease["status"] == "ACTIVE" else None
    return poll(f"lease {name}", active, timeout=600)


def ensure_key(site, path):
    """The site's name for this SSH public key, registering it if needed."""
    key = " ".join(path.expanduser().read_text().split()[:2])
    for pair in site.cloud.compute.keypairs():
        if pair.public_key and pair.public_key.split()[:2] == key.split():
            return pair.name
    note(f"registering SSH key {path}")
    return site.cloud.compute.create_keypair(name=path.stem, public_key=key).name


def ensure_vlan(site, name):
    """The reserved VLAN and one address on it per role. Chameleon's own subnet
    there has a gateway we may not remove; nodes on it get a second default
    route, which breaks SSH through sharednet1. So add a subnet without one."""
    neutron = site.cloud.network
    network = poll("the VLAN", lambda: neutron.find_network(f"{name}-vlan"), timeout=300)
    subnets = poll("its subnet", lambda: list(neutron.subnets(network_id=network.id)), timeout=300)
    subnet = next((subnet for subnet in subnets if not subnet.gateway_ip), None)
    if not subnet:
        subnet = neutron.create_subnet(
            name=f"{name}-experiment", network_id=network.id, ip_version=4,
            # Subnets on one network must share a pool.
            subnet_pool_id=subnets[0].subnet_pool_id, prefix_length=28,
            gateway_ip=None, is_dhcp_enabled=False)
    hosts = ipaddress.ip_network(subnet.cidr).hosts()
    return network, {role: str(next(hosts)) for role in ROLES}


def launch(site, lease, args):
    compute = site.cloud.compute
    image = site.cloud.image.find_image(args.image, ignore_missing=False)
    flavor = compute.find_flavor("baremetal", ignore_missing=False)
    key = ensure_key(site, args.key)
    shared = site.cloud.network.find_network("sharednet1", ignore_missing=False)
    vlan, addresses = ensure_vlan(site, args.name)

    def delete(server):
        compute.delete_server(server)
        compute.wait_for_delete(server, wait=600)

    def all_active():
        servers = site.servers(args.name)
        for role in ROLES:
            name = f"{args.name}-{role}"
            server = servers.get(name)
            if server and server.status == "ERROR":
                reason = (server.fault or {}).get("message", "no reason given")
                if "No valid host" not in reason:
                    raise Failed(f"{name} failed to launch: {reason}; rerun to replace it")
                note(f"{name}: node not ready, probably still being wiped after its last use; retrying")
                delete(server)
                server = None
            if not server:
                note(f"launching {name} ({args.image})")
                compute.create_server(
                    name=name, image_id=image.id, flavor_id=flavor.id, key_name=key,
                    # Networks map to NICs in this order.
                    networks=[{"uuid": shared.id}, {"uuid": vlan.id, "fixed_ip": addresses[role]}],
                    scheduler_hints={"reservation": reservation_id(lease, "physical:host")})
        return (len(servers) == len(ROLES)
                and all(server.status == "ACTIVE" for server in servers.values()))

    for server in site.servers(args.name).values():
        if server.status == "ERROR":
            delete(server)
    note("booting the nodes (bare metal, typically 10-20 minutes)")
    poll("the nodes", all_active, timeout=3600, interval=60)


def public_ip(site, lease):
    tag = f"reservation:{reservation_id(lease, 'virtual:floatingip')}"
    return next((ip for ip in site.cloud.network.ips() if tag in (ip.tags or [])), None)


def attach_public_ip(site, lease, name):
    ip = poll("the public IP", lambda: public_ip(site, lease), timeout=300)
    if not ip.port_id:
        server = site.servers(name)[f"{name}-server"]
        shared = site.cloud.network.find_network("sharednet1", ignore_missing=False)
        port = next(site.cloud.network.ports(device_id=server.id, network_id=shared.id))
        site.cloud.network.update_ip(ip, port_id=port.id)
    return ip.floating_ip_address


def ssh_answers(address):
    try:
        with socket.create_connection((address, 22), timeout=10) as connection:
            return connection.recv(4) == b"SSH-"
    except OSError:
        return False


def up(site, args):
    lease = site.find_lease(args.name)
    if lease:
        note(f"using the existing lease {args.name}; --days, --start and --node-type are ignored")
    else:
        lease = create_lease(site, args)
    if parse_time(lease["start_date"]) > now() + timedelta(minutes=2):
        note(f"reserved; run the same command after {lease['start_date'][:16]} UTC to launch")
        return
    lease = wait_for_lease(site, args.name)
    launch(site, lease, args)
    address = attach_public_ip(site, lease, args.name)
    poll(f"SSH on {address}", lambda: ssh_answers(address), timeout=900)
    status(site, args)


# ── other commands ─────────────────────────────────────────────────────

def status(site, args):
    lease = site.get_lease(args.name)
    end = parse_time(lease["end_date"])
    print(f"# lease {lease['name']}: {lease['status']}, {lease['start_date'][:16]} to "
          f"{end:{DATE}} UTC ({(end - now()).total_seconds() / 3600:.1f} h left)")
    servers = site.servers(args.name)
    for server in servers.values():
        print(f"# {server.name}: {server.status}")
    ip = public_ip(site, lease)
    if not ip or len(servers) < len(ROLES):
        return
    print("# for ~/.ssh/config:")
    for role in ROLES:
        name = f"{args.name}-{role}"
        fixed = [a["addr"] for a in servers[name].addresses.get("sharednet1", [])
                 if a.get("OS-EXT-IPS:type") == "fixed"]
        # Share one connection: the path to the site drops some SSH connections
        # when they are opened in quick succession.
        print(f"Host {name}\n  User cc\n  ControlMaster auto\n"
              f"  ControlPath ~/.ssh/cm-%C\n  ControlPersist 10m")
        if role == "server":
            print(f"  HostName {ip.floating_ip_address}")
        else:
            print(f"  HostName {fixed[0] if fixed else '(not assigned yet)'}\n"
                  f"  ProxyJump {args.name}-server")


def extend(site, args):
    lease = site.get_lease(args.name)
    end = parse_time(lease["end_date"]) + timedelta(days=args.days)
    site.blazar.put(f"/leases/{lease['id']}", json={"end_date": end.strftime(DATE)})
    note(f"lease {args.name} now ends {end:{DATE}} UTC")


def down(site, args):
    lease = site.find_lease(args.name)
    servers = site.servers(args.name)
    if not lease and not servers:
        note(f"nothing named {args.name}")
        return
    if not args.yes:
        print(f"This erases the disks of {', '.join(servers) or 'no nodes'} and ends lease {args.name}.")
        if input("Type the lease name to continue: ") != args.name:
            raise Failed("cancelled")
    for server in servers.values():
        site.cloud.compute.delete_server(server)
    for server in servers.values():
        site.cloud.compute.wait_for_delete(server, wait=600)
    if lease:
        site.blazar.delete(f"/leases/{lease['id']}")
    note(f"{args.name} deleted")


def available(site, args):
    start = args.start or now()
    end = start + timedelta(days=args.days)
    hosts = [h for h in site.blazar.get("/os-hosts").json()["hosts"]
             if str(h.get("reservable")) == "True" and str(h.get("disabled")) != "True"]
    busy = {str(a["resource_id"])
            for a in site.blazar.get("/os-hosts/allocations").json()["allocations"]
            for r in a["reservations"]
            if parse_time(r["start_date"]) < end and parse_time(r["end_date"]) > start}
    usable = Counter(h.get("node_type") for h in hosts)
    free = Counter(h.get("node_type") for h in hosts if str(h["id"]) not in busy)
    print(f"{args.site}, {start:{DATE}} to {end:{DATE}} UTC")
    for node_type in sorted(usable, key=str):
        print(f"  {str(node_type):28} {free[node_type]:3} free of {usable[node_type]}")


# ── command line ───────────────────────────────────────────────────────

def parse_args(argv=None):
    def days(text):
        value = float(text)
        if not 0 < value <= 7:
            raise argparse.ArgumentTypeError("Chameleon leases last at most 7 days")
        return value

    def start(text):
        try:
            return datetime.strptime(text, DATE)
        except ValueError:
            raise argparse.ArgumentTypeError('use "YYYY-MM-DD HH:MM", in UTC') from None

    parser = argparse.ArgumentParser(
        description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    commands = parser.add_subparsers(dest="command", required=True, metavar="COMMAND")

    def command(function, summary):
        sub = commands.add_parser(function.__name__, help=summary,
                                  formatter_class=argparse.ArgumentDefaultsHelpFormatter)
        sub.set_defaults(run=function)
        sub.add_argument("--site", default="uc", help="cloud name in clouds.yaml: uc, tacc, ...")
        if function is not available:
            sub.add_argument("--name", default="hyperflux", help="lease name and node name prefix")
        return sub

    sub = command(up, "reserve and launch the nodes")
    sub.add_argument("--days", type=days, default=1, help="lease length, up to 7")
    sub.add_argument("--start", type=start, help="UTC start time; now if omitted")
    sub.add_argument("--node-type", default="compute_cascadelake_r", help="see: available")
    sub.add_argument("--image", default="CC-Ubuntu24.04", help="Chameleon image name")
    sub.add_argument("--key", type=Path, default=Path("~/.ssh/id_ed25519.pub"),
                     help="SSH public key for the cc user")

    command(status, "show the lease, nodes and SSH config")
    command(extend, "move the end of the lease").add_argument(
        "--days", type=days, default=1, help="days to add")
    command(down, "delete the nodes and the lease").add_argument(
        "--yes", action="store_true", help="do not ask for confirmation")

    sub = command(available, "count free nodes by type")
    sub.add_argument("--days", type=days, default=1, help="how long they must be free")
    sub.add_argument("--start", type=start, help="UTC start time; now if omitted")
    return parser.parse_args(argv)


def main():
    args = parse_args()
    try:
        args.run(Site(args.site), args)
    except (Failed, ClientException, openstack.exceptions.SDKException) as error:
        detail = getattr(getattr(error, "response", None), "text", "")
        sys.exit(f"[chameleon] ERROR: {error}{' ' + detail[:500] if detail else ''}")


if __name__ == "__main__":
    main()
