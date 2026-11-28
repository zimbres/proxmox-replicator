#!/usr/bin/env python3
"""Boot a disposable clone of an enrolled receiver's committed replica."""

import argparse
import fcntl
import json
import os
from pathlib import Path
import re
import socket
import subprocess
import sys


NAME = re.compile(r"[A-Za-z0-9][A-Za-z0-9_.+-]{0,62}")
RELATIONSHIP = re.compile(r"[A-Za-z0-9][A-Za-z0-9_-]{0,63}")
GENERATION = re.compile(r"[a-f0-9]{64}")
SLOT = re.compile(r"(?:scsi|sata|virtio|ide)[0-9]+")
NIC = re.compile(r"net(?:[0-9]|[1-9][0-9])")
MAC = re.compile(r"(?:[0-9a-fA-F]{2}:){5}[0-9a-fA-F]{2}")


def require(condition, message):
    if not condition:
        raise RuntimeError(message)


def command(*args):
    return subprocess.run(
        args, check=True, stdout=subprocess.PIPE, text=True, timeout=120
    ).stdout.strip()


def query(path, *options):
    return json.loads(command("pvesh", "get", path, "--output-format", "json", *options))


def properties(value):
    entries = [item.partition("=") for item in value.split(",")]
    require(all(key and sep and val for key, sep, val in entries), "invalid NIC property")
    result = {key: val for key, _, val in entries}
    require(len(result) == len(entries), "duplicate NIC property")
    addresses = [key for key, val in result.items() if MAC.fullmatch(val)]
    require(len(addresses) == 1, "each NIC must contain exactly one explicit MAC address")
    result[addresses[0]] = result[addresses[0]].lower()
    return result


def parse_network(values):
    network = {}
    for item in values:
        key, _, value = item.partition("=")
        require(NIC.fullmatch(key) and key not in network, "invalid or duplicate NIC slot")
        require(0 < len(value) <= 1024 and not any(c in value for c in "\r\n\0"), "invalid NIC configuration")
        nic = properties(value)
        if "bridge" in nic:
            command("ip", "link", "show", "dev", nic["bridge"])
        network[key] = value
    return network


def prepare(state, job, storage, slot):
    require(not (state / (".purge-intent-" + job)).exists(), "relationship purge is in progress")
    enrollment = json.loads((state / ".enrollments.json").read_text())
    vm = enrollment.get(job)
    require(type(vm) is int and 100 <= vm <= 999999999, "relationship has no destination VM enrollment")
    catalog = json.loads((state / ".lvm.json").read_text())
    vg, pool, owner = (catalog[key] for key in ("VG", "Pool", "Owner"))
    require(all(NAME.fullmatch(part) for part in (vg, pool, owner)), "invalid LVM catalog identity")
    layout = query("/storage/" + storage)
    require(
        (layout.get("type"), layout.get("vgname"), layout.get("thinpool")) == ("lvmthin", vg, pool),
        "Proxmox storage does not match the receiver thin pool",
    )

    generation = (state / job / "HEAD").read_text().strip()
    require(GENERATION.fullmatch(generation), "invalid committed generation")
    current = state / job / generation
    name = owner + "_" + generation
    origin = Path("/dev") / vg / name
    require(os.readlink(current / "disk.raw") == str(origin), "committed disk path differs from the catalog")
    inventory = json.loads(command(
        "lvs", "--reportformat", "json", "-o", "lv_name,lv_uuid,pool_lv,lv_attr,lv_tags", vg
    ))
    volumes = {entry["lv_name"]: entry for report in inventory["report"] for entry in report["lv"]}
    require(volumes.get(pool, {}).get("lv_uuid") == catalog["PoolUUID"], "receiver thin pool UUID changed")
    volume = volumes.get(name, {})
    require(
        volume.get("lv_uuid") == (current / "lv.uuid").read_text().strip()
        and volume.get("pool_lv") == pool
        and volume.get("lv_attr", "").startswith("Vr")
        and owner in {tag.strip() for tag in volume.get("lv_tags", "").split(",")},
        "committed disk ownership, UUID or read-only permission could not be verified",
    )
    clone = f"vm-{vm}-disk-0"
    require(clone not in volumes, f"destination volume {clone} already exists")
    node = socket.gethostname().split(".")[0]
    require(NAME.fullmatch(node), "invalid Proxmox node name")
    path = f"/nodes/{node}/qemu/{vm}"
    config = query(path + "/config", "--current", "1")
    description = config.get("description", "")
    require(f"replication-owner: {owner} {job}" in description.splitlines(), "destination VM ownership differs")
    require(not any(
        line.strip().startswith(("replica-generation:", "replica-recovery-", "replica-emergency-generation:"))
        for line in description.splitlines()
    ), "destination already has recovery markers")
    require(
        config.get("onboot") in (None, False, 0, "0")
        and config.get("template") in (None, False, 0, "0")
        and not config.get("lock"),
        "destination VM must be unlocked with autostart disabled",
    )
    for key in config:
        require(
            not SLOT.fullmatch(key)
            and not key.startswith(("unused", "net", "hostpci", "usb", "virtiofs"))
            and key not in ("args", "hookscript", "efidisk0", "tpmstate0"),
            f"destination is not an isolated diskless standby ({key})",
        )
    pending = query(path + "/pending")
    require(isinstance(pending, list) and not any(
        "pending" in item or item.get("delete") not in (None, False, 0, "0", "false") for item in pending
    ), "destination has pending configuration")
    resources = query("/cluster/ha/resources")
    require(isinstance(resources, list) and not any(item["sid"] == f"vm:{vm}" for item in resources),
            "destination VM is managed by HA")
    require(query(path + "/status/current").get("status") == "stopped", "destination VM must be stopped")
    digest = config.get("digest")
    require(digest, "destination config digest is unavailable")
    return vm, path, generation, origin, clone, f"{storage}:{clone}", digest, description


def recover(args, network):
    vm, path, generation, origin, clone, reference, digest, description = prepare(
        args.state, args.job, args.storage, args.slot
    )
    print(f"{args.job}: generation {generation}, destination VM {vm}, boot slot {args.slot}", flush=True)
    print("Network interfaces: " + (", ".join(sorted(network)) if network else "none"), flush=True)
    if not args.execute:
        print("Preview only. No changes made.")
        return
    command("lvcreate", "--snapshot", "--permission", "rw", "--name", clone, str(origin))
    command("lvchange", "-ay", "-K", str(origin.parent / clone))
    marker = "replica-emergency-generation: " + generation
    update = ["qm", "set", str(vm), "--digest", digest, "--" + args.slot, reference,
              "--boot", "order=" + args.slot, "--description", description + "\n" + marker]
    for key, value in sorted(network.items()):
        update.extend(("--" + key, value))
    command(*update)
    actual = query(path + "/config", "--current", "1")
    require(
        actual.get(args.slot, "").split(",")[0] == reference and actual.get("boot") == "order=" + args.slot
        and marker in actual.get("description", "").splitlines(),
        "destination boot disk could not be verified",
    )
    installed = {key: properties(value) for key, value in actual.items() if NIC.fullmatch(key)}
    require(installed == {key: properties(value) for key, value in network.items()}, "destination NICs differ")
    require(query(path + "/status/current").get("status") == "stopped", "destination VM state changed")
    command("qm", "start", str(vm))
    require(query(path + "/status/current").get("status") == "running", "destination did not report running")
    print(f"Destination VM {vm} is running. Keep the source fenced and the receiver stopped until reconciliation.")


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("job", help="enrolled relationship, for example vm1001")
    parser.add_argument("--slot", required=True, help="original boot disk slot, for example scsi0")
    parser.add_argument("--storage", default="local-lvm")
    parser.add_argument("--state", type=Path, default=Path("/opt/proxmox-replicator/state"))
    parser.add_argument("--net", action="append", default=[], metavar="NET0=CONFIG",
                        help="repeat for each original NIC, including its explicit MAC")
    parser.add_argument("--execute", action="store_true", help="clone the disk and start the destination")
    parser.add_argument("--confirm-fenced", metavar="JOB", help="confirm the original host is fenced")
    args = parser.parse_args()
    try:
        require(os.geteuid() == 0, "run on the destination Proxmox host as root")
        require(RELATIONSHIP.fullmatch(args.job) and SLOT.fullmatch(args.slot) and NAME.fullmatch(args.storage),
                "invalid relationship, storage ID or disk slot")
        require(not args.execute or args.confirm_fenced == args.job, "--execute requires --confirm-fenced matching JOB")
        network = parse_network(args.net)
        if args.execute:
            # Match the receiver's exclusive store lock. An active receiver must be stopped first.
            with (args.state / ".lock").open("rb") as lock:
                try:
                    fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
                except BlockingIOError as exc:
                    raise RuntimeError("receiver store is busy; stop the receiver before emergency recovery") from exc
                recover(args, network)
        else:
            recover(args, network)
    except (OSError, ValueError, KeyError, RuntimeError, subprocess.SubprocessError) as err:
        print(f"Emergency recovery stopped: {err}", file=sys.stderr)
        if args.execute:
            print("Inspect the destination disk and VM state before retrying. Keep the source fenced.", file=sys.stderr)
        return 1
    return 0


if __name__ == "__main__":
    sys.exit(main())
