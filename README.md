# Proxmox LVM-Thin Replicator

The Go agents can seed and incrementally replicate **one immutable disk snapshot** to a Linux target over mutual-TLS gRPC. The source accepts raw images and Linux thin snapshot block devices. The target supports private raw images or native LVM-Thin volumes. It records durable transfer checkpoints and verifies the full reconstructed image before publishing it.

![Image](./assets/image.png)

## Build and test

Use Go 1.27.4 or newer. Run the full test suite on Linux.

```sh
go test ./...
go vet ./...
go build -o repl-agent ./cmd/repl-agent
go build -o repl-verify ./cmd/repl-verify
```

## Replicate a disk

Provision a private CA and issue separate certificates. The source certificate needs client-auth usage and the target certificate needs server-auth usage. Set each agent's peer name to the DNS SAN on the other agent's certificate. The target process serves one configured relationship. Use an existing private directory on a local Linux filesystem with space for full disk images.

On the target:

```sh
mkdir -m 0700 /srv/repl-vm100
./repl-agent target -listen 10.0.0.20:7443 -store /srv/repl-vm100 \
  -relationship vm100 -ca ca.pem -cert target.pem -key target.key \
  -peer-name source.example
```

On the source, use an immutable base snapshot for the seed. The command prints the committed generation ID.

```sh
./repl-agent sync -target 10.0.0.20:7443 -relationship vm100 \
  -source base.raw -ca ca.pem -cert source.pem -key source.key \
  -peer-name target.example
```

For an increment, keep the previous source snapshot and its committed ID. Read both snapshots logically by passing `-base base.raw -base-id "$BASE_ID"`, or supply compact XML produced by `thin_delta` from a reserved metadata root. The XML should compare immutable snapshots from the same disk lineage with the same virtual size.

```sh
./repl-agent sync -target 10.0.0.20:7443 -relationship vm100 \
  -source /dev/testvg/newer -base-id "$BASE_ID" \
  -thin-delta delta.xml -old-thin-id 2 -new-thin-id 3 \
  -ca ca.pem -cert source.pem -key source.key -peer-name target.example
```

Re-run the identical command with the same immutable inputs after an interruption. The target returns the last durable checkpoint for the same manifest. After a successful commit, the generation ID is recorded in `<store>/<relationship>/HEAD`, and the image is at `<store>/<relationship>/<id>/disk.raw`. Preserve committed images as read-only recovery inputs.

The wire format is a versioned gRPC service with JSON messages, gzip compression and SHA-256 checksums. Each increment still hashes the whole source and verifies the whole target image. The default raw-file backend copies the target base.

### Native LVM-Thin target

Start the target on Linux with `-lvm-vg <vg> -lvm-pool <pool>` and an empty, private, durable catalog directory. The target needs permission to run LVM commands. Use a dedicated replica pool. The 85% data and metadata admission threshold checks pool pressure at the start of a transfer. Monitor pool consumption during transfers and provision headroom for concurrent writes and retained snapshots.

The catalog binds the pool UUID and records each managed LV's UUID. A seed creates a new thin LV, and an increment stages a writable thin snapshot of the committed baseline. After verification the target makes the new LV read-only before publishing it. In this mode `disk.raw` is a symlink to the managed block device. Use native LVM settings or raw-file reflink settings in a given catalog. Existing raw-image histories continue to use their original catalog.

### Target storage controls

- The receiver keeps only the current committed generation by default (`-retain 1`). Use `-retain 3` to keep the head and its two most recent committed ancestors, or `-retain 0` to keep all committed generations.
- `-staging-ttl 30m` expires unfinished generations by their last durable progress, and admits one new staging generation against the current head at a time. Set the TTL above the longest plausible pause between durable acknowledgments. Zero disables the policy.
- `-require-reflink` requests Linux copy-on-write file cloning for incremental staging. An increment fails if the backing filesystem cannot clone its baseline. An existing committed image remains available. Verify clone support on the intended filesystem before enabling the flag.

Retention and expiry can delete data when enabled. Keep the recovery inputs you need in independent storage and copy a recovery image out of the catalog before booting it. Maintenance runs at target startup, before admitting a new generation, and once per minute while it is running.

### Production release gates

The lab work covers a stopped single-disk source, direct TLS transfer, and a manual isolated recovery boot. A production release still requires:

1. A Proxmox-integrated live capture barrier with watchdog cleanup, configuration capture, and consistent multi-disk commit.
2. Restart and power-loss qualification of native thin-LV staging and catalog reconciliation, plus sustained pool-capacity testing.
3. An automatic 60-second controller that coalesces missed runs and reports recovery-point age from capture time.
4. Fencing integrated with promotion and verified across source loss and network partitions.
5. Capacity and failure testing at the intended workload, including disk and metadata exhaustion, host restarts between durable writes and commit, and recovery under sustained writes.

## Verify a real LVM-Thin delta locally

Supply the same two immutable source snapshots. Materialize the base snapshot as a raw image and pass the new snapshot as a raw image or read-only block device.

```sh
./repl-verify -base base.raw -source /dev/testvg/newer -delta delta.xml \
  -base-id 2 -new-id 3 -out reconstructed.raw
```

The verifier compares every logical byte and publishes to a new output path only if verification succeeds. Use a private directory on a filesystem that supports hard links. For this standalone verifier, unmapped source ranges must read as zero.

The optional `TestLabThinDeltaTransport` integration test takes `REPL_LAB_BASE`, `REPL_LAB_NEW`, `REPL_LAB_DELTA`, `REPL_LAB_BASE_ID` and `REPL_LAB_NEW_ID`. It exercises a seed and a thin-metadata increment over mTLS and then compares the committed target image with the newer snapshot. Set `REPL_LAB_TARGET_VG` and `REPL_LAB_TARGET_POOL` to a disposable pool to exercise native staging and retention.

## Install on Proxmox VE

Build on a workstation and copy the two Linux binaries, `configs/` directory, and `scripts/emergency-start.py` to a staging directory on each host. Go is required on the build machine only. The Proxmox hosts use their existing systemd, Proxmox tools, and LVM utilities.

```sh
CGO_ENABLED=0 GOOS=linux GOARCH=amd64 go build -trimpath -o repl-agent ./cmd/repl-agent
CGO_ENABLED=0 GOOS=linux GOARCH=amd64 go build -trimpath -o repl-verify ./cmd/repl-verify
```

On both hosts, run as root from the staging directory:

```sh
umask 077
install -d -m 0700 /opt/proxmox-replicator /opt/proxmox-replicator/state /opt/proxmox-replicator/tls
install -m 0755 repl-agent repl-verify /opt/proxmox-replicator/
```

### Destination receiver

Install the receiver's server certificate and key in `/opt/proxmox-replicator/tls`. Install a client CA bundle containing the issuers of **both** the transfer and recovery client certificates. The server certificate needs server-auth usage, and each client certificate needs client-auth usage and its own DNS SAN. Set the two peer names in `receiver.env` to the corresponding client DNS SANs. Set the LVM volume group, thin pool, and Proxmox storage ID to the actual destination storage.

```sh
install -m 0600 configs/receiver.env.example /opt/proxmox-replicator/receiver.env
install -m 0700 scripts/emergency-start.py /opt/proxmox-replicator/emergency-start.py
install -m 0644 configs/proxmox-replicator-receiver.service /etc/systemd/system/
editor /opt/proxmox-replicator/receiver.env
systemctl daemon-reload
systemctl enable --now proxmox-replicator-receiver.service
systemctl is-enabled proxmox-replicator-receiver.service
systemctl is-active proxmox-replicator-receiver.service
journalctl -u proxmox-replicator-receiver.service -n 30 --no-pager
```

The unit enables receiver-managed enrollment and retains one committed replica per relationship by default. Set `REPL_ALLOW_PURGE=true` if console operators should be able to permanently purge managed recovery points.

### Source console

Install the source and target Proxmox API trust anchors, the CA that issued the receiver's server certificate, the transfer and recovery client certificates and keys, and the console's web certificate and key. Edit `web.json` with the actual API URLs, node names, receiver address, receiver certificate DNS SAN, public console URL, and operator accounts. The public URL must match the address operators use to open the console. The browser must trust the console certificate. Set the source token file only if scheduled replication is needed. Token files contain `user@realm!tokenid=secret` and should be readable only by root.

```sh
install -m 0600 configs/console.env.example /opt/proxmox-replicator/console.env
install -m 0600 configs/web.example.json /opt/proxmox-replicator/web.json
install -m 0644 configs/proxmox-replicator-console.service /etc/systemd/system/
editor /opt/proxmox-replicator/console.env /opt/proxmox-replicator/web.json
systemctl daemon-reload
systemctl enable --now proxmox-replicator-console.service
systemctl is-enabled proxmox-replicator-console.service
systemctl is-active proxmox-replicator-console.service
journalctl -u proxmox-replicator-console.service -n 30 --no-pager
```

When moving an existing installation, wait for operations to finish and stop the old processes before copying their `state` and `tls` directories. Preserve the receiver's catalog and thin pool, the source's `web.json`, any approved snapshot inputs, and the stored job settings. Rewrite absolute paths that pointed to the old installation, including paths in saved profiles. Start the receiver first, then the console, and verify both are enabled before archiving the old installs.

### Console configuration

The console authenticates explicitly permitted `user@realm` accounts against the source Proxmox API. The browser receives an opaque session cookie. The current sign-in flow requires a completed native password login and does not support interactive MFA or SSO. Source API actions use the operator's ticket. The target token requires `Sys.Audit` at `/` for HA preflight, plus `VM.Audit` and `VM.PowerMgmt` on the nominated target VMs and `VM.Config.Network` on the test VM. Grant `SDN.Use` on each bridge or VNet configured on that test VM. For a local bridge such as `vmbr0`, use `/sdn/zones/localnetwork/vmbr0`. The source operator needs `Sys.Audit` at `/` and audit/power management on the source VM. Limit token permissions to the required resources.

Keep the node API endpoints, token files, trusted receiver identity, and operator allowlist in the service bootstrap configuration. The console stores job settings in its state directory. Existing static profiles migrate when activated and can be edited in the console. The example's top-level `Receiver` object supplies the transfer connection for new jobs. With enrollment enabled, the recovery client enrolls exact VM mappings. A standalone receiver without managed enrollment can instead authorize a comma-separated list with `-relationship`.

Read-only LVM-Thin snapshot devices can be entered directly. Files and thin-delta XML must be under the optional, operator-controlled `SnapshotDirectory`; keep the directory under host-administrator control and those inputs immutable for transfers. Thin snapshot origins must belong to the configured source VM. File inputs are trusted operator-provisioned copies.

For receiver-managed recovery, put `"AgentRecovery": true` in the console's bootstrap config and use the receiver's explicit `-recovery-vms vm1001=100001 -recovery-storage local-lvm -recovery-peer-name recovery.example` configuration. The receiver must run on the destination Proxmox node with native LVM storage. The mapping is checked in addition to the receiver's mTLS allowlist. Configure `RecoveryCertificate` and `RecoveryKey` for the separate recovery client on the console. Keep both identities behind the source server; the ordinary transfer certificate cannot start a VM. For newly enrolled jobs in this mode, the receiver creates the stopped destination itself. On planned failover it clones the current committed LVM disk, validates and attaches it, and starts the destination only after the source console confirms source shutdown. The receiver checks that the target bridges exist before source shutdown. At planned failover it copies the source NIC settings, including their MAC addresses, verifies the applied settings, and then starts the destination. It refuses to overwrite an existing unrelated VM or disk. The native target API token isn't used to allocate, stage, or start these VMs.

To enroll jobs directly from the console, enable `-allow-enrollment` on the receiver and set `"ReceiverEnrollment": true` with `"AgentRecovery": true` on the console. The separately authenticated recovery client submits an exact relationship and unused VM ID on **Create replication**. The receiver checks its inventory and stores the mapping durably. New jobs require no receiver flag edits or restarts. The transfer certificate cannot enroll jobs or start VMs. Existing explicit mappings can coexist during migration. Purging a dynamically enrolled job releases its mapping while preserving its existing destination VM.

### Replication and recovery actions

After a completed receiver-managed failover, **Fail back to source** requires the job ID and explicit consent to discard destination writes. It shuts down the destination, removes the promoted recovery clone and copied NICs, then starts the source from its original disk. Forward replication becomes available once the source is running and the receiver verifies that the destination is back in standby.

- **Create replication** takes the source and destination VM IDs and derives the relationship ID from the source (for example, `vm1001`). The receiver must authorize it. Creation provisions a stopped destination VM shell with no NICs. Grant the target token `VM.Allocate`, `VM.Audit`, and the configuration privileges needed for the copied fields (`VM.Config.Options`, `VM.Config.CPU`, `VM.Config.Memory`, `VM.Config.HWType`, and `VM.Config.Disk`) on the exact destination VM path. With receiver-managed recovery enabled, the receiver attaches the disk during planned failover. Legacy profiles still require a pre-staged disk. **Replicate now** takes and activates a native disk-only Proxmox snapshot, transfers it, tracks the verified baseline, and retires older snapshots it created. Existing profiles can opt in with **Manage snapshots automatically**. The first automated run uses the existing committed source snapshot as its baseline, when present. Existing snapshots that were created manually are preserved. The console operator needs `VM.Snapshot` on the source VM in addition to audit access. This workflow supports one LVM-Thin disk.
- **Check status** reads the target agent's actual committed generation and the source VM's power state. Operation status, committed generation, and logs stream to an open dashboard automatically.
- **Replication schedule** starts recurring incremental runs for a managed job after its first manual replication. Set the interval in minutes or use 0 to turn it off. Scheduled runs use a source API token loaded from the optional `Source.TokenFile` bootstrap setting. Grant that token `VM.Audit` and `VM.Snapshot` on the exact source VM paths. Scheduled runs wait until the console is idle and skip blocked or incomplete jobs. The next due time is saved when a replication starts, including a manual run.
- **Delete replication** permanently purges an idle job, its receiver generations, and source snapshots owned by the job, then frees the ID for a fresh seed. Existing VMs and manually created source snapshots are preserved. The target must opt in with `-allow-purge` and an explicit relationship allowlist. Retry an incomplete purge from the same job. Older archived jobs can still be restored or explicitly purged from **Deleted replications**.
- **Run isolated test** uses a distinct pre-staged target test VM. The console sets `link_down=1` on every virtual NIC and reads the configuration back before boot. Pending VM configuration changes, unsupported passthrough devices, and hooks block the test. **Stop test VM** leaves the NICs disconnected.
- **Test failover** is available with receiver-managed recovery. It boots a disposable clone of the committed replica on the stopped, diskless destination VM with networking disconnected. The receiver waits up to 90 seconds for the QEMU guest agent to respond, then stops the test VM and removes its clone. The console allows replication again once cleanup is confirmed.
- **Live failover** is a planned operation. It checks that both VMs have HA and autostart disabled, gracefully shuts down the source, confirms it is stopped, and then starts the staged recovery VM. It blocks forward replication once cutover begins. If the shutdown task ends in failure and the console confirms that the source is still running, it re-enables forward replication. With receiver-managed recovery, the receiver must first verify and remove its staged, unstarted disk clone. Arrange external source restart inhibition before cutover and confirm it in the UI.

Before either recovery action, stage a writable copy of the selected committed disk in the corresponding destination VM. Use separate VM-owned volumes for the recovery and test VMs. Preserve the committed disk read-only. Put `replica-generation: <committed generation ID>` on its own line in the destination VM notes. The console requires that marker to match the current target head. The marker is an operator attestation that the VM's disk was staged from that generation.

Live failover starts the selected existing recovery point. It does not take a final source capture or independently fence a failed host. Fully automatic capture and VM registration, atomic multi-disk recovery, and fencing against external restarts remain release gates.

### Emergency start without the source console

Use `/opt/proxmox-replicator/emergency-start.py` as root on the destination Proxmox host. It uses Python 3 and the destination's local Proxmox and LVM tools. The relationship must be enrolled with the receiver, have a committed replica, and map to a stopped, diskless standby VM. Keep a copy of the source VM's original boot slot and NIC strings accessible outside the source host.

First preview the selected generation. The example uses the `vm1001` relationship, the `local-lvm` storage, and the source VM's `scsi0` boot slot.

```sh
cd /opt/proxmox-replicator
./emergency-start.py vm1001 --slot scsi0 --storage local-lvm
```

Before executing, independently fence the source host so its VM cannot start, then stop the receiver. The script requires the receiver's exclusive catalog lock and explicit confirmation with the relationship ID. It verifies the committed disk's ownership and UUID, creates a writable thin clone, attaches it to the standby VM, and starts that VM. The committed disk remains read-only.

```sh
systemctl stop proxmox-replicator-receiver.service
./emergency-start.py vm1001 --slot scsi0 --storage local-lvm \
  --execute --confirm-fenced vm1001
```

The preceding command boots without NICs. To restore networking, add one `--net` argument per interface to the **same** recovery command. Use the saved NIC strings, including the exact MAC, bridge, and VLAN. These values are examples.

```sh
./emergency-start.py vm1001 --slot scsi0 --storage local-lvm \
  --net 'net0=virtio=BC:24:11:12:34:56,bridge=vmbr0,tag=20,firewall=1' \
  --execute --confirm-fenced vm1001
```

Emergency start is a manual promotion. Its marker identifies the disk for later reconciliation, and console-managed failback does not apply. Keep the source fenced and forward replication paused until you have reconciled any destination writes. If the script fails after creating a clone, inspect the VM configuration, disk, and power state before retrying. The script retains the clone for inspection.
