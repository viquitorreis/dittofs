# Changelog

All notable changes to this project are documented in this file.

The format is based on [Keep a Changelog](https://keepachangelog.com/en/1.1.0/),
and this project adheres to [Semantic Versioning](https://semver.org/spec/v2.0.0.html).

> **This file does not cover every release.** It lapsed after 0.13.0 and was
> picked up again at 0.34.0, so the versions in between are documented only by
> their GitHub release pages, which are generated from commit history. The
> entries that were written during the gap are filed below under the version
> that actually shipped them. Nothing here has been reconstructed after the
> fact.

## [Unreleased]

### Added

- **The adapter reads each connection's records as framed byte streams.** A
  record is cut from a 4 KiB read buffer into its own receive buffer of the
  matching class, charged before its body is read; a fragmented record is
  charged once at the protocol's cap and read to its last fragment, at
  most the protocol's fragment cap; and the rest of a request, once its first
  byte has arrived, has
  `read_timeout` to arrive or the connection closes, the deadline resting
  while the receive charge waits. A record the peer cuts mid-stream is an
  unexpected end, told apart from a clean close between records.

- **The adapter sends each connection's replies through a bounded queue in
  gathered writes.** A worker hands its reply over without blocking; the
  reader stops reading the connection once 64 messages are held, so the
  client's TCP window pushes back. Queued replies go out framed in one
  `net.Buffers` write each, up to the protocol's record cap of bodies, each
  write bounded by `write_timeout`; a failed or late write closes the
  connection and releases everything queued.

- **A record that chains several requests is answered as one record.** Each
  member is decoded where the one before it points, admitted, run and
  answered in turn. A related member runs under the state the member before
  it left, and after a failure it is answered that status with no call. The
  replies are joined and wrapped once. They go out in more than one record
  only where the chain would otherwise wait on flow control or the reply
  pool while holding reply buffers, or would pass a quarter of the reply
  pool or the protocol's record cap, or where Unwrap refuses a member or its
  header fails to decode, whose refusal goes out in a record of its own; each
  such split is counted by its reason.

- **The request path is measurable, per protocol and per operation.** Prometheus
  now carries requests in flight, refusals and wire time by stage, replay hits,
  held requests and bytes, chain splits by reason, and per operation the
  routed counts, unmapped errors, status mappings, hold refusals and handler
  panics, as `dittofs_adapter_*`. Each series is registered once per node and
  resolved once per table or stages label, so recording is one atomic add or
  histogram observation with no label lookup.
- **The v2 metadata store numbers its users and groups itself.** A create may
  ask for a uid or gid, drawn from a range the caller passes, and a RID under
  the installation's own domain SID; a drawn ID is never given again, even
  after its principal is deleted. A user holds a uid and a SID together or
  neither, a group always both, and a SID never changes once given. The store
  also keeps machine principals, holding one Kerberos name and nothing else,
  and users and groups with no name, found only by their IDs.

- **A compound's reply stays within the protocol's record cap, and only a
  failure stops it.** Before any of a compound's operations runs, each READ
  is shortened to the room the operations beside it leave in one record,
  never below one byte, and counted in `adapter_reads_shortened_total`; a
  compound that would leave a READ no byte, or whose replies pass the cap
  with nothing to shorten, is refused whole. A compound reads whether the
  adapter is draining once, after its reply buffer is reserved and before
  its first member runs, and a drained compound is answered like one request:
  `ErrMoved` when the service names a gateway for the share of every
  filehandle its members name, `ErrDraining` otherwise. A status the
  protocol's error table marks as no failure no longer ends a compound or
  fails the related requests of a chain after it.

- **A request's trace ID decides its sampling, once.** A request draws its
  trace ID from a uniformly random source, the node's `Deps.TraceIDs` or
  `math/rand/v2`'s global source by default, never from wire data, which a
  client could steer to force or evade sampling; the pipeline samples by the
  tracing API's ratio rule before it opens the first span, and an unsampled
  request, or tracing off altogether, allocates nothing for spans and reads
  no clock, which the pipeline benchmark asserts.

- **Held requests, and a 30 s deadline on every attempt.** Each request runs
  under a 30 s deadline from its arrival, its waits for reply memory and a
  replay copy included. Where the protocol holds, a request still in the
  service after 1 s, or answered a delay, gets an interim reply and is retried
  on a 10 ms to 1 s backoff until its hold's bound, keeping no goroutine or
  reply buffer between attempts; a cancel or a closed connection ends it.

### Changed

- **The shares of a journal that owes a metadata reconcile are not served.** A
  journal with damage that may have hidden a write or a removal still opens,
  but its shares are refused under `journal_unreconciled`, until a version that
  runs the reconcile. Before, they were served, and content already replaced or
  removed could read as current.
- **A size written with a leading zero is refused.** `"0512MiB"` or `"00B"` is
  no longer read, in the configuration file or in a setting. Write the number
  without the zero. A stored setting written that way holds its whole section
  back until the row is rewritten or deleted.

- **Writing a share setting on a share that does not exist is answered 404.**

- **The journal's open now reports what it recovered of each append stream.**
  `Stats.SyncMarks` names, per stream, the end and sequence number of the
  stream's last verifying record — a record the open re-appended counted at
  the sealed copy it wrote — so the group commit records the recovered
  position and a stream that lost its acknowledged tail reads lowered once
  instead of reporting the loss at every open. The damaged segments the open
  reports stay counted in `DamagedSegments` under their old ids until the
  journal closes, also once the open has emptied or retired them, and the
  emptying's span of the open trace carries how many segments the open read
  by their catalog and how many by scan.
- **The journal's open proves its unproven tail on the device.** A seal marker
  only the live view serves no longer seals at open: the marker is re-read on
  the device before it counts. Each tail record no sync or seal proved is
  read whole, and one that reached only the cache is re-appended from the copy
  the open kept, while one whose bytes never verify is dropped as never
  written — its marker goes with it, so a removal the crash tore is never
  reported.
- **A sync that fails while the open proves the tail is a failed window.** The
  records whose first read verified are handed to the re-append the same way
  as lost ones, so the open still succeeds and the journal repairs itself
  without operator action.
- **The journal's open tells a crash's torn tail from damage.** A record that
  fails its checksum no longer refuses the open on the spot: it is dropped and
  reported as corrupt where a sync or a seal proved it whole, and cut as a torn
  tail where nothing did. A sealed segment whose footer disagrees with a record
  that verifies is read by scanning it, as one with no footer is. The open
  still refuses a named predecessor that ends without its seal marker, at any
  length, and a range inside a sealed segment that no footer names.
- **The journal's open settles a crash's spare segments before it answers.**
  A record-less segment a crash left untaken has its header and trailer slots
  zeroed when its file holds exactly the segment cap and its body is allocated
  whole, and is unlinked when it does not. A segment a sync mark names is left
  as it stands, and so is a record-less take whose header names a
  predecessor still on disk, until that predecessor's end is proven.
  These spares are not yet handed to the pool.
- **User and group names in the v2 metadata store are case-insensitive.**
  `Alice` and `aLICE` are one name under Unicode simple case folding, found
  under any case and read back as written; a user and a group may still share
  a name. A local name holding `@` is refused, as are uid and gid 0 and 65534,
  which belong to root and anonymous. Deleting a user deletes its NT hash
  along with its password hash.

- **The journal's open cuts and seals a crash's torn tail on the device.**
  A segment the tear reached is truncated at the offset its last verifying
  record ends, the truncation is made durable, and the segment is sealed
  with a catalogue its own surviving bytes answer, so the next open reads
  no tear and appends behind none. The open also records what the crash
  corrupted: every corrupt drop and every record a failed window left
  unrecorded gets a loss record, drawn on a reserve the headroom keeps for
  the open. A sealed segment holding more failed records than that reserve
  takes is copied out without them and unlinked instead, so no record is owed
  for them. Corrupt losses past that reserve defer: the open serves and the
  segment holding each deferred drop stays in place. When the open ends that
  segment, or empties it for its failed records, the loss record is written
  into the copy the emptying makes. Any other sealed segment holding a
  deferred drop stays held and its loss is never recorded: the deferral
  never ends in the process that made it, and it stands across restarts,
  since each open finds the drop again and defers it again. A segment the
  recovery ends is copied out whole into a sealed spare and unlinked before
  the journal serves, its served pieces repointed to the copy. An open still
  refuses what it cannot settle, such as a copy that needs more than one
  segment: it answers `ErrOpenRefused`, the engine leaves the device's shares
  unattached under `journal_open_refused` and retries the open.
  Known gap: the engine opens its journal with no sync marks, so nothing
  proves a record in an unproven tail was synced. With the ended-segment
  refusal gone, a synced record that rotted there now reads through the
  engine as a torn tail: the open cuts it and empties the segment without
  recording the loss, and the extent reads zeros with no error. Handing the
  engine's recorded sync marks to the open closes it (#4711).

## [0.37.0] — 2026-11-27

0.37.0 is a fix release, mostly for SMB access control and share removal.
Before upgrading, check three things. **SMB now applies the share's squash mode
and access policy**, so the built-in `admin` user no longer acts as root over
SMB on a default share. **The Homebrew tap moved to `cubbit/tap`**. **A share
whose NFS options cannot be read now stops the server at boot.** See Changed
below. No on-disk format changes in this release.

### Changed

- **SMB applies the share's squash mode, as NFS does.** Before, the squash mode
  ran only on the NFS path. A session whose user maps to uid 0, such as the
  built-in `admin`, skipped every permission and ACL check on every share, and
  `all_to_guest` never turned SMB users into guests. Now the default mode,
  `root_to_guest`, maps uid 0 to 65534 over SMB too, and a live squash change
  takes effect on the next request. If you rely on admin acting as root over
  SMB, set `dfsctl share nfs-config set <share> --squash root_to_admin`. SMB
  guests stay at 65534 under every mode.

- **SMB applies the share's access policy at TREE_CONNECT and on every
  request.** `require_kerberos`, `allow_auth_sys`, `min_kerberos_level` and the
  netgroup allowlist, set with `dfsctl share nfs-config set`, used to apply to
  NFS only. A Kerberos-only share restricted to a netgroup accepted an NTLM
  session from outside the netgroup, and that session could write. Now
  `require_kerberos` refuses NTLM, guest and anonymous sessions, a client
  outside the netgroup is refused, and `krb5p` refuses a session that cannot
  encrypt. A refusal is `STATUS_ACCESS_DENIED`. The check runs again on each
  request, so a policy change or a re-authentication with a weaker proof takes
  effect on the next request. The defaults admit every session.

- **The Homebrew casks and the Scoop bucket moved to the `cubbit`
  organization.** Install with `brew install --cask cubbit/tap/dfs` and
  `cubbit/tap/dfsctl`, and on Windows with
  `scoop bucket add cubbit https://github.com/cubbit/scoop-bucket`. The old
  `marmos91/tap` and `marmos91` bucket get no new releases, so re-tap to
  upgrade. Release downloads and the install script are now under
  `github.com/cubbit/dittofs`. The Go module path is now
  `github.com/cubbit/dittofs`. The Docker images keep their `marmos91c/` names.

- **A share whose NFS options cannot be read stops the server at boot.** Before,
  a failed lookup or parse of the options fell back to the defaults. A transient
  store error then served the share without its squash and auth-flavor policy.
  Now `dfs start` fails with `look up the NFS options of share "<name>"` or
  `parse the NFS options of share "<name>"`. A failed lookup of the share's
  metadata store stops the boot the same way. A share with no NFS options still
  gets the defaults, and a share that names a metadata store that does not exist
  is still skipped.

### Security

- **Releases and images are built with Go 1.26.10.** 0.36.0 was built with Go
  1.26.0, so its binaries and the operator image missed every standard-library
  security fix since then. One of them is in `crypto/x509`, which the NFS
  RPC-with-TLS handshake uses.

- **SMB no longer grants every right on a file that has no stored ACL.** Any
  user with a read-write share grant could delete another user's `0644` file,
  through delete-on-close or a disposition SET_INFO, and could open it for
  write. The same REMOVE over NFS was refused. Now the file's mode, owner and
  parent decide the rights. DELETE is granted only when the caller could unlink
  the file over NFS, sticky bit included. Other opens answer
  `STATUS_ACCESS_DENIED`. The MxAc reply on CREATE now offers DELETE by the same
  rule. Durable handles opened before the upgrade keep their old rights until
  they close.

- **srvsvc lists only the shares the session may connect to.** `NetrShareEnum`
  listed every share to any session that could open `\pipe\srvsvc`, and
  `NetrShareGetInfo` at level 502 returned a share's security descriptor to a
  session that TREE_CONNECT refuses. Now a refused share is left out of the list,
  and `NetrShareGetInfo` answers `NERR_NetNameNotFound` for it, as for a share
  that does not exist.

- **A SESSION_SETUP that names a `PreviousSessionId` logs that session off only
  after a successful sign-in by the same user.** Before, the previous session
  was logged off before the new credential was checked, and whoever owned it. A
  wrong password or another user's sign-in could end someone else's session.
  Now every other case leaves the previous session alone. A guest or anonymous
  sign-in never replaces a session.

- **NFS refuses an unusable RPC credential with `AUTH_BADCRED`.** An AUTH_SYS
  body that fails to decode, AUTH_SHORT, AUTH_DH, an unknown flavor and
  AUTH_TLS on a data call were served as an anonymous caller. Now they get
  MSG_DENIED with `AUTH_BADCRED`, over TCP and UDP. AUTH_SYS bodies with bytes
  left over after the groups are refused too. The UDP listener refuses
  RPCSEC_GSS with `AUTH_TOOWEAK`, since it cannot verify it. AUTH_NONE is
  unchanged.

### Fixed

- **Removing a share deletes its metadata, its journal and its local blocks.**
  Before, removal deleted only the control-plane row. A share created again under
  the same name got the old root back, files and all, so a second user could
  read the first user's files. Now the new share starts empty and old handles
  fail. A failed purge fails the removal with a 500 and keeps the share, so
  repeating the removal repeats the purge. Blocks already synced to a remote
  store stay there for garbage collection.

- **A share removal purges only the share it names, and only once.** A second
  removal running at the same time, a cancelled metadata-store lookup and a
  `DELETE` by share ID could each purge the wrong data. Now a second removal
  gets 409 while the first runs, and a removal whose share is already gone gets
  404 and leaves alone a new share with the same name. The name stays taken
  until the removal ends, so creating it again meanwhile answers "already
  exists".

- **A share created with `--commit-ack block-store` waits for the block store on
  COMMIT at once.** The value was stored, but the running share kept
  acknowledging COMMIT and SMB Flush from the journal until the share was edited
  or the server restarted. `relaxed_metadata_commit` had the same gap.

- **`dfs start` in background mode reports a server that fails to start.** It
  used to print `DittoFS server started` and exit 0 as soon as it launched the
  process, even when the server then died on `bind: address already in use`.
  Now it waits up to 30 s for `/health`. If the server exits first, `dfs start`
  prints `DittoFS server failed to start`, the last lines of the log and the log
  path, and exits 1. It no longer mistakes a server already on the port for the
  new one, even one started in the same second. `/health` `started_at` now
  carries fractional seconds. With mTLS, where `/health` is not probed, it prints
  `DittoFS server is running (PID: N); /health was not checked`. The probe
  ignores `HTTP_PROXY`. A `--log-file` that cannot be seeked, such as
  `/dev/stdout` or a FIFO, no longer stops the start.

- **`brew install --cask cubbit/tap/dfs` gives binaries that run on macOS.**
  Casks quarantine what they download, and the binaries are not notarized, so
  Gatekeeper killed `dfs` and `dfsctl` on launch with exit 137. The casks now
  remove the quarantine attribute after install.

- **`seekdir()` works on Linux NFS clients.** Directory cookies used the full
  64-bit hash. The Linux client does not seek to a cookie with bit 63 set, so in
  about half of all directories the next `readdir()` after `seekdir()` returned
  nothing. Cookies now stay below 2^63.

- **A GETATTR during a COMMIT or CLOSE sees the write it follows.** The flush
  of a write's deferred metadata removed the pending size and times before the
  store held them. A GETATTR in that window, common under an NFSv4 write
  delegation, returned the times from before the write. Now the pending state
  stays until its commit.

- **A non-owner can delete a file another handle still holds open over SMB.** On
  a Linux cifs client, such an `unlink()` failed with `EIO` and left a
  `.__smbXXXX` file behind. An open with `FILE_WRITE_ATTRIBUTES` now covers the
  DOS attributes as well as the timestamps, as MS-FSA states, so the client's
  hidden-attribute write succeeds. A non-owner with that right can therefore set
  `READONLY`, which refuses writes over both protocols until it is cleared. A
  rename now also updates every other open of that name, so the last close
  deletes the file where it now is.

- **An SMB authorization re-check keeps IPC$ trees.** Every re-check, which runs
  after a control-plane change, disconnected every session's IPC$ tree. The
  client's next named-pipe call then failed.

- **SMB answers DFS referral requests with `STATUS_FS_DRIVER_REQUIRED`.**
  `FSCTL_DFS_GET_REFERRALS` and `FSCTL_DFS_GET_REFERRALS_EX` got
  `STATUS_FILE_CLOSED`. Now the client learns the server has no DFS and opens
  the path as an ordinary share.

- **SMB IOCTL checks its Flags and the VALIDATE_NEGOTIATE_INFO output size, as
  MS-SMB2 states.** An IOCTL whose Flags are not exactly
  `SMB2_0_IOCTL_IS_FSCTL` gets `STATUS_NOT_SUPPORTED`. A VALIDATE_NEGOTIATE_INFO
  whose `MaxOutputResponse` is below 24 bytes drops the connection.

- **A remote store that stops answering no longer holds share creation, startup
  or garbage collection for minutes.** The health probe sent one request with up
  to 10 retries and no time limit. Now each probe is one request bounded to
  10 s. GC deletes and listing pages are bounded to 30 s, compaction calls to
  2 min, and the first call that times out ends the GC pass, so the next run
  continues. A compaction timeout now counts in the run's errors.

- **`dfsctl store block stats` shows a remote that refuses every upload.** A
  remote that answered the health probe but failed each upload showed nothing
  wrong. A new `Uploads Failing` row turns true after 3 failed uploads in a row,
  throttling included, and false after the next success.

- **Writing the same bytes again after an uncertain GC delete no longer loses
  them.** When a remote applied a GC delete but the answer never arrived, a write
  of the same content could skip the upload and point at the deleted block. Its
  reads then failed with `chunk not found`. Now the write uploads the content
  again. The old block is left for `dfsctl store block reclaim`.

## [0.36.0] — 2026-10-19

0.36.0 is a fix release, mostly for SMB. Before upgrading, check any SMB
adapter config you have set by hand: **the SMB adapter now refuses an
`encryption` object it cannot apply**, both when the config is stored and at
boot. A stored row that 0.35.0 accepted can keep the SMB adapter down after the
upgrade. See Changed below. No on-disk format changes in this release.

### Changed

- **The SMB adapter refuses an `encryption` setting that it would otherwise
  ignore.** `encryption` must be an object holding only `encryption_mode` and
  `allowed_ciphers`, and `encryption_mode` must be a string. Before, a
  non-object `encryption`, a non-string mode or a misspelt key such as `mode`
  was read as no mode at all. The adapter stayed on `preferred` and `dfsctl`
  reported success, so an operator who asked for `required` still served
  unencrypted SMB 2.x.

- **`allowed_ciphers` can no longer be set; the SMB cipher set is fixed.** The
  key was accepted with any value and never applied: NEGOTIATE kept offering
  every cipher while `dfsctl adapter edit smb --config` reported success. A
  non-empty value is now refused with `allowed_ciphers cannot be configured: the
  SMB cipher set is fixed`. An absent key, `null` and `[]` are still accepted.
  Negotiation itself is unchanged.

  Both checks run when the config is stored and when the server boots. A stored
  row that fails them leaves the SMB adapter down with `Adapter failed to start;
  continuing without it`, while the server, the API and NFS keep running. To
  recover, store the config again without the offending key, for example
  `dfsctl adapter edit smb --config '{"encryption":{"encryption_mode":"required"}}'`.
  The adapter then starts without a server restart. Adapters seeded by default
  carry no config and are not affected.

### Security

- **`encryption.encryption_mode` in the SMB adapter config now takes effect.**
  `dfs start` read `bind_address` and `signing` out of the adapter config but
  skipped `encryption_mode`, so the process stayed on the `preferred` default and
  `required` could not be selected from the adapter config at all.

- **SMB refuses a security descriptor holding an ACE type it cannot store,
  instead of dropping that ACE.** Object ACEs, callback ACEs, mandatory labels and
  other types the server does not model were skipped, the rest of the DACL was
  stored, and the request succeeded. A skipped deny granted what the client had
  denied; a skipped allow silently withdrew a grant. SET_INFO now answers
  `STATUS_INVALID_PARAMETER` and leaves the stored ACL as it was. A CREATE whose
  security descriptor fails to parse or validate is answered the same way and
  creates nothing, where it used to create the file without the descriptor. A
  SACL is parsed whenever one is present, so a SACL carrying anything other than
  audit or alarm ACEs, a mandatory label for instance, now fails the request too,
  even when the client did not ask for the SACL to be set.

- **SMB TREE_CONNECT is refused when the user's share permission cannot be
  resolved.** A store error used to fall back to the share's default permission,
  which can be above a user's explicit grant, or above an explicit `none`. Since
  a tree keeps the permission it was connected with until a control-plane change
  re-checks it, the fallback outlived the failure. TREE_CONNECT now answers
  `STATUS_ACCESS_DENIED`, as NFS already refuses, and the client can retry once
  the store answers. A failed lookup of a principal's SID grants refuses as well.

### Fixed

- **Truncating two files down to the same content no longer fails forever on
  the second one.** The second truncate was refused on every retry, as
  `NFS4ERR_DELAY` over NFS and `STATUS_INSUFFICIENT_RESOURCES` over SMB. Truncate
  gave each file an identifier derived from its remaining content, which the
  Badger store kept unique, although nothing read it any more. That identifier
  and its index are now removed. The on-disk format stays compatible: stores and
  backups written by older versions still open, a file record drops the old field
  the next time it is written, and the leftover index keys are deleted when a
  store is first opened or right after a restore, with a log line
  (`badger: dropped the retired ObjectID index`). On a store with a million such
  keys this takes about 12 seconds. Rolling back to an older version can hit the
  bug again.

- **Opening an existing file for append over NFSv3 no longer empties it.** A
  CREATE in UNCHECKED mode that named an existing file truncated it to zero and
  applied the request's mode and ownership to it. Linux clients send that CREATE
  for `open(O_CREAT)`, so on some kernels `echo x >> file` lost the file's
  contents and wrote at offset 0. Now, as on the Linux kernel server, only a size
  the request carries is applied; without one the file is left alone. On a
  read-only share such a CREATE fails with `NFS3ERR_ROFS`, so a client opening the
  file for writing learns at open rather than at its first write. An existing
  directory or symlink named without a size is answered with its own handle and
  attributes. NFSv4 was not affected.

- **A Windows client can open an encrypted share when the session does not
  require encryption.** In `preferred` mode the server encrypted the
  TREE_CONNECT response for a share that requires encryption, but the client
  learns that from the flag inside that response and was not decrypting yet.
  Windows retried and dropped the connection. TREE_CONNECT is now sent in the
  clear in that case; later commands on the tree are still encrypted, and a
  session that already requires encryption still encrypts TREE_CONNECT.

- **SMB Kerberos accepts a ticket whose addresses are NetBIOS names only.**
  Windows often lists the workstation's NetBIOS name and no IP in a ticket's
  addresses, and comparing those to the connection's IP failed session setup with
  `KRB_AP_ERR_BADADDR`. Non-IP addresses no longer constrain the peer. A ticket
  that lists any IP still has to match the connection's IP. Verify failures now
  log `client_address` and `ticket_addresses`. NFS is unchanged.

- **A whole-share warm no longer holds memory in proportion to the share while
  its progress reporting is stalled.** Each finished block queued one progress
  event until the reporter caught up; pending progress is now two counters.
  Progress calls may therefore jump by more than one block, and a successful warm
  still ends with done equal to total.

- **The operator now shows when the DittoFS API refuses its own account.**
  Applying `spec.snapshotPolicies` and turning on the NFS portmapper both need
  the admin role, so the operator's account (role `operator`) got 403 on each,
  and that showed only in a verbose log line. A new `Authorized` condition on
  the DittoServer is False and names each refused call. It turns True once
  every call gets its answer, and a transient API error leaves it as it was. The
  NFS adapter's Service now publishes port 111 only once the operator has seen
  the portmapper on, so it no longer points at a port nothing listens on. The
  operator still cannot apply these settings without the admin role.

## [0.35.0] — 2026-10-12

The main change in 0.35.0 is that **BadgerDB is now the only metadata
store**: the PostgreSQL, SQLite and legacy `memory` metadata store backends have
been removed. Read the migration guide below before upgrading a server that uses
any of them.

### Removed

- **Breaking: the PostgreSQL, SQLite and legacy `memory` metadata stores are
  gone; BadgerDB is the only metadata store.** The `postgres`, `sqlite` and
  `memory` metadata store types no longer exist. A server whose configuration
  still names one refuses to start, with `unsupported metadata store type`, and
  changes nothing. There is no conversion tool: a share on a SQL store moves by
  copying its files to a share on a new instance. A `memory` store is removed
  before the upgrade and recreated as a Badger store kept in RAM, with
  `dfsctl store metadata add --name <store> --in-memory`. See the
  [metadata store migration guide](https://github.com/cubbit/dittofs/blob/v0.35.0/docs/guide/metadata-store-migration.md) before
  upgrading. The control-plane database (`database:`, SQLite or PostgreSQL) is not
  affected.

### Fixed

- **A write refused because the local store is full now reaches the client as
  "no space", not as an I/O error.** SMB returns `STATUS_DISK_FULL`, NFSv3
  `NFS3ERR_NOSPC` and NFSv4 `NFS4ERR_NOSPC`, where all three used to return
  their generic I/O error.

- **A request that arrives with no deadline gets 30 seconds at the block
  store.** A cold read from a remote that stopped answering, or a write held
  while the local store was at capacity, used to wait out their own 60-second
  budgets, and the backpressure budget restarted whenever the remote drained a
  little.

- **Deleting a file no longer waits for a flush pass to finish uploading.** The
  delete itself was already durable; only the best-effort reclaim at its end
  waited, and with the remote down it waited for upload slots that never freed.
  An SMB delete-on-close was measured held for 68 seconds, past the point where
  clients give up on the connection.

- **A write that lands while a CLONE replaces its destination is no longer read
  back as zeros.** A write outside the cloned range could commit between the
  clone's metadata transaction and its journal discard and be lost, and a
  background carve or warm could republish the old content over the clone.
  CLONE now holds the source and destination exclusively for the whole
  replacement, and ordinary writes, carves and warms take shared ownership.

- **That ownership is no longer held across a clone's upload or a whole-share
  warm.** A CLONE drains its source before taking the exclusive hold, and a warm
  holds one payload at a time, so reads and writes on other files no longer
  queue behind either.

- **Directory removal and rename are ordered against creates inside the
  directory.** A directory could be removed after another operation had
  created or moved a child into it, a create could commit after its parent was
  gone, and a delayed removal could delete a name that a rename had already
  replaced. Creates of distinct names in one directory still run concurrently.

- **New files created over SMB get the user's own primary GID, as they do over
  NFS.** A user with a GID and no group memberships used to write files owned by
  group 1000, and a user with groups got their first group's GID instead of
  their own.

- **`dfsctl store block add --config` no longer drops the flags given beside
  it.** `--compression`, every `--encryption-*` flag, `--parallel-uploads` and
  the S3 field flags were silently discarded, so a store asked for compression
  or encryption was created without it. Flags are now merged into the JSON, and
  a flag that contradicts a key the JSON already sets is refused. `--type
  memory` now sends the compression, encryption and upload settings as well.

- **An S3 endpoint refused by the private-address guard fails at once.** The SDK
  retried the refused dial up to ten times with backoff, turning a definite
  refusal into a 30-second timeout.

- **The startup warning for a missing config file names `dfs init`**, not
  `dittofs init`.

### Performance

- **Sequential reads of a file that is already local no longer re-download it.**
  Prefetch ignored what the journal already held, so each warm 32 MiB pass
  fetched 24 MiB from the remote again; it now fetches only the ranges that are
  not resident. Demand fetches and integrity checks are unchanged.

## [0.34.0] — 2026-09-24

### Changed

- **The metadata store's on-disk format is now version 2, and the move is
  one-way.** Once a 0.34.0 server opens a Badger metadata store, 0.33.0 and
  earlier refuse to open it and report a future-format error. Nothing is lost
  and nothing is corrupted, but the only way back is a backup taken before the
  upgrade. Existing stores migrate themselves with no migration step to run: a
  file's chunk list is now held in segments rather than one value, reads accept
  both shapes, and the old whole-list key is retired the first time the file is
  written. The reason for the change is that a chunk list past a few thousand
  refs crossed Badger's large-value threshold, after which every commit
  appended a whole fresh copy to a log whose reclamation pass the workload
  never triggered; one field store reached 245 GiB of log against 0.15 GiB of
  live data.

### Fixed

- **Local-tier eviction and backpressure counters report real values.**
  `evictions_total`, `evicted_bytes_total`, `backpressure_total` and
  `backpressure_wait_seconds` had read zero for the life of every process, which
  is worse than their being absent: an operator reads `evictions_total = 0` and
  concludes the local tier never evicts while it evicts constantly. The recorder
  was declared in a package the only production local tier could not name
  without an import cycle, so the capability probe that installed it could never
  match, and the seam's own documentation named a type that does not exist. The
  recorder now lives beside the tier that emits to it.

- **A file's extended attributes are now bounded in total, at 256 KiB.** Each
  value was already capped at 64 KiB but nothing capped their sum, so enough
  legal attributes pushed the file's whole attribute record past the metadata
  backend's large-value threshold. Past that every attribute-only write —
  `chmod`, `utimes`, `rename`, `close` — rewrote the record in full into a log
  the workload never triggered reclamation of: measured at 592 MiB of growth
  over 300 `chmod`s. A write whose result would exceed the total is refused
  with `NFS4ERR_XATTR2BIG`, or `STATUS_EA_TOO_LARGE` over SMB, and stores
  nothing at all rather than part of the set. The bound counts the encoded
  size, so attribute names and framing count toward it, and a replace is
  charged only for its net change. Records already over the threshold are not
  repaired by this; only deleting attributes brings one back.

- **A read over a sparse region no longer rescans the chunk index once per
  preceding chunk.** Finding the chunk that covers a byte offset restarted the
  whole keys-only index scan for every candidate whose row turned out not to
  cover it, so a hole behind *n* chunks cost *n* scans of *n* keys. On a file
  with 5,000 chunks a single such lookup allocated 25 million times and took
  seconds of wall clock. The scan now runs once and a second pass collects the
  remaining candidates, which is 140,000 allocations for the same lookup.
  Covered reads are unchanged, and no key format or schema changed with it.

- **A serialization conflict no longer reaches the caller as an I/O error.**
  Concurrent writers to one file could exhaust a fixed twenty-attempt retry
  budget, after which the conflict surfaced as a failed operation even though
  nothing was wrong with the write, the store or the data. The backoff made it
  worse: it was computed from the attempt number alone, so every loser of one
  conflict waited the same interval and collided again on the next attempt.
  Retries now use randomised exponential backoff bounded by the caller's
  deadline rather than by a constant, which is what the SQL backends already
  did. Measured before the change at one error per two hundred commits with
  eight writers appending to a single file.

- **Renaming a directory into its own subtree is refused with `EINVAL`.** It
  used to be accepted, and it built a cycle of directories that no path
  reached, that the link count reported as alive, and that nothing ever
  collected, so the rows and the content they referenced leaked permanently.
  Any client with write permission on two directories could create one. The
  check runs inside the rename transaction and reads each parent edge through
  it, so a concurrent rename that re-parents anything on the walked chain
  aborts this one. Cycles created by an earlier build are still present and
  still uncollected.

## [0.30.0] — 2026-08-22

### Fixed

- **Journal record CRC now covers the framed FileID.** A record's trailing CRC
  summed only the payload, leaving the FileID bytes outside every checksum: bit
  rot or a torn write there verified clean and recovery replayed the payload
  under whatever file the damaged bytes spelled. The trailing CRC now covers
  `FileID || payload`, and the record magic byte carries the framing version so
  readers pick the matching CRC domain per record. Journals written by earlier
  builds are read unchanged; GC repack re-frames surviving records as it copies
  them forward. Downgrading after this change is one-way — an older build reads
  a new record as a torn tail and truncates the segment there.

## [0.15.0] — 2026-05-27

### Added

- **Block-level compression on remote stores (opt-in).** A new
  `pkg/block/compression` decorator transparently compresses block
  payloads before upload and decompresses on download. Configured per
  remote via the `compression` key in the block-store config JSON
  (`{ "compression": { "algo": "zstd" } }` or `{ "compression": { "algo": "lz4" } }`).
  The plaintext BLAKE3 hash stays the CAS key — dedup, GC, and
  `ReadBlockVerified` semantics are unchanged. Per-block adaptive:
  incompressible bodies are stored raw with no header. See
  `docs/CONFIGURATION.md` for the operator guide.

## [0.13.0] — 2026-04-18

### Breaking Changes

- **Backup/restore/repo CLI surface.** New verbs under
  `dfsctl store metadata <store> backup` — `run`, `list`, `show`, `pin`,
  `unpin`, `restore`, `repo` (add/list/show/edit/remove), and
  `job` (list/show/cancel). Restore and repo management live under
  `backup` so every backup-related operation is in one subtree.

- **New share verbs `disable` / `enable`.** Drain clients + refuse new
  connections. `disable` is synchronous — the command returns only after
  connected clients have been disconnected (or the server's lifecycle
  shutdown timeout fires). `disable` on every share backing a metadata
  store is the required precondition for `backup restore`.

### Added

- **CLI: first-class metadata-store backup/restore.** `dfsctl store metadata <store> backup`
  exposes `run`, `list`, `show`, `pin`, `unpin`, `restore`, `repo`
  (add/edit/list/show/remove), and `job` (list/show/cancel). Repos can be
  local filesystem or S3 with optional AES-256-GCM encryption and cron
  schedules.
- **CLI: `share list` and `share show` surface an `ENABLED` field / column.**
  `share list` adds an `ENABLED` column rendering `yes`/`-`. `share show`
  adds an `Enabled: yes/no` row. Both are surfaced in `-o json` / `-o yaml`
  output via the `enabled` field on the Share record.
- **REST: `POST /api/v1/shares/{name}/disable` + `POST /api/v1/shares/{name}/enable`.**
  Admin-only. Return the updated Share record on success. The disable route
  blocks until the drain completes.
- **REST: backup/restore/job/repo endpoints under
  `/api/v1/store/metadata/{name}/`.** Admin-only. Backup triggers return
  202 Accepted with `{Record, Job}`; restore returns 202 with `BackupJob`.
  Restore refuses with 409 + RFC7807 `RestorePreconditionError` if any
  share backing the store is still enabled.
