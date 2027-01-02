"""Offline lane-transfer fences, bound metadata export and fenced staging.

Taking the state lock excludes the ordinary supervisor. Fencing a lane durably
denies future admission; it does not stop warm native sessions or prove that file/tool
writers have exited. Destination metadata staging retains an admission fence;
explicit native-file staging also retains that fence. No unfence operation is
provided; these primitives alone do not constitute a complete handoff.
"""
from __future__ import annotations

import fcntl
import json
import os
from pathlib import Path
import re
import stat
import uuid

from .adapters.base import group_alive
from . import lifecycle
from .store import Store, iso
from .store import fence_record as fence_record


class Refused(RuntimeError):
    """A handoff prerequisite is absent; keep the lane stopped."""


_SCHEMA = """CREATE TABLE IF NOT EXISTS lane_transfers (
    lane TEXT PRIMARY KEY, transfer TEXT NOT NULL, phase TEXT NOT NULL,
    updated_at TEXT NOT NULL
)"""


def assert_admitted(store: Store, lane: str, *, writer_lock=None, pool_root=None) -> None:
    from .lane_admission import check
    check(store, lane, writer_lock=writer_lock, pool_root=pool_root)


def _owned_file(path: Path, *, optional: bool = False) -> None:
    try:
        info = path.lstat()
    except FileNotFoundError:
        if optional:
            return
        raise Refused("state_file_missing") from None
    if (not stat.S_ISREG(info.st_mode) or info.st_uid != os.getuid()
            or info.st_mode & 0o022 or info.st_nlink != 1):
        raise Refused("unsafe_state_file")


class Offline:
    """Hold the ordinary state lock as its unprivileged owner, without truncation.

    A service manager must also have disabled automatic restart. This context
    does not terminate any process, change OS identity, grant access, or attest
    tmux/native quiescence. Registry mutation is limited to an admission fence
    and scoped destination staging; all export/staging leaves admission closed.
    """

    def __init__(self, state_dir: Path):
        self.state_dir = Path(state_dir)
        self.store: Store | None = None
        self._lock: int | None = None

    def __enter__(self) -> Offline:
        state = self.state_dir
        if self._lock is not None:
            raise Refused("offline_already_held")
        if not os.getuid() or os.getuid() != os.geteuid():
            raise Refused("unprivileged_owner_required")
        if not state.is_absolute() or state != state.resolve(strict=True):
            raise Refused("canonical_state_required")
        info = state.stat()
        if not stat.S_ISDIR(info.st_mode) or info.st_uid != os.getuid() or info.st_mode & 0o022:
            raise Refused("unsafe_state_directory")
        for name in ('runner.sqlite', 'runner.sqlite-wal', 'runner.sqlite-shm', 'runner.lock'):
            _owned_file(state / name, optional=name != 'runner.sqlite')
        try:
            self._lock = os.open(state / 'runner.lock', os.O_RDWR | os.O_CREAT | os.O_NOFOLLOW, 0o600)
            info = os.fstat(self._lock)
            if (not stat.S_ISREG(info.st_mode) or info.st_uid != os.getuid()
                    or info.st_mode & 0o022 or info.st_nlink != 1):
                raise Refused("unsafe_state_lock")
            try:
                fcntl.flock(self._lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
            except BlockingIOError:
                raise Refused("runner_still_running") from None
            self.store = Store(state / 'runner.sqlite', initialize=False)
        except BaseException:
            self.__exit__(None, None, None)
            raise
        return self

    def __exit__(self, *_):
        if self.store is not None:
            self.store.close()
            self.store = None
        if self._lock is not None:
            os.close(self._lock)
            self._lock = None

    def fence_source(self, lane: str, transfer: str, *, binding=None) -> None:
        """Deny new admission, preserving all attempt and lease rows verbatim.

        Repeating the same fence is safe. A different transfer cannot supersede
        one that is already in progress. This is not a native-session stop proof.
        """
        if self.store is None:
            raise Refused("offline_lock_required")
        if not isinstance(lane, str) or not re.fullmatch(r'[A-Za-z0-9][A-Za-z0-9_-]*', lane):
            raise Refused("invalid_lane")
        try:
            valid_transfer = isinstance(transfer, str) and str(uuid.UUID(transfer)) == transfer
        except ValueError:
            valid_transfer = False
        if not valid_transfer:
            raise Refused("invalid_transfer")
        db = self.store.db
        db.execute("BEGIN IMMEDIATE")
        try:
            previous = fence_record(self.store, lane)
            if previous is not None:
                if previous.get('transfer') != transfer or previous.get('phase') != 'exporting':
                    raise Refused("different_transfer")
                self._source_ready(lane)
                db.execute("COMMIT")
                return
            self._source_ready(lane)
            if binding is not None and binding['version'] == 3:
                if (binding['lane'] != lane or binding['transfer'] != transfer
                        or binding['source']['state_dir'] != str(self.state_dir)):
                    raise Refused('source_state_binding_mismatch')
                self._check_export_scope(binding)
            db.execute(_SCHEMA)
            db.execute("INSERT INTO lane_transfers VALUES (?,?,?,?)",
                       (lane, transfer, 'exporting', iso()))
            db.execute("COMMIT")
        except BaseException:
            db.execute("ROLLBACK")
            raise

    def _check_export_scope(self, binding: dict) -> dict:
        from .lane_capsule import _scope, bound_profile
        from .lane_snapshot import collect
        snapshot = collect(self.store, binding['lane'], binding['transfer'],
                           Path(binding['pool_root']), {bound_profile(binding, 'source')},
                           binding=binding)
        _scope(snapshot, binding)
        return snapshot

    def _source_ready(self, lane: str) -> None:
        """Revalidate even on retry: a recorded fence is not a writer stop proof."""
        db = self.store.db
        for attempt in db.execute("SELECT * FROM attempts WHERE agent=?", (lane,)):
            if attempt['state'] != 'waiting' and attempt['state'] not in lifecycle.ENDED:
                raise Refused("attempt_not_waiting")
            if json.loads(attempt['checkout'] or '{}'):
                raise Refused("checkout_not_released")
            if group_alive(attempt['pid'], attempt['stamp']):
                raise Refused("attempt_group_alive")
            wait = json.loads(attempt['wait'] or '{}')
            if wait.get('interactive_prompt_intent') or wait.get('unsent_scope_recovery'):
                raise Refused("delivery_not_reconciled")
        # A pending checkout/release or gate can contain reservation material or
        # an unresolved remote obligation. Neither copying nor dropping it is safe.
        for key in ('release_pending', 'gate_release_pending', 'checkout_pending', 'gate'):
            if db.execute("SELECT 1 FROM marks WHERE agent=? AND key=? AND value NOT IN ('','{}')",
                          (lane, key)).fetchone():
                raise Refused("release_not_reconciled" if key.endswith('release_pending')
                              else "checkout_or_gate_not_reconciled")
        if db.execute("SELECT 1 FROM maintenance_windows WHERE state!='finished' AND "
                      "(agent=? OR attempt IN (SELECT id FROM attempts WHERE agent=?))",
                      (lane, lane)).fetchone():
            raise Refused("maintenance_not_reconciled")

    def snapshot(self, lane: str, transfer: str, *, pool_root: Path,
                 auth_profiles: set[str], binding=None) -> dict:
        """Collect scoped metadata under one transaction; do not export any files.

        This preparatory snapshot has no import/admission operation. Native
        quiescence, native file selection, account/path binding and a target
        receipt remain separate prerequisites of a complete handoff.
        """
        if self.store is None:
            raise Refused("offline_lock_required")
        from .lane_snapshot import collect
        db = self.store.db
        db.execute("BEGIN IMMEDIATE")
        try:
            record = fence_record(self.store, lane)
            if not record or record['transfer'] != transfer or record['phase'] != 'exporting':
                raise Refused("source_fence_required")
            self._source_ready(lane)
            result = collect(self.store, lane, transfer, pool_root, auth_profiles, binding=binding)
            db.execute("COMMIT")
            return result
        except BaseException:
            db.execute("ROLLBACK")
            raise

    def export_metadata(self, binding: dict, destination: Path, *, auth_profiles: set[str]) -> str:
        """Publish bound registry metadata, retaining the source admission fence.

        This excludes native files and does not provide import or activation.
        A different owner receives the file only through its reviewed file handoff.
        """
        if self.store is None:
            raise Refused('offline_lock_required')
        from .lane_capsule import _publish_metadata, validate_binding
        validate_binding(binding)
        if binding['source']['state_dir'] != str(self.state_dir):
            raise Refused('source_state_binding_mismatch')
        snapshot = self.snapshot(binding['lane'], binding['transfer'],
                                 pool_root=Path(binding['pool_root']), auth_profiles=auth_profiles,
                                 binding=binding)
        return _publish_metadata(snapshot, binding, destination)

    def import_metadata(self, path: Path, *, expected_sha256: str, binding: dict) -> dict:
        """Atomically stage scoped metadata, with admission still denied.

        This neither copies native files nor proves quiescence. It provides no
        activation or rollback operation. Even a successful import remains fenced.
        """
        if self.store is None:
            raise Refused('offline_lock_required')
        from .lane_capsule import read_metadata, validate_binding
        from .lane_import import _stage_metadata
        validate_binding(binding)
        if binding.get('shared_endpoint') == 'target':
            raise Refused('retired_return_target_required')
        if binding['target']['state_dir'] != str(self.state_dir):
            raise Refused('target_state_binding_mismatch')
        document = read_metadata(path, expected_sha256=expected_sha256, binding=binding)
        return _stage_metadata(self, document, expected_sha256)

    def fence_active(self, binding: dict, *, previous_binding: dict) -> dict:
        """Fence an admitted quiescent target for a bound reciprocal export."""
        from .lane_return import fence_active
        return fence_active(self, binding, previous_binding)

    def restage_native(self, path: Path, *, expected_sha256: str, binding: dict,
                       manifest: dict, metadata_path: Path, previous_binding: dict,
                       previous_manifest: dict, previous_native_sha256: str,
                       previous_seal_path: Path, previous_seal_sha256: str) -> dict:
        """Replace only exact retired native files after reciprocal metadata staging.

        The receiver stays fenced. Partial writes have a bound durable intent;
        completed retries verify files instead of resetting later progress.
        """
        from .lane_native_return import restage_native
        return restage_native(self, path, expected_sha256=expected_sha256, binding=binding,
            manifest=manifest, metadata_path=metadata_path, previous_binding=previous_binding,
            previous_manifest=previous_manifest, previous_native_sha256=previous_native_sha256,
            previous_seal_path=previous_seal_path, previous_seal_sha256=previous_seal_sha256)

    def restage_metadata(self, path: Path, *, expected_sha256: str, binding: dict,
                         previous_binding: dict, previous_manifest: dict,
                         previous_native_sha256: str, previous_seal_path: Path,
                         previous_seal_sha256: str) -> dict:
        """Return scoped metadata to an exact retired source, without admission.

        Both endpoint contracts and the old retired snapshot must match. This
        preserves shared guards and neither replaces native files nor enables
        an old runtime. Native return and interactive resume remain separate.
        """
        from .lane_return import restage
        return restage(self, path, expected_sha256=expected_sha256, binding=binding,
            previous_binding=previous_binding, previous_manifest=previous_manifest,
            previous_native_sha256=previous_native_sha256, previous_seal_path=previous_seal_path,
            previous_seal_sha256=previous_seal_sha256)

    def check_source_quiescence(self, binding: dict, *, tmux_binary: Path,
                                tmux_sha256: str, tmux_socket: Path,
                                native_groups: list[dict]) -> dict:
        """Observe an explicit socket and process inventory, without stop authority.

        This result cannot authorize native export or admission. Escaped children,
        other sockets and the completeness of the inventory are not established.
        """
        if self.store is None:
            raise Refused('offline_lock_required')
        from .lane_quiescence import observe
        return observe(self, binding, tmux_binary=tmux_binary, tmux_sha256=tmux_sha256,
                       tmux_socket=tmux_socket, native_groups=native_groups)

    def export_native(self, binding: dict, manifest: dict, destination: Path) -> str:
        """Package only approved rollout paths; the caller must reconcile writers.

        No credential/config/SQLite directory is copied. A matching manifest is
        an owner assertion, not a proof of secret-free content or binary support.
        """
        if self.store is None:
            raise Refused('offline_lock_required')
        from .lane_native import export
        return export(self, binding, manifest, destination)

    def stage_native(self, path: Path, *, expected_sha256: str, binding: dict,
                     manifest: dict, metadata_path: Path) -> dict:
        """Stage approved bytes behind the target fence; never admit a writer."""
        if self.store is None:
            raise Refused('offline_lock_required')
        from .lane_native import stage
        return stage(self, path, expected_sha256=expected_sha256, binding=binding,
                     manifest=manifest, metadata_path=metadata_path)

    def verify_native_stage(self, binding: dict, *, manifest: dict, metadata_path: Path,
                            expected_native_sha256: str) -> dict:
        """Recheck a durable staging receipt and every file; admission stays closed."""
        if self.store is None:
            raise Refused('offline_lock_required')
        from .lane_native import verify_stage
        return verify_stage(self, binding=binding, manifest=manifest,
                            metadata_path=metadata_path,
                            expected_native_sha256=expected_native_sha256)

    def retire_source(self, binding: dict, *, manifest: dict, expected_native_sha256: str,
                      destination: Path) -> dict:
        """Record source retirement and publish a seal, without target admission.

        Both the state lock and the bound strict writer anchor must be held.
        This does not stop or prove the absence of native/tool/MCP writers.
        """
        from .lane_retire import retire
        return retire(self, binding, manifest=manifest,
                      expected_native_sha256=expected_native_sha256, destination=destination)

    def activate_target(self, binding: dict, *, manifest: dict, metadata_path: Path,
                        expected_native_sha256: str, source_seal_path: Path,
                        source_seal_sha256: str) -> dict:
        """Admit an exact target contract after independently gated retirement.

        This checks bookkeeping and approved files. It cannot authorize the OS
        change or establish native compatibility, account identity or full stop.
        """
        from .lane_admission import activate
        return activate(self, binding=binding, manifest=manifest, metadata_path=metadata_path,
            native_sha256=expected_native_sha256, source_seal_path=source_seal_path,
            source_seal_sha256=source_seal_sha256)
