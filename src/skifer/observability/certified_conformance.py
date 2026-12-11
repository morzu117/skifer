"""Runner-independent certified publication checks for disposable targets."""

from __future__ import annotations

from concurrent.futures import ThreadPoolExecutor
from contextlib import closing
from threading import Barrier
from unittest import SkipTest
from uuid import uuid4

from skifer.observability.certification import ContractDefinition
from skifer.observability.certification_store import CertificationStore, SqliteCertificationStore
from skifer.observability.certified_publisher import (
    CertifiedPublisher,
    ConcurrentPublicationConflict,
)
from skifer.observability.publication import RunState


class _InjectedFailure(RuntimeError):
    pass


def _check(condition, message):
    if not condition:
        raise AssertionError(message)


class CertifiedPublicationConformance:
    """Supply a fresh target, publisher and probe hooks per test.

    The fixture's definition requires a non-null integer id. Observe committed
    data and registry state through the underlying storage, independently of
    values returned by the publisher. Count physical target replacements,
    including an overwrite with identical rows.
    """

    definition: ContractDefinition
    store: CertificationStore
    publisher: CertifiedPublisher
    target_fqn: str
    expected_atomic: bool

    def source(self, ids):
        """Return a native source with one nullable id column."""
        raise NotImplementedError

    def validate(self, run, *, complete=True):
        """Persist validation and return check results. If incomplete, omit the completion marker."""
        raise NotImplementedError

    def visible(self):
        """Return (tuple of target ids, last certified run id), using ((), None) if absent."""
        raise NotImplementedError

    def replacements(self):
        """Return the number of physical replacements on the target."""
        raise NotImplementedError

    def stored_state(self, run):
        """Read the persisted state for this run id."""
        raise NotImplementedError

    def rows(self, fqn):
        """Return stored rows as dictionaries, or None for an absent table."""
        raise NotImplementedError

    @property
    def writer_connection(self):
        """The underlying writer session, usable with read_on()."""
        raise NotImplementedError

    def read_on(self, connection):
        """Read target ids and certified run through this exact session, including its own writes."""
        raise NotImplementedError

    def writer(self):
        """Open an independent writer in the calling thread, yielding (connection, publisher)."""
        raise NotImplementedError

    def foreign_store(self):
        """Open an independent, incompatible registry for the store compatibility check."""
        return closing(SqliteCertificationStore(":memory:"))

    def foreign_validation(self, run, foreign_run, kind):
        """Expose validation 'records' or 'results' for run with only their run_id changed."""
        raise NotImplementedError

    def second_connection(self):
        """Context manager opening an independent storage session for read_on()."""
        raise NotImplementedError

    def after_replacement(self, callback):
        """Context manager installing a writer fault after replacement, before registration."""
        raise NotImplementedError

    def _stage(self, *ids):
        run_id = str(uuid4())
        run = self.publisher.stage(
            self.source(ids), self.target_fqn, self.definition, run_id
        )
        _check(
            (run.run_id, run.target_fqn) == (run_id, self.target_fqn),
            "Run identity lost",
        )
        _check(
            run.staging_fqn.split(".")[-2] == self.publisher.staging_schema,
            "Wrong staging schema",
        )
        _check(self.stored_state(run) == "STAGED", "Staged run missing")
        return run

    def _commit(self, run, previous):
        result = self.publisher.commit_validated(run, self.definition, previous)
        _check(
            result.run_id == run.run_id and result.state == RunState.PROMOTED,
            "Promotion identity lost",
        )

    def _first(self):
        run = self._stage(1)
        self.validate(run)
        self._commit(run, None)
        _check(
            self.visible() == ((1,), run.run_id),
            "Promotion missing definitive certification",
        )
        _check(self.rows(run.staging_fqn) is None, "Promoted staging retained")
        return run

    def test_require_store(self):
        before = self.visible(), self.replacements(), self.store.list_history(self.target_fqn)
        self.publisher.require_store(self.store)
        with self.foreign_store() as foreign:
            history = foreign.list_history(self.target_fqn)
            try:
                self.publisher.require_store(foreign)
            except ValueError as exc:
                _check(bool(str(exc).strip()), "Missing reason for foreign store refusal")
            else:
                raise AssertionError("Publisher accepted a foreign certification store")
            _check(foreign.list_history(self.target_fqn) == history, "Foreign registry changed")
        _check(before == (self.visible(), self.replacements(), self.store.list_history(self.target_fqn)),
               "Store compatibility check changed the publication")

    def test_discard_staging(self):
        first = self._first()
        run = self._stage(2)
        count = self.replacements()
        _check(self.rows(run.staging_fqn) == [{"id": 2}], "Staging missing before discard")
        for _ in range(2):
            self.publisher.discard_staging(run)
            _check(self.rows(run.staging_fqn) is None, "Discard retained staging")
            _check(self.visible() == ((1,), first.run_id), "Discard changed publication")
            _check(self.replacements() == count, "Discard replaced target")

    def test_completed_replay(self):
        run = self._first()
        count = self.replacements()
        self._commit(run, None)
        _check(self.replacements() == count, "Replay doubled promotion")
        _check(self.visible() == ((1,), run.run_id), "Replay changed publication")

    def _expect_refusal(self, run, previous, error_type, message):
        state = self.stored_state(run)
        before = self.visible(), self.replacements(), self.rows(run.staging_fqn)
        try:
            self.publisher.commit_validated(run, self.definition, previous)
        except error_type as exc:
            _check(message in str(exc), "Unexpected publication refusal")
        else:
            raise AssertionError(f"Missing refusal: {message}")
        _check(self.stored_state(run) == state, "Refusal advanced run")
        _check(
            before == (self.visible(), self.replacements(), self.rows(run.staging_fqn)),
            "Refusal changed target, certification or staging",
        )

    def test_foreign_validation(self):
        other = self._stage(1)
        run = self._stage(2)
        self.validate(run)
        for kind in ("records", "results"):
            with self.foreign_validation(run, other, kind):
                self._expect_refusal(run, None, ValueError, "Validation belongs to another run")

    def test_incomplete_validation(self):
        run = self._stage(2)
        self.validate(run, complete=False)
        self._expect_refusal(run, None, ValueError, "Validation incomplete")

    def test_previous_version_conflict(self):
        first = self._first()
        run = self._stage(2)
        self.validate(run)
        self._expect_refusal(
            run, None, ConcurrentPublicationConflict, "Concurrent publication conflict"
        )
        self._expect_refusal(
            run,
            str(uuid4()),
            ConcurrentPublicationConflict,
            "Concurrent publication conflict",
        )
        self._commit(run, first.run_id)
        _check(
            self.visible() == ((2,), run.run_id),
            "Successor missing definitive certification",
        )

        self._expect_refusal(
            run, None, ConcurrentPublicationConflict, "Concurrent publication conflict"
        )
        count = self.replacements()
        self._commit(run, first.run_id)
        self._commit(first, None)
        _check(self.replacements() == count, "Replay doubled promotion")
        _check(self.visible() == ((2,), run.run_id), "Replay changed publication")

    def test_failed_validation_and_quarantine(self):
        good = self._first()
        run = self._stage(2, None)
        results = self.validate(run)
        self._expect_refusal(run, good.run_id, ValueError, "critical")
        result = self.publisher.quarantine(run, self.definition, results)
        _check(
            self.stored_state(run) == "QUARANTINED" and result.run_id == run.run_id,
            "Quarantine identity lost",
        )
        _check(
            result.quarantine_fqn.split(".")[-2] == self.publisher.quarantine_schema,
            "Wrong quarantine schema",
        )
        snapshot = self.rows(result.quarantine_fqn)
        expected = {(2, ""), (None, "NullCheck:0")}
        _check(
            len(snapshot) == 2
            and {(r["id"], r["_violations"]) for r in snapshot} == expected,
            "Quarantine rows or violations lost",
        )
        _check(
            all(
                (r["_run_id"], r["_contract_version"])
                == (run.run_id, self.definition.contract_version)
                for r in snapshot
            ),
            "Quarantine markers lost",
        )
        _check(self.rows(run.staging_fqn) is None, "Quarantined staging retained")
        _check(self.visible() == ((1,), good.run_id), "Last good publication lost")

    def test_declared_profile(self):
        _check(
            type(self.expected_atomic) is bool
            and self.publisher.atomic is self.expected_atomic,
            "Incorrect atomic publication profile",
        )

        _check(
            type(getattr(self.publisher, "concurrent_writers", None)) is bool,
            "Missing concurrent writers profile",
        )

    def test_concurrent_publication(self):
        self.test_declared_profile()
        if not self.publisher.concurrent_writers:
            raise SkipTest("Independent writers require external serialization")
        first = self._first()
        candidates = [self._stage(2), self._stage(3)]
        for run in candidates:
            self.validate(run)
        ready = Barrier(2)
        connections = [None, None]

        def publish(index):
            run = candidates[index]
            with self.writer() as (connection, publisher):
                connections[index] = connection
                rows, previous = self.read_on(connection)
                ready.wait(timeout=30)
                _check(connections[0] is not connections[1], "Writers share a connection")
                _check((rows, previous) == ((1,), first.run_id), "Writers read different predecessors")
                try:
                    result = publisher.commit_validated(run, self.definition, previous)
                except ConcurrentPublicationConflict as exc:
                    _check(str(exc) == "Concurrent publication conflict", "Unexpected writer conflict")
                    return False
                _check(result.run_id == run.run_id and result.state == RunState.PROMOTED,
                       "Promotion identity lost")
                return True

        with ThreadPoolExecutor(max_workers=2) as pool:
            outcomes = list(pool.map(publish, range(2)))
        _check(sum(outcomes) == 1, "Concurrent writers did not produce exactly one winner")
        winner = outcomes.index(True)
        _check(self.visible() == ((2 + winner,), candidates[winner].run_id)
               and self.stored_state(candidates[winner]) == "PROMOTED"
               and self.stored_state(candidates[1 - winner]) != "PROMOTED",
               "Concurrent publication certified the wrong content")

    def test_atomic_publication(self):
        self.test_declared_profile()
        if not self.publisher.atomic:
            raise SkipTest("Atomic publication unavailable on this surface")
        first = self._first()
        run = self._stage(2)
        self.validate(run)
        old = ((1,), first.run_id)
        new = ((2,), run.run_id)
        count = self.replacements()
        with self.second_connection() as reader:
            _check(reader is not self.writer_connection, "Second connection is the writer session")
            interrupted = False

            def fail():
                nonlocal interrupted
                # The replacement itself is the isolation probe. A counter alone
                # could advance on entry to write_table, before it changed data.
                _check(self.replacements() == count + 1
                       and self.read_on(self.writer_connection) == (new[0], old[1]),
                       "Fault occurred before physical replacement")
                _check(self.read_on(reader) == old,
                       "Inconsistent publication visible to second connection")
                interrupted = True
                raise _InjectedFailure()

            with self.after_replacement(fail):
                try:
                    self._commit(run, first.run_id)
                except _InjectedFailure:
                    pass
                else:
                    raise AssertionError("Replacement fault did not interrupt publication")
            _check(interrupted, "Replacement fault was not observed")

        with self.second_connection() as reader:
            _check(reader is not self.writer_connection, "Second connection is the writer session")
            _check(self.read_on(reader) in (old, new), "Mixed publication after recovery")
            self._commit(run, first.run_id)
            _check(self.read_on(reader) == new, "Committed publication invisible to second connection")
