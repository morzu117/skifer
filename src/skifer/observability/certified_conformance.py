"""Runner-independent certified publication checks for disposable targets."""

from __future__ import annotations

from unittest import SkipTest
from uuid import uuid4

from skifer.observability.certification import ContractDefinition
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

    def second_connection(self):
        """Context manager opening an independent reader yielding a fresh visible() read per call."""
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

    def test_completed_replay(self):
        run = self._first()
        count = self.replacements()
        self._commit(run, None)
        _check(self.replacements() == count, "Replay doubled promotion")
        _check(self.visible() == ((1,), run.run_id), "Replay changed publication")

    def _expect_refusal(self, run, previous, error_type, message):
        before = self.visible(), self.replacements(), self.rows(run.staging_fqn)
        try:
            self.publisher.commit_validated(run, self.definition, previous)
        except error_type as exc:
            _check(message in str(exc), "Unexpected publication refusal")
        else:
            raise AssertionError(f"Missing refusal: {message}")
        _check(self.stored_state(run) == "STAGED", "Refusal advanced run")
        _check(
            before == (self.visible(), self.replacements(), self.rows(run.staging_fqn)),
            "Refusal changed target, certification or staging",
        )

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

    def test_atomic_publication(self):
        self.test_declared_profile()
        if not self.publisher.atomic:
            raise SkipTest("Atomic publication unavailable on this surface")
        first = self._first()
        run = self._stage(2)
        self.validate(run)
        old = ((1,), first.run_id)
        observations = []
        with self.second_connection() as read:

            def fail():
                observations.append(read())
                raise _InjectedFailure()

            with self.after_replacement(fail):
                try:
                    self._commit(run, first.run_id)
                except _InjectedFailure:
                    pass
                else:
                    raise AssertionError(
                        "Replacement fault did not interrupt publication"
                    )
            _check(
                observations == [old] and read() == old,
                "Inconsistent publication visible to second connection",
            )
            self._commit(run, first.run_id)
            _check(
                read() == ((2,), run.run_id),
                "Committed publication invisible to second connection",
            )
