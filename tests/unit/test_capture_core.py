from __future__ import annotations

import json
import socket
import sqlite3
import tempfile
import threading
import time
import unittest
from concurrent.futures import ThreadPoolExecutor
from contextlib import closing, contextmanager
from dataclasses import replace
from inspect import signature
from pathlib import Path
from typing import Any
from unittest import mock

from sightglass.contracts.capture import CaptureCeiling, CaptureProtocolError, CaptureRequest
from sightglass.contracts.errors import ErrorCode, SightglassError
from sightglass.mcp.tools import ReaderTools
from sightglass.operations import operation_budget
from sightglass.reader.service import ReaderService
from sightglass.runtime.activation import write_activation
from sightglass.runtime.capture_core import CoreCapture
from sightglass.runtime.config import SightglassConfig
from sightglass.runtime.edge import EdgeSpool
from sightglass.runtime.edge_relay import (
    CaptureWaitTimeout,
    EdgeSession,
    FramedStream,
    PreparedRemoteCapture,
    edge_token_hash,
)
from sightglass.source.capture import CaptureExecutor
from sightglass.source.capture.codec import SealedCapture
from sightglass.source.remote import RemoteCaptureProvider, RemoteCaptureSettings
from sightglass.source.synthetic import create_synthetic_source
from tests.fixtures.factory import build_test_stack


class CoreCaptureTests(unittest.TestCase):
    def setUp(self) -> None:
        self.temp = tempfile.TemporaryDirectory()
        self.addCleanup(self.temp.cleanup)
        self.root = Path(self.temp.name)
        source = create_synthetic_source(self.root / "source")
        self.source_root = source
        provider, repository, baseline, _ = build_test_stack(
            source,
            self.root / "state" / "window.db",
            default_projection=None,
        )
        baseline.sync_source_once(initial_tail=200)
        self.baseline = baseline
        self.provider, self.repository = provider, repository
        self.group = repository.conversation_id_for(
            repository.account_id_for("synthetic-account-demo"),
            "conv_group",
        )
        self.token = "synthetic-separate-edge-capability"
        self.settings = RemoteCaptureSettings(
            "synthetic-origin-instance",
            "synthetic-account-demo",
            frozenset({"conv_group", "conv_direct"}),
            "synthetic-egress-v1",
            "synthetic-stream-v1",
            edge_token_hash(self.token),
            self.root / "capture.sock",
            provider.descriptor,
        )
        remote = RemoteCaptureProvider(self.settings)
        self.service = ReaderService(
            remote, repository, baseline.reader, baseline.token_codec, default_view="replica"
        )
        self.tools = ReaderTools(self.service)
        self.config = replace(
            SightglassConfig.create(self.root / "state", source),
            source_kind="remote-capture",
            source_instance_id=self.settings.source_instance_id,
            reader_default_view="replica",
            activation_generation="synthetic-core-generation",
            activation_path=self.root / "owner",
        )
        assert self.config.activation_path is not None
        write_activation(
            self.config.activation_path,
            generation=self.config.activation_generation,
            state="active",
            role="core",
            namespace=self.config.window_db_path,
        )
        self.core = CoreCapture(self.service, self.config)
        self.core.start()
        self.addCleanup(self.core.close)
        self.executor = CaptureExecutor(
            provider,
            CaptureCeiling(
                self.settings.account_id, self.settings.conversations, self.settings.egress_revision
            ),
            source_instance_id=self.settings.source_instance_id,
        )
        self.spool = EdgeSpool.initialize(
            self.root / "edge",
            source_instance_id=self.settings.source_instance_id,
            account_id=self.settings.account_id,
            origin_epoch=self.executor.origin_epoch,
            stream_epoch=self.settings.stream_epoch,
        )
        self.addCleanup(self.spool.close)
        self.edge_socket: socket.socket | None = None
        self.edge_thread: threading.Thread | None = None
        self.edge_stop = threading.Event()
        self.addCleanup(self.stop_edge)

    def test_selected_background_cancel_releases_stream_for_fresh_foreground(self) -> None:
        from sightglass.operations import check_operation_budget

        started, release, cancelled = threading.Event(), threading.Event(), threading.Event()
        original = self.executor._execute
        envelopes = []
        capture = self.executor.capture

        def slow(request, snapshot):
            if request.operation == "catalog":
                started.set()
                while not release.wait(.005):
                    check_operation_budget()
            return original(request, snapshot)

        def observe(*args, **kwargs):
            result = capture(*args, **kwargs)
            envelopes.append(result)
            return result

        def background():
            with operation_budget(20, cancelled=cancelled):
                self.core.sync_once()

        self.addCleanup(release.set)
        with (mock.patch.object(self.executor, "_execute", side_effect=slow),
              mock.patch.object(self.executor, "capture", side_effect=observe),
              ThreadPoolExecutor(max_workers=1) as pool):
            self.start_edge()
            waiter = pool.submit(background)
            self.assertTrue(started.wait(2))
            begin = time.monotonic()
            cancelled.set()
            with self.assertRaises(SightglassError):
                waiter.result(timeout=1)
            # Source stays blocked until it observes the remote cancellation;
            # the old implementation exhausts this foreground budget.
            with operation_budget(3):
                page = self.call(
                    "wechat_read_messages", mode="recent", conversation_id=self.group,
                    refresh=True, limit=1, voice="off", include_resources="none",
                )
            self.assertLess(time.monotonic() - begin, 3)
            self.assertEqual(page["source_receipt"]["view"], "fresh")
            self.assertFalse(release.is_set())
            self.assertEqual(envelopes[0].document().receipt.terminal, "cancelled")
            ack = self.core.receiver.lookup_terminal(envelopes[0])
            assert ack is not None
            self.assertEqual(ack.terminal, "cancelled")
            self.assertEqual(envelopes[0].document().origin.sequence, 1)
            self.assertEqual(envelopes[1].document().origin.sequence, 2)

    def test_disconnect_during_selected_source_seals_and_replays_without_reissue(self) -> None:
        from sightglass.operations import check_operation_budget

        started = threading.Event()
        original = self.executor._execute
        calls = []

        def slow(request, snapshot):
            calls.append(request.request_id)
            if request.operation == "catalog":
                started.set()
                while True:
                    time.sleep(.005)
                    check_operation_budget()
            return original(request, snapshot)

        with (mock.patch.object(self.executor, "_execute", side_effect=slow),
              ThreadPoolExecutor(max_workers=1) as pool):
            self.start_edge()
            waiter = pool.submit(self.core.sync_once)
            self.assertTrue(started.wait(2))
            self.stop_edge()
            assert self.edge_thread is not None
            self.assertFalse(self.edge_thread.is_alive())
            with self.assertRaises(SightglassError):
                waiter.result(timeout=2)
            pending = self.spool.pending()
            assert pending is not None
            self.assertEqual(pending.document().receipt.terminal, "cancelled")
            self.edge_stop.clear()
            self.start_edge()
            deadline = time.monotonic() + 3
            while self.spool.pending() is not None and time.monotonic() < deadline:
                time.sleep(.005)
            self.assertIsNone(self.spool.pending())
            self.assertEqual(len(calls), 1)
            self.assertIsNotNone(self.core.receiver.lookup_terminal(pending))
            self.assertEqual(self.spool.next_sequence, 2)
            self.assertFalse(any(t.name == "capture-control" for t in threading.enumerate()))

    def test_selected_edge_budget_is_relative_and_bounded_by_caller(self) -> None:
        from sightglass.operations import check_operation_budget, operation_remaining_seconds

        budgets = []
        original = self.executor._execute

        def slow(request, snapshot):
            if request.operation == "catalog":
                budgets.append(operation_remaining_seconds())
                while True:
                    time.sleep(.005)
                    check_operation_budget()
            return original(request, snapshot)

        with mock.patch.object(self.executor, "_execute", side_effect=slow):
            self.start_edge()
            with self.assertRaises(SightglassError):
                with operation_budget(.3):
                    self.core.sync_once()
            self.assertEqual(len(budgets), 1)
            self.assertGreater(budgets[0], 0)
            self.assertLessEqual(budgets[0], .3)
            with operation_budget(3):
                page = self.call(
                    "wechat_read_messages", mode="recent", conversation_id=self.group,
                    refresh=True, limit=1, voice="off", include_resources="none",
                )
            self.assertEqual(page["source_receipt"]["view"], "fresh")

    def start_edge(self) -> None:
        connection = socket.socket(socket.AF_UNIX, socket.SOCK_STREAM)
        connection.connect(str(self.settings.socket_path))
        self.edge_socket = connection

        def run() -> None:
            try:
                with connection.makefile("rb") as reader, connection.makefile("wb") as writer:
                    EdgeSession(
                        self.executor,
                        self.spool,
                        token=self.token,
                        core_generation=self.config.activation_generation,
                    ).run(
                        FramedStream(reader, writer),
                        stop=self.edge_stop,
                    )
            except (OSError, RuntimeError, ValueError):
                if not self.edge_stop.is_set():
                    raise

        self.edge_thread = threading.Thread(target=run, daemon=True)
        self.edge_thread.start()
        deadline = time.monotonic() + 2
        while not self.core.broker.connected and time.monotonic() < deadline:
            self.edge_stop.wait(0.005)
        self.assertTrue(self.core.broker.connected)

    def stop_edge(self) -> None:
        self.edge_stop.set()
        if self.edge_socket is not None:
            try:
                self.edge_socket.shutdown(socket.SHUT_RDWR)
            except OSError:
                pass
            self.edge_socket.close()
        if self.edge_thread is not None:
            self.edge_thread.join(timeout=2)

    def call(self, name: str, **arguments):
        return self.core.call(name, arguments, lambda: getattr(self.tools, name)(**arguments))

    def _unfinalized_catalog_ticket(self, *, expired: bool = False) -> PreparedRemoteCapture:
        request = CaptureRequest(
            "synthetic-unfinalized-catalog", "catalog", self.settings.account_id,
            self.core.expected.policy_revision,
        )
        self.core._record_request(request)
        envelope = self.executor.capture(
            request, stream_epoch=self.settings.stream_epoch, sequence=1,
            batch_id="synthetic-unfinalized-batch",
        )
        if expired:
            document = envelope.document()
            envelope = SealedCapture.seal(
                replace(
                    document,
                    origin=replace(document.origin, captured_at="2000-01-01T00:00:00+00:00"),
                    receipt=replace(
                        document.receipt, sealed_at="2000-01-01T00:00:00+00:00",
                        fresh_until="2000-01-01T00:01:00+00:00",
                    ),
                )
            )
        with ThreadPoolExecutor(max_workers=1) as pool:
            waiter = pool.submit(self.core.broker.submit, request, timeout=2)
            with self.core.broker._condition:
                self.assertTrue(
                    self.core.broker._condition.wait_for(lambda: bool(self.core.broker._queue), 1)
                )
            self.assertIsNotNone(self.core.broker._next_work())
            ticket = self.core.broker._receive_capture(envelope)
            self.assertIs(waiter.result(timeout=1), ticket)
        assert isinstance(ticket, PreparedRemoteCapture)
        return ticket

    def test_failed_catalog_reject_detaches_caller_for_exact_durable_recovery(self) -> None:
        from sightglass.runtime.capture_journal import CAPTURE_REQUEST_TOOL, _identity

        ticket = self._unfinalized_catalog_ticket()
        original = self.core.journal.record_terminal

        def fail_after_write(document, ack):
            original(document, ack)
            raise SightglassError(ErrorCode.SERVICE_BUSY, retryable=True)

        with mock.patch.object(self.core.journal, "record_terminal", side_effect=fail_after_write):
            with self.assertRaises(SightglassError):
                self.core._reject(ticket)
        self.assertIsNone(ticket.durable_ack)
        self.assertIsNone(self.core.receiver.lookup_terminal(ticket.envelope))
        with self.core.database.connection() as connection:
            row = connection.execute(
                "SELECT outcome FROM access_receipts WHERE receipt_id=? AND tool_name=?",
                (_identity("request", ticket.request.request_id), CAPTURE_REQUEST_TOOL),
            ).fetchone()
        self.assertEqual(row[0], "pending")
        replayed = self.core.broker._receive_capture(ticket.envelope)
        self.assertIs(replayed, ticket)
        ack = ticket.durable_ack
        assert ack is not None
        self.assertEqual(ack.terminal, "rejected")
        self.assertEqual(self.core.receiver.lookup_terminal(ticket.envelope), ack)
        with self.core.database.connection() as connection:
            row = connection.execute(
                "SELECT outcome FROM access_receipts WHERE receipt_id=? AND tool_name=?",
                (_identity("request", ticket.request.request_id), CAPTURE_REQUEST_TOOL),
            ).fetchone()
        self.assertEqual(row[0], "rejected")

    def test_expired_abandoned_ticket_can_reject_but_cannot_admit_new_body(self) -> None:
        ticket = self._unfinalized_catalog_ticket(expired=True)
        with self.assertRaisesRegex(CaptureProtocolError, "fresh_receipt_expired"):
            self.core.receiver.admit(
                self.core.receiver.prepare(ticket.envelope),
                lambda *_: self.fail("expired capture body was admitted"),
                receipt_id="synthetic-expired-must-not-accept",
            )
        self.assertIsNone(self.core.receiver.lookup_terminal(ticket.envelope))
        self.core.broker.abandon(ticket)
        self.assertIs(self.core.broker._receive_capture(ticket.envelope), ticket)
        ack = ticket.durable_ack
        assert ack is not None
        self.assertEqual(ack.terminal, "rejected")
        self.assertEqual(self.core.receiver.lookup_terminal(ticket.envelope), ack)

    def test_unknown_exact_replays_fail_closed_on_every_recovery_attempt(self) -> None:
        request = CaptureRequest(
            "synthetic-unknown-catalog", "catalog", self.settings.account_id,
            self.core.expected.policy_revision,
        )
        envelope = self.executor.capture(
            request, stream_epoch=self.settings.stream_epoch, sequence=1,
            batch_id="synthetic-unknown-batch",
        )
        for _ in range(2):
            with self.assertRaisesRegex(CaptureProtocolError, "requires_operator_recovery"):
                self.core.broker._receive_capture(envelope)
            self.assertIsNone(self.core.receiver.lookup_terminal(envelope))

    def _assert_tightened_policy_replay(self, *, legacy: bool) -> None:
        from sightglass.runtime.capture_journal import CAPTURE_REQUEST_TOOL, _identity

        ticket = self._unfinalized_catalog_ticket()
        self.spool.store(ticket.envelope)
        if legacy:
            with self.core.database.transaction() as connection:
                row = connection.execute(
                    "SELECT warning_codes_json FROM access_receipts WHERE receipt_id=?",
                    (_identity("request", ticket.request.request_id),),
                ).fetchone()
                binding = json.loads(row[0])
                del binding["expectation"]
                connection.execute(
                    "UPDATE access_receipts SET warning_codes_json=? WHERE receipt_id=?",
                    (json.dumps(binding), _identity("request", ticket.request.request_id)),
                )
        with self.core.database.connection() as connection:
            before = tuple(
                connection.execute(f"SELECT COUNT(*) FROM {table}").fetchone()[0]
                for table in ("messages", "message_observations", "reader_update_cursors"))
            reader_state = [tuple(row) for row in connection.execute(
                "SELECT * FROM reader_update_cursors ORDER BY rowid")]
        self.core.close()
        self.service.reader.policy = replace(
            self.service.reader.policy, denied_conversation_ids=frozenset({self.group}))
        self.core = CoreCapture(self.service, self.config)
        self.core.start()
        self.addCleanup(self.core.close)
        with self.assertRaises(SightglassError):
            self.core._authorize(ticket.request)
        with self.core.database.transaction(maintenance=True):
            self.core._recover(ticket)
            self.assertIsNone(ticket.durable_ack, "ACK escaped before outer commit")
        ack = ticket.durable_ack
        assert ack is not None
        self.assertEqual(ack.terminal, "rejected")
        # Simulate losing that ACK and restarting the Core once more. Exact
        # durable terminal replay remains valid under today's denied scope.
        self.core.close()
        self.core = CoreCapture(self.service, self.config)
        self.core.start()
        self.addCleanup(self.core.close)
        self.assertEqual(self.core.broker._receive_capture(ticket.envelope), ack)
        self.assertIsNotNone(self.spool.pending())
        self.spool.acknowledge(ack)
        self.assertIsNone(self.spool.pending())
        with self.core.database.connection() as connection:
            after = tuple(
                connection.execute(f"SELECT COUNT(*) FROM {table}").fetchone()[0]
                for table in ("messages", "message_observations", "reader_update_cursors"))
            outcome = connection.execute(
                "SELECT outcome FROM access_receipts WHERE receipt_id=? AND tool_name=?",
                (_identity("request", ticket.request.request_id), CAPTURE_REQUEST_TOOL),
            ).fetchone()[0]
            self.assertEqual(reader_state, [tuple(row) for row in connection.execute(
                "SELECT * FROM reader_update_cursors ORDER BY rowid")])
        self.assertEqual(before, after)
        self.assertEqual(outcome, "rejected")
        self.assertEqual(self.spool.next_sequence, 2)
        self.start_edge()
        result = self.call("wechat_find_conversations", query="Synthetic")
        self.assertNotEqual(result.get("ok"), False, result)
        self.stop_edge()

    def test_policy_tightening_restart_and_lost_ack_reject_only(self) -> None:
        self._assert_tightened_policy_replay(legacy=False)

    def test_installed_legacy_request_policy_tightening_rejects_only(self) -> None:
        self._assert_tightened_policy_replay(legacy=True)

    def test_recovery_rejects_conflicting_exact_request_without_terminal(self) -> None:
        ticket = self._unfinalized_catalog_ticket()
        document = ticket.envelope.document()
        conflict = PreparedRemoteCapture(SealedCapture.seal(replace(
            document, request=replace(document.request, limit=document.request.limit + 1))))
        with self.assertRaisesRegex(CaptureProtocolError, "binding_mismatch"):
            self.core._recover(conflict)
        self.assertIsNone(conflict.durable_ack)
        self.assertIsNone(self.core.receiver.lookup_terminal(conflict.envelope))
        self.assertIsNone(self.core.journal.stream_position(
            self.settings.source_instance_id, self.settings.account_id))

    def test_replay_recovery_checks_current_owner_before_terminal_write(self) -> None:
        ticket = self._unfinalized_catalog_ticket()
        self.core.broker.abandon(ticket)
        assert self.config.activation_path is not None
        write_activation(
            self.config.activation_path, generation=self.config.activation_generation,
            state="revoked", role="core", namespace=self.config.window_db_path,
            expected_generation=self.config.activation_generation,
        )
        with self.assertRaisesRegex(RuntimeError, "active core ownership"):
            self.core.broker._receive_capture(ticket.envelope)
        self.assertIsNone(ticket.durable_ack)
        self.assertIsNone(self.core.receiver.lookup_terminal(ticket.envelope))

    def test_fresh_capture_accepts_the_complete_mcp_proxy_defaults(self) -> None:
        self.start_edge()
        bound = signature(ReaderTools.wechat_read_messages).bind(
            self.tools, mode="recent", conversation_id=self.group, view="fresh", limit=1
        )
        bound.apply_defaults()
        arguments = dict(bound.arguments)
        arguments.pop("self")
        self.assertIsNone(arguments["participant_ids"])
        result = self.call("wechat_read_messages", **arguments)
        self.assertNotEqual(result.get("ok"), False, result)
        self.assertEqual(len(result["messages"]), 1)
        position = self.core.journal.stream_position(
            self.settings.source_instance_id, self.settings.account_id
        )
        assert position is not None
        self.assertEqual(position.next_sequence, 2)

    def append(self, identity: str = "synthetic-capture-next") -> None:
        with closing(sqlite3.connect(self.source_root / "messages-2.db")) as connection:
            connection.execute(
                "INSERT INTO messages(source_message_id,source_conversation_id,source_time_raw,"
                "sent_at_utc,observed_at_utc,sort_seq,source_rowid,wechat_type,raw_content,is_outgoing,"
                "sender_internal_id,sender_local_token,sender_surface_label,resources_json) "
                "VALUES(?,'conv_group','2026-09-13T09:07:00+00:00',"
                "'2026-09-13T09:07:00+00:00','2026-09-13T11:00:00+00:00',10,100,1,"
                "'wxid_demo_member:\nSynthetic captured update',0,'wxid_demo_member',NULL,"
                "'Synthetic participant','[]')",
                (identity,),
            )
            connection.commit()
        path = self.source_root / "source.json"
        value = json.loads(path.read_text())
        value["shards"][1]["generation_id"] = "synthetic-capture-generation-next"
        path.write_text(json.dumps(value))

    def test_offline_replica_remains_usable_and_fresh_fails_without_source_open(self) -> None:
        with mock.patch.object(self.provider, "session", side_effect=AssertionError("no source")):
            page = self.call("wechat_read_messages", mode="recent", conversation_id=self.group)
            self.assertIn("schema", page)
            self.assertNotEqual(page.get("ok"), False, page)
            search = self.call("wechat_search_messages", query="Synthetic")
            self.assertNotEqual(search.get("ok"), False, search)
        with self.assertRaises(SightglassError) as error:
            self.call(
                "wechat_read_messages", mode="recent", conversation_id=self.group, view="fresh"
            )
        self.assertEqual(error.exception.code, ErrorCode.SERVICE_UNAVAILABLE)
        self.assertIsNone(
            self.core.journal.stream_position(
                self.settings.source_instance_id,
                self.settings.account_id,
            )
        )

    def test_replica_status_reports_edge_transport_without_source_or_capture_confirmation(
        self,
    ) -> None:
        # The broker is the single transport-evidence owner. Status must reflect a live
        # edge connection without opening the source, initiating capture, or claiming a
        # fresh capture confirmation.
        with (
            mock.patch.object(
                self.provider, "session", side_effect=AssertionError("status opened source")
            ),
            mock.patch.object(
                self.provider, "snapshot", side_effect=AssertionError("status opened source")
            ),
            mock.patch.object(
                self.core, "_submit", side_effect=AssertionError("status requested capture")
            ),
        ):
            disconnected = self.service.status()
            self.assertEqual(disconnected["read_plane"]["default_view"], "replica")
            self.assertEqual(
                disconnected["read_plane"]["capture_transport"], "edge_disconnected"
            )
            self.assertEqual(disconnected["readiness"]["live_refresh"], "degraded")
            self.assertFalse(disconnected["read_plane"]["live_refresh_available"])
            self.assertFalse(disconnected["read_plane"]["live_refresh_confirmed"])
            self.assertIn("replica_view_not_live", disconnected["source"]["warnings"])

            self.start_edge()
            connected = self.service.status()
            self.assertEqual(connected["read_plane"]["capture_transport"], "edge_connected")
            # Connected transport is evidence, not confirmation: a fresh request can be
            # initiated, but source facts remain unconfirmed and readiness is explicitly
            # awaiting confirmation.
            self.assertEqual(connected["readiness"]["live_refresh"], "awaiting_confirmation")
            self.assertTrue(connected["read_plane"]["live_refresh_available"])
            self.assertFalse(connected["read_plane"]["live_refresh_confirmed"])
            self.assertIn("replica_view_not_live", connected["source"]["warnings"])
            self.assertEqual(connected["source"]["source_state"], "unknown")
            self.assertFalse(connected["source"]["available"])
        # The broker remains the sole source of transport evidence.
        self.assertEqual(self.core.transport_evidence(), "edge_connected")
        self.assertEqual(self.core.status()["edge_connected"], True)
        self.stop_edge()
        deadline = time.monotonic() + 2
        while self.core.broker.connected and time.monotonic() < deadline:
            time.sleep(0.005)
        self.assertEqual(self.core.transport_evidence(), "edge_disconnected")
        self.assertEqual(
            self.service.status()["read_plane"]["capture_transport"], "edge_disconnected"
        )

    def test_fresh_ack_capture_and_lost_response_replay_share_one_commit(self) -> None:
        first = self.call("wechat_read_messages", mode="updates", conversation_id=self.group)
        self.assertIsNotNone(first["page"]["delivery_id"], first)
        delivery_id = first["page"]["delivery_id"]
        self.append()
        self.start_edge()
        arguments = dict(
            mode="updates",
            conversation_id=self.group,
            view="fresh",
            ack_delivery_id=delivery_id,
            request_id="synthetic-lost-response",
        )
        result = self.call("wechat_read_messages", **arguments)
        self.assertNotEqual(result.get("ok"), False, result)
        delivery = self.repository.delivery(delivery_id)
        assert delivery is not None
        self.assertEqual(delivery["status"], "acknowledged")
        position = self.core.journal.stream_position(
            self.settings.source_instance_id,
            self.settings.account_id,
        )
        assert position is not None
        self.assertEqual(position.next_sequence, 2)
        self.stop_edge()
        replay = self.call("wechat_read_messages", **arguments)
        self.assertEqual(replay, result)
        self.assertEqual(self.service._projection_inventory_epoch(), self.executor.origin_epoch)

    def test_reader_and_receive_state_rollback_together_before_terminal_rejection(self) -> None:
        first = self.call("wechat_read_messages", mode="updates", conversation_id=self.group)
        delivery_id = first["page"]["delivery_id"]
        self.append()
        self.start_edge()
        original = self.core.journal.record_terminal
        failures = [True]

        def fail_once(document, ack):
            if failures:
                failures.pop()
                raise RuntimeError("synthetic final receive failure")
            return original(document, ack)

        with mock.patch.object(self.core.journal, "record_terminal", side_effect=fail_once):
            result = self.call(
                "wechat_read_messages",
                mode="updates",
                conversation_id=self.group,
                view="fresh",
                ack_delivery_id=delivery_id,
                request_id="synthetic-rollback",
            )
        self.assertEqual(result.get("ok"), False, result)
        delivery = self.repository.delivery(delivery_id)
        assert delivery is not None
        self.assertEqual(delivery["status"], "pending")
        with self.repository.database.connection() as connection:
            admitted = connection.execute(
                "SELECT 1 FROM messages WHERE source_message_id='synthetic-capture-next'"
            ).fetchone()
            outcomes = connection.execute(
                "SELECT outcome FROM access_receipts "
                "WHERE tool_name='_sightglass_updates_request.v1'"
            ).fetchall()
        self.assertIsNone(admitted)
        self.assertEqual(outcomes, [])
        position = self.core.journal.stream_position(
            self.settings.source_instance_id,
            self.settings.account_id,
        )
        assert position is not None
        self.assertEqual(position.next_sequence, 2)

    def test_catalog_background_sync_and_resource_capture_use_same_core_journal(self) -> None:
        self.append()
        self.start_edge()
        self.core.sync_once()  # full allowed catalog, no message coverage manufactured
        synced = [self.core.sync_once(), self.core.sync_once()]
        self.assertEqual(sum(item["message_count"] for item in synced), 1)
        with self.repository.database.connection() as connection:
            resource = connection.execute(
                "SELECT resource_id FROM resources WHERE mime_type='text/markdown'"
            ).fetchone()
        assert resource is not None
        with mock.patch.object(
            self.provider, "get_message", side_effect=AssertionError("no owner")
        ):
            result = self.call("wechat_read_resource", resource_id=resource[0], mode="original")
        self.assertFalse(result.isError, result)
        self.stop_edge()
        cached = self.call("wechat_read_resource", resource_id=resource[0], mode="original")
        self.assertFalse(cached.isError, cached)
        self.assertEqual(cached.content[1:], result.content[1:])
        position = self.core.journal.stream_position(
            self.settings.source_instance_id,
            self.settings.account_id,
        )
        assert position is not None
        self.assertEqual(position.next_sequence, 5)

    def test_changing_catalog_yields_one_verified_tail_then_retries(self) -> None:
        account = self.repository.account_id_for(self.settings.account_id)
        direct = self.repository.conversation_id_for(account, "conv_direct")
        self.service.residency.set(direct, mode="on_demand")
        self.service.residency.set(self.group, mode="keep")
        self.start_edge()
        self.core.sync_once()
        self.append()
        self.core._catalog_due = 0.0
        execute = self.executor._execute
        operations = []

        def change_catalog_during_read(request, snapshot):
            response = execute(request, snapshot)
            operations.append(request.operation)
            if request.operation == "catalog":
                with closing(sqlite3.connect(self.source_root / "catalog.db")) as conn:
                    conn.execute("UPDATE conversations SET title=title || '!' "
                                 "WHERE source_conversation_id='conv_direct'")
                    conn.commit()
            return response

        def assert_drift():
            with self.assertRaises(SightglassError) as failure:
                self.core.sync_once()
            self.assertEqual(failure.exception.code, ErrorCode.SOURCE_GENERATION_CHANGED)

        def replica_bodies():
            page = self.call("wechat_read_messages", conversation_id=self.group, mode="recent",
                             view="replica", limit=5, voice="off", include_resources="none")
            self.assertEqual(page["source_receipt"]["view"], "replica")
            return [row[4] for row in page["messages"]]

        with mock.patch.object(self.executor, "_execute", side_effect=change_catalog_during_read):
            assert_drift()
            self.assertNotIn("Synthetic captured update", replica_bodies())
            self.assertEqual(self.core.sync_once()["message_count"], 1)
            self.assertIn("Synthetic captured update", replica_bodies())
            assert_drift()
            self.service.residency.set(self.group, mode="on_demand")
            assert_drift()
        self.assertEqual(operations, ["catalog", "range", "catalog", "catalog"])
        # With no collecting tails, recovery must still observe an actual catalog.
        self.core.sync_once()
        self.assertGreater(self.core._catalog_due, time.monotonic())

    def test_on_demand_catalog_activity_refreshes_without_a_body_capture(self) -> None:
        self.service.residency.set(self.group, mode="on_demand")
        preview = self.service.residency.stock_preview(self.group)
        self.service.residency.release_stock(self.group, plan=preview["plan"])
        tail_before = self.repository.source_conversation_state(self.group)
        self.start_edge()
        self.core.sync_once()
        account_id = self.repository.account_id_for(self.settings.account_id)
        before = self.repository.source_catalog_state(account_id)
        assert before is not None

        with closing(sqlite3.connect(self.source_root / "catalog.db")) as connection:
            connection.execute(
                "UPDATE conversations SET last_message_at_utc=? "
                "WHERE source_conversation_id='conv_group'",
                ("2026-09-13T09:08:00+00:00",),
            )
            connection.commit()

        # A due catalog capture observes source metadata; an on-demand conversation
        # must not need a body capture merely to refresh its inbox activity.
        self.core._catalog_due = 0.0
        original_session = self.provider.session
        catalog_sessions, body_sessions = [], []

        @contextmanager
        def catalog_only_session(scope: Any) -> Any:
            if scope.kind == "catalog":
                catalog_sessions.append(scope)
            else:
                body_sessions.append(scope)
                raise AssertionError("catalog refresh opened a conversation body session")
            with original_session(scope) as snapshot:
                yield snapshot

        with mock.patch.object(self.provider, "session", side_effect=catalog_only_session):
            self.core.sync_once()

        self.assertEqual(len(catalog_sessions), 1)
        self.assertEqual(body_sessions, [])
        self.assertEqual(catalog_sessions[0].kind, "catalog")
        after = self.repository.source_catalog_state(account_id)
        assert after is not None
        self.assertNotEqual(after["last_observed_at"], before["last_observed_at"])
        inbox = self.call("wechat_read_inbox", kinds=["group"], include_latest="text")
        self.assertEqual(inbox.get("schema"), "sightglass.inbox-page.v2")
        item = next(
            item for item in inbox["items"] if item["conversation_id"] == self.group
        )
        self.assertEqual(item["last_message_at"], "2026-09-13T09:08:00.000000+00:00")
        self.assertEqual(item["latest_state"], "not_resident")
        self.assertEqual(self.repository.source_conversation_state(self.group), tail_before)

    def test_failed_round_robin_conversation_advances_only_the_attempt_cursor(self) -> None:
        self.start_edge()
        self.core.sync_once()
        account_id = self.repository.account_id_for(self.settings.account_id)
        catalog_state = self.repository.source_catalog_state(account_id)
        assert catalog_state is not None
        entries = [
            row
            for row in self.repository.account_conversations(account_id)
            if self.service.reader.policy.permits(str(row["conversation_id"]))
            and self.service._residency_decision(str(row["conversation_id"])).collect_bodies
            and str(row["source_conversation_id"]) in self.settings.conversations
        ]
        ordered = sorted(entries, key=lambda row: str(row["conversation_id"]))
        self.assertGreaterEqual(len(ordered), 2)
        chosen = ordered[0]
        successor = ordered[1]
        conversation_id = str(chosen["conversation_id"])
        with self.repository.database.transaction() as connection:
            connection.execute(
                "UPDATE source_catalog_state SET next_cursor_token=? WHERE account_id=?",
                (
                    self.service._encode_catalog_cursor(
                        account_id, str(chosen["conversation_id"])
                    ),
                    account_id,
                ),
            )
        before_failed = self.repository.source_conversation_state(conversation_id)
        before_successor = self.repository.source_conversation_state(
            str(successor["conversation_id"])
        )

        original = self.provider.session
        failed = False

        @contextmanager
        def fail_selected_once(
            scope: Any,
        ) -> Any:
            nonlocal failed
            if scope.conversation_source_id == str(chosen["source_conversation_id"]):
                failed = True
                raise SightglassError(
                    ErrorCode.SOURCE_INCOMPLETE,
                    retryable=True,
                    details={"warning_codes": ["source_build_binding_changed"]},
                )
            with original(scope) as snapshot:
                yield snapshot

        with mock.patch.object(self.provider, "session", side_effect=fail_selected_once):
            with self.assertRaises(SightglassError):
                self.core.sync_once()

        self.assertTrue(failed)
        self.assertEqual(
            self.repository.source_conversation_state(conversation_id),
            before_failed,
        )
        self.assertEqual(
            self.repository.source_conversation_state(str(successor["conversation_id"])),
            before_successor,
        )
        advanced = self.repository.source_catalog_state(account_id)
        assert advanced is not None
        self.assertEqual(
            self.service._decode_catalog_cursor(
                advanced["next_cursor_token"], account_id=account_id
            ),
            str(successor["conversation_id"]),
        )

        with mock.patch.object(self.provider, "session", wraps=original) as captured:
            result = self.core.sync_once()
        self.assertEqual(result["conversation_count"], 1)
        attempted = [call.args[0].conversation_source_id for call in captured.call_args_list]
        self.assertEqual(attempted, [str(successor["source_conversation_id"])])

    def test_capture_uses_remaining_caller_budget_after_edge_wait(self) -> None:
        self.start_edge()
        capture_started = threading.Event()
        release_capture = threading.Event()
        capture = self.executor.capture

        def delayed_capture(*args: Any, **kwargs: Any) -> Any:
            capture_started.set()
            if not release_capture.wait(3):
                raise TimeoutError("synthetic edge capture was not released")
            return capture(*args, **kwargs)

        def read() -> Any:
            with operation_budget(3):
                return self.call(
                    "wechat_read_messages", mode="recent", conversation_id=self.group,
                    refresh=True, limit=2, voice="off", include_resources="none",
                    response_profile="diagnostic",
                )

        with (
            mock.patch("sightglass.runtime.capture_core.CAPTURE_WAIT_SECONDS", .05),
            mock.patch.object(self.executor, "capture", side_effect=delayed_capture),
            ThreadPoolExecutor(max_workers=1) as pool,
        ):
            waiter = pool.submit(read)
            try:
                self.assertTrue(capture_started.wait(1))
                # The real relay finishes after the unbudgeted fallback, while
                # the original caller still has ample time to validate/admit it.
                time.sleep(.12)
            finally:
                release_capture.set()
            page = waiter.result(timeout=2)
        self.assertEqual(page["source_receipt"]["view"], "fresh")
        self.assertEqual(len(page["messages"]), 2)

    def test_backfill_paused_after_capture_rejects_without_waiting_for_finalization(self) -> None:
        self.start_edge()
        self.service.residency.set(self.group, mode="keep", keep_backfill=True)
        queued = self.core.catalog_call(
            lambda: self.service.queue_backfill(conversation_id=self.group, max_messages=10)
        )
        self.assertEqual(queued["queued_job_count"], 1)
        watermark = self.repository.observation_watermark()
        submit = self.core._submit
        tickets = []

        def pause_after_capture(values):
            ticket = submit(values)
            tickets.append(ticket)
            self.service.set_backfill_paused(True)
            return ticket

        with mock.patch.object(self.core, "_submit", side_effect=pause_after_capture):
            result = self.core.backfill_once()
        self.assertEqual(result["state"], "idle")
        self.assertEqual(len(tickets), 1)
        ack = tickets[0].durable_ack
        self.assertIsNotNone(ack)
        self.assertEqual(ack.terminal, "rejected")
        self.assertEqual(self.core.receiver.lookup_terminal(tickets[0].envelope), ack)
        self.assertEqual(self.repository.observation_watermark(), watermark)
        # The next real relay request must proceed without the 30-second orphan
        # ticket timeout, and pausing history must not pause ordinary fresh reads.
        with operation_budget(2):
            page = self.call(
                "wechat_read_messages", mode="recent", conversation_id=self.group,
                refresh=True, limit=1, voice="off", include_resources="none",
            )
        self.assertEqual(page["source_receipt"]["view"], "fresh")

    def test_capture_wait_timeout_advances_rotation_before_source_work(self) -> None:
        self.start_edge()
        self.core.sync_once()
        account_id = self.repository.account_id_for(self.settings.account_id)
        entries = [
            row
            for row in self.repository.account_conversations(account_id)
            if self.service.reader.policy.permits(str(row["conversation_id"]))
            and self.service._residency_decision(str(row["conversation_id"])).collect_bodies
            and str(row["source_conversation_id"]) in self.settings.conversations
        ]
        ordered = sorted(entries, key=lambda row: str(row["conversation_id"]))
        self.assertGreaterEqual(len(ordered), 2)
        chosen, successor = ordered[0], ordered[1]
        with self.repository.database.transaction() as connection:
            connection.execute(
                "UPDATE source_catalog_state SET next_cursor_token=? WHERE account_id=?",
                (
                    self.service._encode_catalog_cursor(
                        account_id, str(chosen["conversation_id"])
                    ),
                    account_id,
                ),
            )
        failed_id = str(chosen["conversation_id"])
        successor_id = str(successor["conversation_id"])
        before_failed = self.repository.source_conversation_state(failed_id)
        before_successor = self.repository.source_conversation_state(successor_id)
        before_sequence = self.core.journal.stream_position(
            self.settings.source_instance_id,
            self.settings.account_id,
        )

        def submit_after_budget_expires(*_args: Any, **_kwargs: Any) -> Any:
            time.sleep(2.05)
            raise CaptureWaitTimeout("synthetic capture wait timeout")

        with mock.patch.object(
            self.core.broker,
            "submit",
            side_effect=submit_after_budget_expires,
        ):
            with self.assertRaises(SightglassError) as caught:
                with operation_budget(2.0):
                    self.core.sync_once()
        self.assertEqual(caught.exception.code, ErrorCode.SERVICE_UNAVAILABLE)
        self.assertEqual(
            self.repository.source_conversation_state(failed_id),
            before_failed,
        )
        self.assertEqual(
            self.repository.source_conversation_state(successor_id),
            before_successor,
        )
        self.assertEqual(
            self.core.journal.stream_position(
                self.settings.source_instance_id,
                self.settings.account_id,
            ),
            before_sequence,
        )
        advanced = self.repository.source_catalog_state(account_id)
        assert advanced is not None
        self.assertEqual(
            self.service._decode_catalog_cursor(
                advanced["next_cursor_token"], account_id=account_id
            ),
            successor_id,
        )

        original = self.provider.session
        with mock.patch.object(self.provider, "session", wraps=original) as captured:
            result = self.core.sync_once()
        self.assertEqual(result["conversation_count"], 1)
        self.assertEqual(
            captured.call_args.args[0].conversation_source_id,
            str(successor["source_conversation_id"]),
        )

    def test_deadline_after_registration_leaves_no_pending_request(self) -> None:
        from sightglass.runtime.capture_journal import CAPTURE_REQUEST_TOOL

        self.start_edge()
        self.core.sync_once()
        with self.repository.database.connection() as connection:
            before = connection.execute(
                "SELECT COUNT(*) FROM access_receipts WHERE tool_name=? AND outcome='failed'",
                (CAPTURE_REQUEST_TOOL,),
            ).fetchone()[0]
        with (
            mock.patch("sightglass.runtime.capture_core.operation_remaining_seconds",
                       side_effect=SightglassError(ErrorCode.SERVICE_TIMEOUT)),
            mock.patch.object(self.core.broker, "submit") as capture_wait,
            self.assertRaises(SightglassError) as caught,
        ):
            self.core.sync_once()
        self.assertEqual(caught.exception.code, ErrorCode.SERVICE_TIMEOUT)
        capture_wait.assert_not_called()
        with self.repository.database.connection() as connection:
            counts = dict(connection.execute(
                "SELECT outcome,COUNT(*) FROM access_receipts WHERE tool_name=? GROUP BY outcome",
                (CAPTURE_REQUEST_TOOL,),
            ).fetchall())
        self.assertEqual(counts.get("pending", 0), 0)
        self.assertEqual(counts["failed"], before + 1)

    def test_failed_attempt_registration_rolls_back_request_and_cursor_together(self) -> None:
        from sightglass.runtime.capture_journal import CAPTURE_REQUEST_TOOL

        self.start_edge()
        self.core.sync_once()
        account_id = self.repository.account_id_for(self.settings.account_id)
        before = self.repository.source_catalog_state(account_id)
        with self.repository.database.connection() as connection:
            before_requests = connection.execute(
                "SELECT COUNT(*) FROM access_receipts WHERE tool_name=?",
                (CAPTURE_REQUEST_TOOL,),
            ).fetchone()[0]
        with (
            mock.patch.object(
                self.repository, "record_source_catalog_attempt",
                side_effect=SightglassError(ErrorCode.SERVICE_TIMEOUT),
            ),
            mock.patch.object(self.core.broker, "submit") as capture_wait,
        ):
            with self.assertRaises(SightglassError) as caught:
                self.core.sync_once()
        self.assertEqual(caught.exception.code, ErrorCode.SERVICE_TIMEOUT)
        capture_wait.assert_not_called()
        self.assertEqual(self.repository.source_catalog_state(account_id), before)
        with self.repository.database.connection() as connection:
            self.assertEqual(connection.execute(
                "SELECT COUNT(*) FROM access_receipts WHERE tool_name=?",
                (CAPTURE_REQUEST_TOOL,),
            ).fetchone()[0], before_requests)

    def test_fresh_current_pending_with_new_request_never_requests_extra_capture(self) -> None:
        first = self.call("wechat_read_messages", mode="updates", conversation_id=self.group)
        self.start_edge()
        with mock.patch.object(self.core, "_submit", side_effect=AssertionError("extra capture")):
            replay = self.call(
                "wechat_read_messages",
                mode="updates",
                conversation_id=self.group,
                view="fresh",
                request_id="synthetic-current-pending-request",
            )
        self.assertEqual(replay, first)
        self.assertIsNone(
            self.core.journal.stream_position(
                self.settings.source_instance_id, self.settings.account_id
            )
        )

    def test_permanent_receive_identity_survives_body_gc_and_exact_backup_restore(self) -> None:
        from sightglass.model.backups import (
            backup_plan,
            create_compressed_snapshot,
            restore_compressed_snapshot,
        )
        from sightglass.runtime.capture_journal import (
            CAPTURE_BATCH_TOOL,
            CAPTURE_RECOVERY_TOOL,
            CAPTURE_REQUEST_TOOL,
            CAPTURE_STREAM_TOOL,
        )
        from sightglass.runtime.control import cleanup_deliveries

        self.append()
        self.start_edge()
        tickets = []
        original = self.core._hooks

        def keep_ticket(ticket):
            tickets.append(ticket)
            return original(ticket)

        with mock.patch.object(self.core, "_hooks", side_effect=keep_ticket):
            result = self.call(
                "wechat_read_messages",
                mode="recent",
                conversation_id=self.group,
                view="fresh",
                limit=10,
            )
        self.assertNotEqual(result.get("ok"), False, result)
        self.stop_edge()
        self.core.close()
        envelope = tickets[0].envelope
        expected = self.core.receiver.lookup_terminal(envelope)
        assert expected is not None
        position = self.core.journal.stream_position(
            self.settings.source_instance_id, self.settings.account_id
        )
        preview = self.service.residency.stock_preview(self.group)
        released = self.service.residency.release_stock(self.group, plan=preview["plan"])
        self.assertGreater(released["released_messages"], 0)
        cleanup_deliveries(self.repository.database, apply=True)
        reserved = (
            CAPTURE_BATCH_TOOL,
            CAPTURE_STREAM_TOOL,
            CAPTURE_REQUEST_TOOL,
            CAPTURE_RECOVERY_TOOL,
        )
        with self.repository.database.transaction() as connection:
            connection.execute(
                "DELETE FROM access_receipts WHERE tool_name NOT IN (?,?,?,?)", reserved
            )
        path = self.repository.database.path
        created = create_compressed_snapshot(path)
        snapshots = backup_plan(path)["compressed_snapshots"]
        snapshot = next(item for item in snapshots if item["artifact"] == created["artifact"])
        restore_compressed_snapshot(path, snapshot["artifact"], snapshot["restore_ack"])
        prepared = self.core.receiver.prepare(envelope)
        with mock.patch.object(
            self.core.journal, "record_terminal", side_effect=AssertionError("duplicate new commit")
        ):
            duplicate = self.core.receiver.admit(
                prepared,
                lambda *_: self.fail("duplicate re-admitted body"),
                receipt_id="synthetic-new-receipt-must-not-replace-old",
                now="2099-01-01T00:00:00+00:00",
            )
        self.assertEqual(duplicate, expected)
        self.assertEqual(
            self.core.journal.stream_position(
                self.settings.source_instance_id, self.settings.account_id
            ),
            position,
        )

    def _assert_terminal_consistency(self, ticket, terminal, delivery_id) -> None:
        from sightglass.runtime.capture_journal import CAPTURE_REQUEST_TOOL, _identity

        ack = self.core.receiver.lookup_terminal(ticket.envelope)
        self.assertIsNotNone(ack)
        assert ack is not None
        self.assertEqual(ack.terminal, terminal)
        self.assertEqual(ticket.durable_ack, ack)
        with self.repository.database.connection() as connection:
            outcome = connection.execute(
                "SELECT outcome FROM access_receipts WHERE tool_name=? AND receipt_id=?",
                (CAPTURE_REQUEST_TOOL, _identity("request", ticket.request.request_id)),
            ).fetchone()
            admitted = connection.execute(
                "SELECT 1 FROM messages WHERE source_message_id='synthetic-capture-next'"
            ).fetchone()
            requests = connection.execute(
                "SELECT COUNT(*) FROM access_receipts "
                "WHERE tool_name='_sightglass_updates_request.v1'"
            ).fetchone()
        self.assertEqual(outcome[0], terminal)
        self.assertEqual(admitted is not None, terminal == "accepted")
        self.assertEqual(requests[0], int(terminal == "accepted"))
        delivery = self.repository.delivery(delivery_id)
        assert delivery is not None
        self.assertEqual(
            delivery["status"],
            "acknowledged" if terminal == "accepted" else "pending",
        )

    def test_reject_winning_before_writer_rolls_back_body_ack_and_delivery(self) -> None:
        first = self.call("wechat_read_messages", mode="updates", conversation_id=self.group)
        delivery_id = first["page"]["delivery_id"]
        self.append()
        self.start_edge()
        captured, release = threading.Event(), threading.Event()
        tickets, results = [], []
        original = self.core._hooks

        def wait_before_writer(ticket):
            tickets.append(ticket)
            captured.set()
            if not release.wait(2):
                raise RuntimeError("synthetic barrier timed out")
            return original(ticket)

        def call():
            results.append(
                self.call(
                    "wechat_read_messages",
                    mode="updates",
                    conversation_id=self.group,
                    view="fresh",
                    ack_delivery_id=delivery_id,
                    request_id="synthetic-reject-wins",
                )
            )

        with mock.patch.object(self.core, "_hooks", side_effect=wait_before_writer):
            thread = threading.Thread(target=call)
            thread.start()
            try:
                self.assertTrue(captured.wait(2))
                self.core._reject(tickets[0])
            finally:
                release.set()
                thread.join(3)
        self.assertFalse(thread.is_alive())
        self.assertEqual(results[0].get("ok"), False, results)
        self._assert_terminal_consistency(tickets[0], "rejected", delivery_id)

    def test_accepted_writer_wins_and_late_reject_preserves_exact_terminal(self) -> None:
        first = self.call("wechat_read_messages", mode="updates", conversation_id=self.group)
        delivery_id = first["page"]["delivery_id"]
        self.append()
        self.start_edge()
        claimed, release, rejecting = threading.Event(), threading.Event(), threading.Event()
        tickets, results, failures = [], [], []
        original = self.core._hooks

        def pause_inside_writer(ticket):
            tickets.append(ticket)
            before, after = original(ticket)

            def hook(connection):
                before(connection)
                claimed.set()
                if not release.wait(2):
                    raise RuntimeError("synthetic barrier timed out")

            return hook, after

        def call():
            results.append(
                self.call(
                    "wechat_read_messages",
                    mode="updates",
                    conversation_id=self.group,
                    view="fresh",
                    ack_delivery_id=delivery_id,
                    request_id="synthetic-accept-wins",
                )
            )

        def reject():
            rejecting.set()
            try:
                self.core._reject(tickets[0])
            except BaseException as error:
                failures.append(error)

        with mock.patch.object(self.core, "_hooks", side_effect=pause_inside_writer):
            thread = threading.Thread(target=call)
            thread.start()
            reject_thread = None
            try:
                self.assertTrue(claimed.wait(2))
                reject_thread = threading.Thread(target=reject)
                reject_thread.start()
                self.assertTrue(rejecting.wait(1))
            finally:
                release.set()
                thread.join(3)
                if reject_thread is not None:
                    reject_thread.join(3)
        self.assertFalse(thread.is_alive())
        assert reject_thread is not None
        self.assertFalse(reject_thread.is_alive())
        self.assertEqual(failures, [])
        self.assertNotEqual(results[0].get("ok"), False, results)
        self._assert_terminal_consistency(tickets[0], "accepted", delivery_id)


if __name__ == "__main__":
    unittest.main()
