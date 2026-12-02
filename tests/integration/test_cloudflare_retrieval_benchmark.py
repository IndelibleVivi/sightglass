from __future__ import annotations

import tempfile
import unittest
from pathlib import Path
from unittest.mock import Mock, patch

from examples.benchmarks import cloudflare_retrieval as benchmark
from sightglass.mcp.tools import ReaderTools
from sightglass.semantic.service import SemanticCandidates
from sightglass.source.identity import opaque_id


class CloudflareRetrievalBenchmarkTests(unittest.TestCase):
    def test_generated_replica_reopens_originals_without_a_semantic_lane(self):
        with tempfile.TemporaryDirectory() as root:
            repository, _, tools, corpus = benchmark._stack(Path(root))
            try:
                before = benchmark._reader_state(repository)
                result = tools.wechat_retrieve(
                    "synthetic-companion-atlas", account_id=corpus["account"],
                    conversation_ids=[corpus["group"]], view="replica",
                )
                self.assertEqual(result.get("schema"), "sightglass.retrieval-results.v1")
                self.assertTrue(any(
                    benchmark._has_original_links(
                        context, tools, corpus["account"], corpus["group"]
                    )
                    for context in result["contexts"]
                ))
                self.assertEqual(benchmark._reader_state(repository), before)
            finally:
                tools.close()

    def run_local(self, corrupt: str | None = None):
        expected_by_concept = {
            concept: (name, len(texts))
            for name, concept, texts in benchmark.CORPUS_CASES
        }

        def candidates(concept, *, account_id, **_):
            name, count = expected_by_concept[concept]
            ids = tuple(
                opaque_id("wxmsg", account_id, f"synthetic-cf-canonical-{name}-{index}")
                for index in range(count)
            )
            return SemanticCandidates(message_ids=ids, receipt={"state": "ready"})

        original_retrieve = ReaderTools.wechat_retrieve

        def project(tools, concept, **kwargs):
            result = original_retrieve(tools, concept, **kwargs)
            self.assertEqual(result.get("schema"), "sightglass.retrieval-results.v1", result)
            result["contexts"].insert(0, {"focus_message_ids": [], "messages": []})
            for context in result["contexts"]:
                links = context.get("links", [])
                if corrupt == "body":
                    for message in context.get("messages", []):
                        message[4] = ""
                if concept != benchmark.AGGREGATE[1]:
                    continue
                if corrupt == "url":
                    for link in links:
                        link["raw_url"] = link["normalized_url"] = (
                            f"https://{link['normalized_host']}/wrong"
                        )
                if corrupt == "host":
                    for link in links:
                        link["normalized_host"] = "wrong.synthetic.example"
                if corrupt in {"anchor", "message_id"} and len(links) == 2:
                    field = "context_anchor" if corrupt == "anchor" else "message_id"
                    links[0][field], links[1][field] = links[1][field], links[0][field]
            return result

        lane = Mock(
            spec=benchmark.SemanticService,
            **{
                "query.side_effect": candidates,
                "status.return_value": {"state": "ready", "pending": False},
                "index_once.return_value": {"scanned": 0},
                "state_token.return_value": "test",
            },
        )
        with (
            tempfile.TemporaryDirectory() as root,
            patch.object(benchmark, "Cloudflare", return_value=Mock(token="synthetic-test")),
            patch.object(benchmark, "SemanticService", return_value=lane),
            patch.object(ReaderTools, "wechat_retrieve", project),
            patch.object(
                benchmark.ObservedTransport, "request", side_effect=AssertionError("network")
            ) as network,
        ):
            report = benchmark.run(
                {"account_id": "a" * 32, "index_name": "sightglass-synthetic-test"},
                Path(root),
                readback_only=False,
            )
        network.assert_not_called()
        self.assertTrue(report["reader_state_unchanged"])
        self.assertEqual(len(report["cases"]), 13)
        self.assertFalse(any(case["top_context_relevant"] for case in report["cases"]))
        return report

    def test_canonical_payload_qualifies_when_relevant_context_is_not_first(self):
        report = self.run_local()
        self.assertTrue(report["complete"])
        self.assertTrue(all(case["first_page_original_message"] for case in report["cases"]))
        self.assertTrue(report["cases"][-1]["both_original_links"])
        self.assertGreater(report["cases"][-1]["pair_context_position"], 1)

    def test_empty_bodies_and_altered_links_fail_completion(self):
        for corrupt in ("body", "url", "host", "anchor", "message_id"):
            with self.subTest(corrupt=corrupt):
                report = self.run_local(corrupt)
                cases = report["cases"]
                self.assertTrue(all(case["first_page_relevant"] for case in cases))
                self.assertFalse(report["complete"])
                if corrupt == "body":
                    self.assertFalse(any(case["first_page_original_message"] for case in cases))
                else:
                    self.assertTrue(all(case["first_page_original_message"] for case in cases))
                    self.assertFalse(cases[-1]["both_original_links"])
