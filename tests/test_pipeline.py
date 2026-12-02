from concurrent.futures import ThreadPoolExecutor
from email.message import Message
from io import BytesIO
import json
from pathlib import Path
from tempfile import TemporaryDirectory
from typing import Any
import unittest
from unittest.mock import patch
from urllib.error import HTTPError, URLError

from pipeline.providers import ChatHTTP, Failure, Simulator, retry_delay
from pipeline.store import Conflict, Store
from pipeline.worker import run_one


class Clock:
    now = 1000.0

    def __call__(self) -> float:
        return self.now


class QueueTests(unittest.TestCase):
    def setUp(self) -> None:
        tmp = TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.clock = Clock()
        self.store = Store(Path(tmp.name) / "queue.db", self.clock)
        self.store.initialize(10, 5)

    def job(self, job_id: str) -> Any:
        return self.store.report(job_id)["jobs"][0]  # type: ignore[index]

    def budget(self) -> Any:
        return self.store.report()["budget"]

    def submit(self, key: str = "x", privacy: str = "external-ok") -> str:
        return self.store.submit(key, privacy, "synthetic private marker")

    def work(self, fault: str = "none", job_id: str = "") -> bool:
        return run_one(self.store, Simulator(fault), Simulator(fault), 5, job_id or None)

    def test_private_request_never_reaches_external_adapter(self) -> None:
        private = self.submit(privacy="local-only")
        with patch.object(ChatHTTP, "infer", side_effect=AssertionError("external called")):
            self.assertTrue(run_one(self.store, Simulator(),
                                    ChatHTTP("https://example.test/chat", "model", 1, True), 5))
        self.assertEqual(self.job(private)["reason"], "privacy")
        self.assertIn("via local", self.store.result(private))
        self.assertEqual(self.budget()["spent"], 0)
        self.assertNotIn("synthetic private marker", json.dumps(self.store.report()))

    def test_concurrent_submits_and_workers_preserve_a_hard_budget(self) -> None:
        with ThreadPoolExecutor(max_workers=8) as pool:
            shared = list(pool.map(lambda _: self.submit("same"), range(8)))
            unique = list(pool.map(lambda i: self.submit(str(i)), range(18)))
            self.assertEqual(len(set(shared)), 1)
            self.assertEqual(self.budget()["reserved"], 10)
            list(pool.map(lambda _: self.work(), range(36)))
        jobs = [self.job(x) for x in set(shared + unique)]
        self.assertEqual(sum(j["route"] == "external" for j in jobs), 2)
        self.assertEqual(sum(j["reason"] == "budget_fallback" for j in jobs), 17)
        self.assertTrue(all(j["state"] == "succeeded" and j["attempt"] == 1 for j in jobs))
        self.assertEqual(self.budget(), {"cap": 10, "price": 5, "reserved": 0, "spent": 10})
        self.assertEqual(self.submit("same"), shared[0])
        with self.assertRaises(Conflict):
            self.store.submit("same", "external-ok", "changed")
        with self.assertRaises(Conflict):
            self.submit("same", "local-only")

    def test_rate_limit_delays_retry_and_releases_hold_at_dlq(self) -> None:
        job = self.submit()
        self.assertTrue(self.work("429-always"))
        self.assertFalse(self.work())
        self.clock.now += 1
        self.assertTrue(self.work("429-always"))
        self.clock.now += 1
        self.assertFalse(self.work())
        self.clock.now += 1
        self.assertTrue(self.work("429-always"))
        self.assertEqual(self.store.dead_letters()[0]["id"], job)
        self.assertEqual(self.budget()["reserved"], 0)
        self.assertEqual(self.budget()["spent"], 0)
        self.store.redrive(job)
        self.assertEqual(self.budget()["reserved"], 5)
        self.assertTrue(self.work())
        self.assertEqual(self.job(job)["cycle"], 1)
        self.assertEqual(self.budget()["spent"], 5)
        with self.assertRaises(Conflict):
            self.store.redrive(job)

    def test_local_timeout_retries_without_external_fallback(self) -> None:
        job = self.submit(privacy="local-only")
        self.work("timeout")
        self.assertEqual(self.job(job)["state"], "queued")
        self.clock.now += 1
        self.assertTrue(run_one(self.store, Simulator(), None, 5))
        self.assertEqual(self.job(job)["attempt"], 2)
        self.assertEqual(self.job(job)["route"], "local")
        self.assertEqual(self.budget()["spent"], 0)

    def test_external_timeout_can_only_be_reconciled(self) -> None:
        job = self.submit()
        self.work("timeout")
        self.assertEqual(self.job(job)["state"], "uncertain")
        self.assertEqual(self.budget()["reserved"], 5)
        self.assertFalse(self.work())
        with self.assertRaises(Conflict):
            self.store.redrive(job)
        self.store.resolve(job, billed=True)
        self.assertEqual(self.budget()["reserved"], 0)
        self.assertEqual(self.budget()["spent"], 5)
        with self.assertRaises(Conflict):
            self.store.redrive(job)

    def test_dead_external_job_cannot_bypass_budget_on_redrive(self) -> None:
        job = self.submit("dead")
        self.work("429-always")
        self.clock.now += 2
        self.work("429-always")
        self.clock.now += 2
        self.work("429-always")
        self.submit("other-a")
        self.submit("other-b")
        with self.assertRaises(Conflict):
            self.store.redrive(job)
        self.assertEqual(self.job(job)["state"], "dead")

    def test_expired_lease_fences_old_worker(self) -> None:
        job = self.submit(privacy="local-only")
        old = self.store.claim(5)
        assert old is not None
        self.assertTrue(self.store.begin(old))
        self.clock.now += 5
        new = self.store.claim(5)
        assert new is not None
        self.assertEqual(new.job_id, job)
        self.assertFalse(self.store.begin(old))
        self.assertFalse(self.store.finish(old, result="stale"))
        self.assertTrue(self.store.begin(new))
        self.assertTrue(self.store.finish(new, result="new"))
        self.assertEqual(self.store.result(job), "new")

    def test_external_lease_before_dispatch_can_restart(self) -> None:
        job = self.submit()
        claim = self.store.claim(5)
        assert claim is not None
        self.clock.now += 5
        self.assertTrue(self.work())
        self.assertEqual(self.job(job)["attempt"], 2)
        self.assertFalse(self.store.begin(claim))
        self.assertEqual(self.budget()["spent"], 5)

    def test_external_lease_after_dispatch_stops_automatic_replay(self) -> None:
        job = self.submit()
        claim = self.store.claim(5)
        assert claim is not None
        self.assertTrue(self.store.begin(claim))
        self.clock.now += 5
        self.assertFalse(self.work())
        self.assertEqual(self.job(job)["state"], "uncertain")
        self.assertEqual(self.budget()["reserved"], 5)
        self.store.resolve(job, billed=False)
        self.store.redrive(job)
        self.assertTrue(self.work())
        self.assertEqual(self.budget()["spent"], 5)

    def test_redrive_limit(self) -> None:
        job = self.submit(privacy="local-only")
        for _ in range(2):
            for delay in (0, 1, 2):
                self.clock.now += delay
                self.assertTrue(self.work("429-always"))
            if self.job(job)["cycle"] == 0:
                self.store.redrive(job)
        with self.assertRaises(Conflict):
            self.store.redrive(job)

    def test_worker_profile_prevents_mixing_simulation_and_http(self) -> None:
        with self.assertRaises(ValueError):
            self.store.bind_worker("none", external_enabled=False)
        self.store.bind_worker("simulator", external_enabled=True)
        self.store.bind_worker("simulator", external_enabled=True)
        with self.assertRaises(Conflict):
            self.store.bind_worker("production", external_enabled=True)


class ProviderTests(unittest.TestCase):
    def setUp(self) -> None:
        from pipeline.store import Claim
        self.claim = Claim("id", "token", "external", "synthetic", 1, 0)
        self.provider = ChatHTTP("https://example.test/v1/chat/completions", "model", 1, True)

    def test_external_wire_format(self) -> None:
        with patch("pipeline.providers.build_opener") as opener:
            opener.return_value.open.return_value = BytesIO(
                b'{"choices":[{"message":{"content":"ok"}}]}'
            )
            self.assertEqual(self.provider.infer(self.claim), "ok")
            request = opener.return_value.open.call_args.args[0]
            data = json.loads(request.data)
            self.assertEqual(request.full_url, self.provider.url)
            self.assertEqual(request.get_header("X-request-id"), "id.0.1")
            self.assertEqual(data["messages"][0]["content"], "synthetic")
            self.assertEqual(data["max_tokens"], 128)

    def test_adapter_classifies_http_429_and_ambiguous_timeout(self) -> None:
        with patch("pipeline.providers.build_opener") as opener:
            transport = opener.return_value.open
            headers = Message()
            headers["Retry-After"] = "9"
            transport.side_effect = HTTPError(self.provider.url, 429, "body omitted",
                                              headers, BytesIO())
            with self.assertRaises(Failure) as limited:
                self.provider.infer(self.claim)
            self.assertTrue(limited.exception.retryable)
            self.assertEqual(limited.exception.retry_after, 9)
            transport.side_effect = URLError(TimeoutError())
            with self.assertRaises(Failure) as timeout:
                self.provider.infer(self.claim)
            self.assertTrue(timeout.exception.uncertain)
            self.assertEqual(timeout.exception.code, "timeout")
            self.assertFalse(timeout.exception.retryable)

    def test_adapter_does_not_retry_earlier_than_a_long_retry_after(self) -> None:
        with patch("pipeline.providers.build_opener") as opener:
            headers = Message()
            headers["Retry-After"] = "301"
            opener.return_value.open.side_effect = HTTPError(
                self.provider.url, 429, "", headers, BytesIO()
            )
            with self.assertRaises(Failure) as limited:
                self.provider.infer(self.claim)
            self.assertFalse(limited.exception.retryable)
            self.assertFalse(limited.exception.uncertain)

    def test_endpoint_and_route_validation(self) -> None:
        with self.assertRaises(ValueError):
            ChatHTTP("https://example.test/api/chat", "model", 1, False)
        with self.assertRaises(ValueError):
            ChatHTTP("http://example.test/chat", "model", 1, True)
        local = ChatHTTP("http://127.0.0.1:11434/api/chat", "model", 1, False)
        with self.assertRaises(Failure):
            local.infer(self.claim)
        self.assertEqual(retry_delay("NaN"), 0)
        self.assertEqual(retry_delay("99999"), 99999)
