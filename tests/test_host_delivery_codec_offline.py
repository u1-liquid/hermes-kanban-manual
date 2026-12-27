"""Offline unit detectors for host_delivery wire codec v2 and redaction identity.

Covers:
- Wire codec v2: target-bound loc/receipt, one-line payload, stale orch=/src=.
- Strict exact-line guard match and post_llm_call receipt line verification.
- Redaction invariant: redact_for_egress(x) == x and _KEY_KEYWORD_RE non-match.
"""

from __future__ import annotations

import hashlib
import importlib
import importlib.util
import json
from pathlib import Path
import sys
import unittest


REPO_ROOT = Path(__file__).resolve().parents[1]
PKG_NAME = "hermes_kanban_manual_delivery_codec"


def _load_package():
    pkg = sys.modules.get(PKG_NAME)
    if pkg is None:
        spec = importlib.util.spec_from_file_location(
            PKG_NAME,
            REPO_ROOT / "__init__.py",
            submodule_search_locations=[str(REPO_ROOT)],
        )
        if spec is None or spec.loader is None:
            raise ImportError(f"Cannot load plugin package from {REPO_ROOT}")
        pkg = importlib.util.module_from_spec(spec)
        sys.modules[PKG_NAME] = pkg
        spec.loader.exec_module(pkg)
    return pkg


def _import_mod(name: str):
    _load_package()
    return importlib.import_module(f"{PKG_NAME}.{name}")


class HostDeliveryCodecV2OfflineTests(unittest.TestCase):
    """Pure offline tests for codec v2, target binding, exact-line parser, receipt check, and redaction."""

    def test_stale_and_h1_canonical_loc_and_receipt_are_target_bound(self) -> None:
        hd = _import_mod("host_delivery")

        nonce = "0123456789abcdef0123456789abcdef"
        ep_key = "board-syn:tenant-syn:t_a1b2c3d4:17:0:1700000000"
        c_stale = hd.canonical_stale(ep_key)
        self.assertEqual(c_stale, ep_key)

        expected_loc_orch = hashlib.sha256(
            f"kmw-loc/2\0{c_stale}\0orch\0{nonce}".encode("utf-8")
        ).hexdigest()[:32]
        expected_rcpt_orch = hashlib.sha256(
            f"kmw-receipt/2\0{c_stale}\0orch\0{nonce}".encode("utf-8")
        ).hexdigest()

        loc_orch = hd.compute_loc(canonical=c_stale, target="orch", nonce=nonce)
        rcpt_orch = hd.compute_receipt(canonical=c_stale, target="orch", nonce=nonce)
        self.assertEqual(loc_orch, expected_loc_orch)
        self.assertEqual(rcpt_orch, expected_rcpt_orch)
        self.assertEqual(len(loc_orch), 32)
        self.assertEqual(len(rcpt_orch), 64)

        # Target binding: different target produces different loc and different receipt.
        loc_other = hd.compute_loc(canonical=c_stale, target="assignee", nonce=nonce)
        rcpt_other = hd.compute_receipt(canonical=c_stale, target="assignee", nonce=nonce)
        self.assertNotEqual(loc_orch, loc_other)
        self.assertNotEqual(rcpt_orch, rcpt_other)

        # H1 canonical JSON tuple [board, tenant, task, run, handoff_id, attempt_number].
        c_h1 = hd.canonical_h1(
            board="board-syn",
            tenant="tenant-syn",
            task="t_a1b2c3d4",
            run=17,
            handoff_id="h1_deadbeef",
            attempt_number=2,
        )
        self.assertEqual(
            c_h1,
            json.dumps(
                ["board-syn", "tenant-syn", "t_a1b2c3d4", 17, "h1_deadbeef", 2],
                separators=(",", ":"),
                ensure_ascii=True,
            ),
        )
        expected_h1_loc = hashlib.sha256(
            f"kmw-loc/2\0{c_h1}\0recipient\0{nonce}".encode("utf-8")
        ).hexdigest()[:32]
        expected_h1_rcpt = hashlib.sha256(
            f"kmw-receipt/2\0{c_h1}\0recipient\0{nonce}".encode("utf-8")
        ).hexdigest()
        self.assertEqual(
            hd.compute_loc(canonical=c_h1, target="recipient", nonce=nonce),
            expected_h1_loc,
        )
        self.assertEqual(
            hd.compute_receipt(canonical=c_h1, target="recipient", nonce=nonce),
            expected_h1_rcpt,
        )
        self.assertNotEqual(
            hd.compute_loc(canonical=c_h1, target="recipient", nonce=nonce),
            hd.compute_loc(canonical=c_h1, target="orch", nonce=nonce),
        )

    def test_one_line_payload_format_and_strict_exact_line_parse(self) -> None:
        hd = _import_mod("host_delivery")

        nonce = "abcdef0123456789abcdef0123456789"
        loc = "11223344556677889900aabbccddeeff"

        stale_base = hd.format_check_payload(
            kind="stale", nonce=nonce, loc=loc, orch="orch", src="base"
        )
        self.assertEqual(
            stale_base,
            f"KMW-CHECK/2 kind=stale nonce={nonce} loc={loc} orch=orch src=base",
        )
        self.assertNotIn("\n", stale_base)
        self.assertNotIn("\r", stale_base)

        parsed_stale = hd.parse_check_payload(stale_base)
        self.assertIsNotNone(parsed_stale)
        assert parsed_stale is not None
        self.assertEqual(parsed_stale.kind, "stale")
        self.assertEqual(parsed_stale.nonce, nonce)
        self.assertEqual(parsed_stale.loc, loc)
        self.assertEqual(parsed_stale.orch, "orch")
        self.assertEqual(parsed_stale.src, "base")

        stale_override = hd.format_check_payload(
            kind="stale", nonce=nonce, loc=loc, orch="default", src="override"
        )
        self.assertEqual(
            stale_override,
            f"KMW-CHECK/2 kind=stale nonce={nonce} loc={loc} orch=default src=override",
        )
        parsed_ov = hd.parse_check_payload(stale_override)
        self.assertIsNotNone(parsed_ov)
        assert parsed_ov is not None
        self.assertEqual(parsed_ov.orch, "default")
        self.assertEqual(parsed_ov.src, "override")

        h1_line = hd.format_check_payload(kind="h1", nonce=nonce, loc=loc)
        self.assertEqual(h1_line, f"KMW-CHECK/2 kind=h1 nonce={nonce} loc={loc}")
        self.assertNotIn("orch=", h1_line)
        self.assertNotIn("src=", h1_line)
        parsed_h1 = hd.parse_check_payload(h1_line)
        self.assertIsNotNone(parsed_h1)
        assert parsed_h1 is not None
        self.assertEqual(parsed_h1.kind, "h1")
        self.assertEqual(parsed_h1.nonce, nonce)
        self.assertEqual(parsed_h1.loc, loc)
        self.assertIsNone(parsed_h1.orch)
        self.assertIsNone(parsed_h1.src)

        # Strict exact-line rejections: framing, whitespace, extra fields, missing orch/src, bad hex, custom.
        bad_lines = [
            f" {stale_base}",
            f"{stale_base} ",
            f"{stale_base}\n",
            f"[prefix] {stale_base}",
            f"{stale_base} extra=1",
            f"KMW-CHECK/2 kind=stale nonce={nonce} loc={loc}",  # missing orch/src
            f"KMW-CHECK/2 kind=stale nonce={nonce} loc={loc} orch=orch src=unknown",
            f"KMW-CHECK/2 kind=stale nonce={nonce} loc={loc} orch=custom src=base",
            f"KMW-CHECK/2 kind=h1 nonce={nonce} loc={loc} orch=orch src=base",
            f"KMW-CHECK/2 kind=h1 nonce={nonce.upper()} loc={loc}",
            f"KMW-CHECK/1 kind=h1 nonce={nonce} loc={loc}",
            f"KMW-CHECK/2 kind=stale nonce=short loc={loc} orch=orch src=base",
            "unrelated human message",
        ]
        for bad in bad_lines:
            self.assertIsNone(hd.parse_check_payload(bad), f"Must reject: {bad!r}")

    def test_receipt_line_verification_accepts_only_single_exact_match(self) -> None:
        hd = _import_mod("host_delivery")

        nonce = "00112233445566778899aabbccddeeff"
        c_stale = hd.canonical_stale("board-a:t-a:t_0001:1:0:1700000000")
        rcpt = hd.compute_receipt(canonical=c_stale, target="orch", nonce=nonce)
        rcpt_line = hd.format_receipt_line(rcpt)
        self.assertEqual(rcpt_line, f"KMW-RECEIPT/2 {rcpt}")

        # Exact single line (alone or surrounded by model prose) -> accepted, live_receipt=True.
        ok1 = hd.verify_receipt_response(rcpt_line, expected_receipt=rcpt, nonce=nonce)
        self.assertEqual(ok1.status, "accepted")
        self.assertEqual(ok1.receipt_id, rcpt)
        self.assertEqual(ok1.send_nonce, nonce)
        self.assertTrue(ok1.live_receipt)
        self.assertFalse(ok1.malformed_receipt)

        ok2 = hd.verify_receipt_response(
            f"Checked the card; no action needed.\n{rcpt_line}\nDone.",
            expected_receipt=rcpt,
            nonce=nonce,
        )
        self.assertEqual(ok2.status, "accepted")
        self.assertTrue(ok2.live_receipt)

        # Missing line -> unknown.
        miss = hd.verify_receipt_response("Checked the card.", expected_receipt=rcpt, nonce=nonce)
        self.assertEqual(miss.status, "unknown")
        self.assertFalse(miss.live_receipt)
        self.assertFalse(miss.malformed_receipt)

        # Empty or non-string -> unknown.
        empty = hd.verify_receipt_response("", expected_receipt=rcpt, nonce=nonce)
        self.assertEqual(empty.status, "unknown")
        none_resp = hd.verify_receipt_response(None, expected_receipt=rcpt, nonce=nonce)
        self.assertEqual(none_resp.status, "unknown")

        # Duplicated line -> unknown, malformed_receipt=True.
        dup = hd.verify_receipt_response(
            f"{rcpt_line}\n{rcpt_line}",
            expected_receipt=rcpt,
            nonce=nonce,
        )
        self.assertEqual(dup.status, "unknown")
        self.assertTrue(dup.malformed_receipt)
        self.assertFalse(dup.live_receipt)

        # Altered / wrong receipt line -> unknown, malformed_receipt=True.
        wrong_rcpt = ("0" if rcpt[0] != "0" else "1") + rcpt[1:]
        alt = hd.verify_receipt_response(
            f"KMW-RECEIPT/2 {wrong_rcpt}",
            expected_receipt=rcpt,
            nonce=nonce,
        )
        self.assertEqual(alt.status, "unknown")
        self.assertTrue(alt.malformed_receipt)

        # Extra trailing text on the receipt line -> unknown, malformed_receipt=True.
        trailing = hd.verify_receipt_response(
            f"{rcpt_line} extra",
            expected_receipt=rcpt,
            nonce=nonce,
        )
        self.assertEqual(trailing.status, "unknown")
        self.assertTrue(trailing.malformed_receipt)

    def test_redaction_identity_for_payloads_and_receipt_lines(self) -> None:
        """Verify redact_for_egress(x) == x and field names never match _KEY_KEYWORD_RE."""
        from agent.redact import _KEY_KEYWORD_RE, redact_for_egress

        hd = _import_mod("host_delivery")
        nonce = "deadbeef0123456789abcdef01234567"
        ep_key = "board-syn:tenant-syn:t_a1b2c3d4:17:0:1700000000"
        loc_s = hd.compute_loc(canonical=ep_key, target="orch", nonce=nonce)
        rcpt_s = hd.compute_receipt(canonical=ep_key, target="orch", nonce=nonce)

        c_h1 = hd.canonical_h1(
            board="board-syn",
            tenant="tenant-syn",
            task="t_a1b2c3d4",
            run=17,
            handoff_id="h1_abcdef01",
            attempt_number=1,
        )
        loc_h1 = hd.compute_loc(canonical=c_h1, target="recipient", nonce=nonce)
        rcpt_h1 = hd.compute_receipt(canonical=c_h1, target="recipient", nonce=nonce)

        for field_name in ("kind", "nonce", "loc", "orch", "src", "KMW-CHECK/2", "KMW-RECEIPT/2"):
            self.assertIsNone(
                _KEY_KEYWORD_RE.search(field_name),
                f"Field name {field_name!r} matched _KEY_KEYWORD_RE",
            )

        samples = [
            hd.format_check_payload(kind="stale", nonce=nonce, loc=loc_s, orch="orch", src="base"),
            hd.format_check_payload(kind="stale", nonce=nonce, loc=loc_s, orch="default", src="override"),
            hd.format_check_payload(kind="h1", nonce=nonce, loc=loc_h1),
            hd.format_receipt_line(rcpt_s),
            hd.format_receipt_line(rcpt_h1),
        ]
        for sample in samples:
            self.assertEqual(
                redact_for_egress(sample),
                sample,
                f"redact_for_egress altered wire line: {sample!r}",
            )


if __name__ == "__main__":
    unittest.main()
