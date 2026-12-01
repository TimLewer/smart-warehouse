import io
import unittest
from unittest.mock import patch
from urllib.error import HTTPError, URLError

from warehouse.wire import Codec, Registry, RegistryError, WireError


class EventWireFormat(unittest.TestCase):
    def test_two_writer_schema_ids_and_nullable_supplier(self):
        codec = Codec({1: 37, 2: 42})
        received = {
            "event_id": "id", "event_type": "PRODUCT_RECEIVED", "product_id": "S",
            "zone_id": "A", "quantity": 3, "timestamp": "2026-04-01T12:00:00Z",
        }
        v1, decoded = codec.decode(codec.encode(received, 1))
        self.assertEqual(v1, 1)
        self.assertNotIn("supplier_id", decoded)
        self.assertEqual(codec.decode(codec.encode(received, 2))[1]["supplier_id"], None)
        self.assertEqual(codec.decode(codec.encode({**received, "supplier_id": "SUP"}, 2))[1]["supplier_id"], "SUP")

    def test_bad_frame_becomes_permanent_error(self):
        codec = Codec({1: 37, 2: 42})
        valid = codec.encode({
            "event_id": "id", "event_type": "PRODUCT_RECEIVED", "product_id": "S",
            "zone_id": "A", "quantity": 3, "timestamp": "2026-04-01T12:00:00Z",
        }, 1)
        for raw in (None, b"broken", b"\x00\x00\x00\x00\x01", b"\x00\x00\x00\x00\x25", valid + b"\x00"):
            with self.subTest(raw=raw), self.assertRaises(WireError):
                codec.decode(raw)

    @patch("warehouse.wire.urlopen", return_value=io.BytesIO(b'{"id":37}'))
    def test_registry_success(self, request):
        self.assertEqual(Registry("http://registry").request("/subjects/test/versions/1"), {"id": 37})
        self.assertEqual(request.call_args.kwargs["timeout"], 5)

    @patch("warehouse.wire.urlopen")
    def test_registry_errors_keep_status(self, request):
        for status in (400, 500):
            request.side_effect = HTTPError("http://registry", status, "failure", {}, io.BytesIO(b"details"))
            with self.subTest(status=status), self.assertRaisesRegex(RegistryError, str(status)):
                Registry("http://registry").request("/subjects")
        request.side_effect = URLError(TimeoutError())
        with self.assertRaisesRegex(RegistryError, "unavailable"):
            Registry("http://registry").request("/subjects")
