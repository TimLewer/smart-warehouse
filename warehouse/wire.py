import io
import json
import os
import struct
from pathlib import Path
from urllib.error import HTTPError, URLError
from urllib.request import Request, urlopen

from fastavro import parse_schema, schemaless_reader, schemaless_writer

TOPIC = "warehouse-events"
DLQ = f"{TOPIC}-dlq"
GROUP = "warehouse-state-consumer"
SUBJECT = f"{TOPIC}-value"
VERSIONS = (1, 2)
SCHEMAS = Path(__file__).resolve().parents[1] / "schemas"
BOOTSTRAP = os.environ.get("KAFKA_BOOTSTRAP_SERVERS", "localhost:29092")


class RegistryError(RuntimeError):
    pass


class WireError(ValueError):
    pass


def schema(version):
    return json.loads((SCHEMAS / f"warehouse-v{version}.avsc").read_text())


class Registry:
    def __init__(self, base_url=None):
        self.base_url = base_url or os.environ.get("SCHEMA_REGISTRY_URL", "http://localhost:8081")

    def request(self, path, method="GET", body=None):
        request = Request(
            self.base_url.rstrip("/") + path,
            data=json.dumps(body).encode() if body is not None else None,
            headers={"Content-Type": "application/vnd.schemaregistry.v1+json"},
            method=method,
        )
        try:
            with urlopen(request, timeout=5) as response:
                return json.load(response)
        except HTTPError as error:
            detail = error.read().decode(errors="replace")
            error.close()
            raise RegistryError(f"Schema Registry {error.code} {path}: {detail}") from error
        except (URLError, TimeoutError) as error:
            raise RegistryError(f"Schema Registry unavailable at {path}: {error}") from error

    def register(self):
        self.request(f"/config/{SUBJECT}", "PUT", {"compatibility": "BACKWARD"})
        for version in VERSIONS:
            self.request(f"/subjects/{SUBJECT}/versions", "POST", {"schema": json.dumps(schema(version))})
        return self.ids()

    def ids(self):
        result = {}
        for version in VERSIONS:
            response = self.request(f"/subjects/{SUBJECT}/versions/{version}")
            if json.loads(response["schema"]) != schema(version):
                raise RegistryError(f"{SUBJECT} version {version} differs from the application schema")
            result[version] = response["id"]
        return result


class Codec:
    def __init__(self, ids):
        self.ids = ids
        self.versions = {schema_id: version for version, schema_id in ids.items()}
        self.schemas = {version: parse_schema(schema(version)) for version in ids}

    def encode(self, event, version):
        with io.BytesIO() as data:
            data.write(struct.pack(">BI", 0, self.ids[version]))
            schemaless_writer(data, self.schemas[version], event, strict_allow_default=True)
            return data.getvalue()

    def decode(self, raw):
        if not raw or len(raw) < 5 or raw[0] != 0:
            raise WireError("Expected a Confluent Avro frame")
        schema_id = struct.unpack_from(">I", raw, 1)[0]
        if schema_id not in self.versions:
            raise WireError(f"Unsupported schema ID: {schema_id}")
        version = self.versions[schema_id]
        with io.BytesIO(raw[5:]) as data:
            try:
                event = schemaless_reader(data, self.schemas[version])
            except (EOFError, ValueError, IndexError, OverflowError) as error:
                raise WireError(f"Invalid Avro payload: {error}") from error
            if data.read(1):
                raise WireError("Avro frame contains trailing bytes")
        return version, event
