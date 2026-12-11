import json
import unittest
import urllib.error
import urllib.request

from volume_migration.catalog import MountCatalog
from volume_migration.model import MappingSnapshot, MountMapping, Plane
from volume_migration.query_server import start_query_server


class QueryServerTests(unittest.TestCase):
    def test_http_mount_query_and_missing(self):
        mapping = MountMapping(
            volume_id="vol-00000001",
            domain_id="domain-000",
            container_id="container-0",
            plane=Plane.OLD,
            store_root="/opt/orchestration-a/volumes",
            relative_path="domain-000/vol-00000001",
            mount_target="/mnt/volumes/vol-00000001",
            generation=1,
            fence_epoch=0,
            digest="a" * 64,
            file_count=1,
            size_bytes=10,
        )
        snapshot = MappingSnapshot("domain-000", 1, Plane.OLD, 0, (mapping,))
        catalog = MountCatalog()
        catalog.publish(snapshot)
        server = start_query_server(catalog)
        try:
            port = server.server_address[1]
            base = f"http://127.0.0.1:{port}"
            with urllib.request.urlopen(
                f"{base}/mounts/vol-00000001", timeout=5
            ) as response:
                self.assertEqual(response.status, 200)
                payload = json.loads(response.read().decode())
            self.assertEqual(payload["volume_id"], "vol-00000001")
            self.assertEqual(payload["plane"], Plane.OLD.value)
            self.assertTrue(payload["source_path"].endswith(
                "domain-000/vol-00000001"
            ))

            with self.assertRaises(urllib.error.HTTPError) as failure:
                urllib.request.urlopen(f"{base}/mounts/missing", timeout=5)
            self.assertEqual(failure.exception.code, 404)
            failure.exception.close()
        finally:
            server.shutdown()
            server.server_close()


if __name__ == "__main__":
    unittest.main()
