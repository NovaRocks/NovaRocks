# Licensed to the Apache Software Foundation (ASF) under one or more
# contributor license agreements. See the NOTICE file for additional
# information. Licensed under the Apache License, Version 2.0.
"""RF publication retains explicit catalog and namespace bindings."""
import json
import os
from pathlib import Path
import sys
import tempfile
import unittest
from unittest.mock import patch

sys.path.insert(0, str(Path(__file__).resolve().parent))
import publish
import publish_whole


class PublicationBindingTests(unittest.TestCase):
    def test_namespace_is_an_explicit_identifier(self):
        self.assertEqual(publish.writer_namespace("rf_once"), "rf_once")
        with self.assertRaisesRegex(ValueError, "SQL identifier"):
            publish.writer_namespace("another.catalog")

    def test_whole_publish_uses_selected_namespace_and_checks_source_endpoints(self):
        with tempfile.TemporaryDirectory() as temporary:
            source = Path(temporary) / "source.json"
            receipt = {"namespace": "published", "rest_uri": "http://selected", "warehouse": "s3://warehouse/selected"}
            source.write_text(json.dumps(receipt))
            settings = {"NOVAROCKS_ICEBERG_REST_URI": receipt["rest_uri"],
                        "NOVAROCKS_ICEBERG_REST_WAREHOUSE": receipt["warehouse"]}
            argv = ["publish_whole.py", "publish", "--source-receipt", str(source)]
            with patch.dict(os.environ, settings, clear=True), patch.object(sys, "argv", argv), \
                    patch.object(publish_whole, "publish") as write:
                publish_whole.main()
                self.assertEqual(write.call_args.args[2], "published")
                write.reset_mock()
                os.environ["NOVAROCKS_ICEBERG_REST_URI"] = "http://different"
                with self.assertRaisesRegex(ValueError, "source REST endpoint differs"):
                    publish_whole.main()
                write.assert_not_called()

    def test_explicit_namespace_without_source_receipt_keeps_existing_entry(self):
        with tempfile.TemporaryDirectory() as temporary:
            missing = Path(temporary) / "absent.json"
            with patch.object(sys, "argv", ["publish_whole.py", "publish", "--source-receipt",
                                             str(missing), "--namespace", "explicit"]), \
                    patch.object(publish_whole, "publish") as write:
                publish_whole.main()
            self.assertEqual(write.call_args.args[2], "explicit")

    def test_whole_verify_only_reads_the_saved_receipt(self):
        with patch.object(sys, "argv", ["publish_whole.py", "verify-published"]), \
                patch.object(publish_whole, "verify_published") as verify, \
                patch.object(publish_whole, "publish") as write:
            publish_whole.main()
        verify.assert_called_once()
        write.assert_not_called()


if __name__ == "__main__":
    unittest.main()
