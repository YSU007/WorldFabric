from contextlib import ExitStack, contextmanager
import json
from pathlib import Path
from tempfile import TemporaryDirectory
import unittest
from unittest.mock import patch

import capacity


class CapacityEtcdTests(unittest.TestCase):
    def test_store_processes_use_the_same_bootstrap_and_distinct_data(self):
        for count, retention in ((1, None), (3, None), (3, 15)):
            with self.subTest(count=count, retention=retention), TemporaryDirectory() as temp, ExitStack() as stack:
                root = Path(temp)
                clients = [f"127.0.0.1:{2400 + i}" for i in range(count)]
                peers = [f"127.0.0.1:{2500 + i}" for i in range(count)]
                commands = []

                @contextmanager
                def start(command, log):
                    arguments = dict(zip(command[1::2], command[2::2]))
                    commands.append((arguments, log.name))
                    yield arguments["--name"]

                with patch.object(capacity, "process", start), patch.object(capacity, "wait_ready") as ready:
                    urls = capacity.start_etcd(stack, "etcd", root, root, clients, peers,
                                               retention_seconds=retention)

                names = [args["--name"] for args, _ in commands]
                peer_urls = ["http://" + address for address in peers]
                self.assertEqual(urls, ["http://" + address for address in clients])
                self.assertEqual(len(set(names)), count)
                ready.assert_called_once_with(list(zip(names, (url + "/readyz" for url in urls))))
                bootstrap = ",".join(f"{name}={url}" for name, url in zip(names, peer_urls))
                for index, (args, log) in enumerate(commands):
                    self.assertEqual(args["--initial-cluster"], bootstrap)
                    self.assertEqual(args["--listen-peer-urls"], peer_urls[index])
                    self.assertEqual(args["--advertise-client-urls"], urls[index])
                    self.assertEqual(Path(args["--data-dir"]), root / names[index])
                    self.assertEqual(log, "etcd.log" if count == 1 else f"etcd-{names[index]}.log")
                    if retention is None:
                        self.assertNotIn("--auto-compaction-mode", args)
                        self.assertNotIn("--auto-compaction-retention", args)
                    else:
                        self.assertEqual(args["--auto-compaction-mode"], "periodic")
                        self.assertEqual(args["--auto-compaction-retention"], f"{retention}s")
                evidence = json.loads((root / "etcd-layout.json").read_text())
                self.assertEqual(evidence["configured_members"], [
                    {"name": name, "client": client, "peer": peer}
                    for name, client, peer in zip(names, urls, peer_urls)
                ])
                if retention is None:
                    self.assertNotIn("auto_compaction", evidence)
                else:
                    self.assertEqual(evidence["auto_compaction"], {"mode": "periodic", "retention_seconds": retention})
