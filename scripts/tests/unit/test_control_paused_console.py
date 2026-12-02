"""A paused console (Windows QuickEdit) must not block the dashboard's fault request."""

import json
import threading
import urllib.request

from scripts.lab4 import stream


def test_fault_request_gets_its_reply_even_if_printing_blocks():
    release = threading.Event()
    status = stream.StreamStatus(stream.FaultInjector())
    status.say = lambda _msg: release.wait(10)  # like a console stuck in Select mode
    server = stream.start_control_server(status, port=0)
    try:
        port = server.server_address[1]
        opener = urllib.request.build_opener(urllib.request.ProxyHandler({}))
        req = urllib.request.Request(f"http://127.0.0.1:{port}/fault/overload", method="POST")
        with opener.open(req, timeout=3) as resp:
            assert json.load(resp)["ok"] is True
        assert status.faults.progress is not None  # the fault is applied
    finally:
        release.set()
        server.shutdown()
