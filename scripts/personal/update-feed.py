#!/usr/bin/env python3
"""Serves the downloaded builds to T3 Code on this machine: update-feed.py <builds folder> <port>.

Only this machine can connect, and only build files are served: the folder also holds backups.
"""

import http.server
import os
import re
import sys

BUILD_FILE = re.compile(
    r"/(?:nightly-(?:mac|linux)\.yml"
    r"|T3-Code-[\w.-]+\.(?:zip|dmg)(?:\.blockmap)?"
    r"|v[\w.-]+/(?:SHA256SUMS|t3-[\w.-]+\.tar\.gz))"
)


class Handler(http.server.SimpleHTTPRequestHandler):
    def send_head(self):
        path = self.path.split("?", 1)[0]
        if ".." in path or not BUILD_FILE.fullmatch(path):
            self.send_error(404)
            return None
        return super().send_head()

    def end_headers(self):
        self.send_header("Cache-Control", "no-store")
        super().end_headers()


if __name__ == "__main__":
    os.chdir(sys.argv[1])
    http.server.ThreadingHTTPServer(("127.0.0.1", int(sys.argv[2])), Handler).serve_forever()
