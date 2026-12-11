# Licensed to the Apache Software Foundation (ASF) under one or more
# contributor license agreements. See the NOTICE file for additional
# information. Licensed under the Apache License, Version 2.0.
"""File handoff shared by the two released clients and the native observer."""
import json
import os
import time


def publish(directory, name, value):
    path = directory / (name + ".json")
    pending = path.with_suffix(".pending")
    with pending.open("x") as output:
        json.dump(value, output)
    os.replace(pending, path)


def wait_for(directory, name, remaining, pump=None):
    path = directory / (name + ".json")
    while True:
        check(directory, remaining)
        try:
            return json.loads(path.read_bytes())
        except FileNotFoundError:
            if pump is None:
                time.sleep(min(0.05, remaining()))
            else:
                pump()


def check(directory, remaining):
    aborted = directory / "abort.json"
    if aborted.is_file():
        raise RuntimeError("native cancellation observer failed: " + json.loads(aborted.read_bytes())["cause"])
    if remaining() <= 0:
        raise TimeoutError("original client cancellation work deadline expired")
