#!/usr/bin/env python3
import sys
from minio import Minio

client = Minio("minio:9000", access_key="minioadmin", secret_key="minioadmin", secure=False)

if sys.argv[1:3] == ["ls", "--recursive"]:
    parts = sys.argv[3].strip("/").split("/")
    bucket = parts[1]
    prefix = "/".join(parts[2:])
    for obj in client.list_objects(bucket, prefix=prefix, recursive=True):
        print(f"[{obj.last_modified:%Y-%m-%d %H:%M:%S}] {obj.size:>10} B  {obj.object_name}")