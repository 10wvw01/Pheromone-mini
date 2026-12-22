#!/usr/bin/env python3
"""Pack locally built Linux amd64 binaries as Docker archives for offline containerd."""
import hashlib
import io
import json
import os
from pathlib import Path
import platform
import tarfile


def add(tar, name, payload):
    item = tarfile.TarInfo(name)
    item.size = len(payload)
    tar.addfile(item, io.BytesIO(payload))


def pack(tag, files, entrypoint):
    layer = io.BytesIO()
    with tarfile.open(fileobj=layer, mode='w', dereference=True) as tar:
        for src, dst in files:
            tar.add(src, dst)
        for name in ['tmp', 'run', 'etc', 'dev', 'proc', 'sys', 'data', 'var/tmp', 'root']:
            item = tarfile.TarInfo(name)
            item.type = tarfile.DIRTYPE
            item.mode = 0o1777 if 'tmp' in name else 0o755
            tar.addfile(item)
    raw = layer.getvalue()
    config = json.dumps(dict(
        os='linux', architecture='amd64',
        rootfs=dict(type='layers', diff_ids=['sha256:'+hashlib.sha256(raw).hexdigest()]),
        config=dict(Entrypoint=entrypoint, Env=['PATH=/bin:/usr/bin', 'HOME=/tmp'])
    )).encode()
    key = hashlib.sha256(config).hexdigest()+'.json'
    target = Path('build')/(tag.split(':')[0]+'.tar')
    with tarfile.open(target, 'w') as tar:
        add(tar, 'layer.tar', raw)
        add(tar, key, config)
        add(tar, 'manifest.json', json.dumps([dict(
            Config=key, RepoTags=['docker.io/library/'+tag], Layers=['layer.tar']
        )]).encode())
    print(target, key[:-5])


if __name__ == '__main__':
    if platform.system() != 'Linux' or platform.machine() != 'x86_64':
        raise SystemExit('requires Linux amd64 with static busybox and glibc')
    libs = [('/usr/bin/busybox', 'bin/busybox'),
            ('/lib64/ld-linux-x86-64.so.2', 'lib64/ld-linux-x86-64.so.2'),
            ('/lib/x86_64-linux-gnu/libc.so.6', 'lib/x86_64-linux-gnu/libc.so.6')]
    programs = ['business-runtime', 'mock-event-bus', 'mock-data-pool', 'node-scheduler']
    pack('pheromone-mini:v1.4.1', libs+[('build/'+n, 'opt/ns/'+n) for n in programs],
         ['/opt/ns/node-scheduler'])
    pack('ns-minio:1', libs+[(os.environ['MINIO_BIN'], 'bin/minio')], ['/bin/minio'])
