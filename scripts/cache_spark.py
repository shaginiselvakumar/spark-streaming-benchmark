from pathlib import Path
import hashlib, urllib.request, zipfile, json
from concurrent.futures import ThreadPoolExecutor

CACHE = Path("engines/target/spark-jars")
COORDS = [
    ("org.apache.spark","spark-sql-kafka-0-10_2.12","3.5.3"),
    ("org.apache.spark","spark-token-provider-kafka-0-10_2.12","3.5.3"),
    ("org.apache.kafka","kafka-clients","3.4.1"),
    ("org.apache.commons","commons-pool2","2.11.1"),
]


def fetch(coord):
    group, artifact, version = coord
    name = f"{artifact}-{version}.jar"
    url = f"https://repo.maven.apache.org/maven2/{group.replace('.', '/')}/{artifact}/{version}/{name}"
    target = CACHE / name
    lock = Path("scripts/spark-jars.json")
    hashes = json.loads(lock.read_text()) if lock.exists() else {}
    if target.exists() and hashlib.sha256(target.read_bytes()).hexdigest() == hashes.get(name):
        return name, hashes[name]
    with urllib.request.urlopen(url, timeout=90) as src:
        data = src.read()
    digest = hashlib.sha256(data).hexdigest()
    if hashes:
        if digest != hashes[name]:
            raise ValueError(name)
    else:
        with urllib.request.urlopen(url+".sha1", timeout=30) as src:
            if hashlib.sha1(data).hexdigest() != src.read().decode().strip():
                raise ValueError(name)
    tmp = target.with_suffix(".part")
    tmp.write_bytes(data)
    with zipfile.ZipFile(tmp) as z:
        if z.testzip():
            raise ValueError(name)
    tmp.replace(target)
    return name, digest


if __name__ == "__main__":
    CACHE.mkdir(parents=True, exist_ok=True)
    with ThreadPoolExecutor(max_workers=4) as pool:
        manifest = dict(pool.map(fetch, COORDS))
    lock = Path("scripts/spark-jars.json")
    if not lock.exists():
        lock.write_text(json.dumps(manifest, indent=2)+"\n")
    print("Verified Kafka connector files:", *manifest)
