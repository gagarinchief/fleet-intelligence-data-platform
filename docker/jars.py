"""Install only the missing runtime artifacts, once at image build time."""

import hashlib
from pathlib import Path
from urllib.request import urlopen

import pyspark

jars = Path(pyspark.__file__).parent / "jars"
assert (jars / "hadoop-client-runtime-3.3.4.jar").exists()
for group, artifact, version in [
    ("org.apache.spark", "spark-sql-kafka-0-10_2.12", "3.5.5"),
    ("org.apache.spark", "spark-token-provider-kafka-0-10_2.12", "3.5.5"),
    ("org.apache.kafka", "kafka-clients", "3.4.1"),
    ("org.apache.commons", "commons-pool2", "2.11.1"),
    ("org.apache.hadoop", "hadoop-aws", "3.3.4"),
    ("com.amazonaws", "aws-java-sdk-bundle", "1.12.262"),
    ("io.delta", "delta-spark_2.12", "3.3.2"),
    ("io.delta", "delta-storage", "3.3.2"),
]:
    name = f"{artifact}-{version}.jar"
    url = f"https://repo.maven.apache.org/maven2/{group.replace('.', '/')}/{artifact}/{version}/{name}"
    print(name)
    digest = hashlib.sha1()
    with urlopen(url, timeout=150) as r, (jars / name).open("wb") as target:
        while buf := r.read(1048576):
            digest.update(buf)
            target.write(buf)
    if digest.hexdigest() != urlopen(url + ".sha1", timeout=30).read().decode().strip().split()[0]:
        raise ValueError(f"Bad checksum: {name}")
