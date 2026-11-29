#!/bin/bash
# baixa hadoop e spark com retomada e confere o sha512; rodar antes do docker compose build
set -e
cd "$(dirname "$0")" && mkdir -p dist && cd dist
for u in https://dlcdn.apache.org/hadoop/common/hadoop-3.4.1/hadoop-3.4.1.tar.gz \
         https://dlcdn.apache.org/spark/spark-4.0.1/spark-4.0.1-bin-hadoop3.tgz; do
  f=$(basename "$u")
  curl -sfI "$u" > /dev/null || u=${u/dlcdn.apache.org/archive.apache.org\/dist}
  for i in 1 2 3 4 5 6; do curl -fL -C - --retry 5 -o "$f" "$u" && break; done
  echo "$(curl -fsL "$u.sha512" | grep -oE '[0-9a-f]{128}' | head -1)  $f" | sha512sum -c
done
