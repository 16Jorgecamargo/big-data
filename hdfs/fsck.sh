#!/bin/bash
# roda dentro do spark-client: docker compose exec spark-client bash /app/hdfs/fsck.sh
set -e
out=/app/reports/hdfs_fsck.txt
{
  echo "# hdfs fsck /datalake/bronze ($(date -Iseconds))"
  hdfs dfs -du -s -h /datalake/bronze
  hdfs dfs -du -h /datalake/bronze
  hdfs fsck /datalake/bronze -files -blocks -locations | grep -v '^\.' 
} > "$out"
grep -E "Status|Total size|Total blocks|Average block replication|Number of data-nodes" "$out"
