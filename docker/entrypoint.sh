#!/bin/bash
set -e
case "$1" in
  namenode)
    # formata só na primeira subida, senão perde o HDFS
    [ -d /hadoop/dfs/name/current ] || hdfs namenode -format -nonInteractive -force
    exec hdfs namenode ;;
  datanode) exec hdfs datanode ;;
  resourcemanager) exec yarn resourcemanager ;;
  nodemanager) exec yarn nodemanager ;;
  history)
    until hdfs dfs -mkdir -p /spark-logs 2>/dev/null; do sleep 3; done
    exec /opt/spark/bin/spark-class org.apache.spark.deploy.history.HistoryServer ;;
  client) exec sleep infinity ;;
  *) exec "$@" ;;
esac
