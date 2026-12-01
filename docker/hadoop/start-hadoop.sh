#!/bin/bash

set -e

echo "======================================"
echo " Starting P04 Hadoop Single Node"
echo "======================================"

# Format NameNode only on first initialization
if [ ! -f /data/hdfs/namenode/current/VERSION ]; then
    echo "Initializing HDFS NameNode..."
    hdfs namenode -format -force
fi

echo "Starting NameNode..."
hdfs --daemon start namenode

echo "Starting DataNode..."
hdfs --daemon start datanode

echo "Starting YARN ResourceManager..."
yarn --daemon start resourcemanager

echo "Starting YARN NodeManager..."
yarn --daemon start nodemanager

echo "======================================"
echo " Hadoop services started"
echo "======================================"

# Keep container alive
tail -f /dev/null