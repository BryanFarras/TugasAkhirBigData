# HBase 2.6.7 standalone (Master + RegionServer + ZooKeeper) di atas HDFS, plus Thrift server.
FROM eclipse-temurin:17-jdk-jammy

ARG HBASE_VERSION=2.6.7
ARG HBASE_SHA512=2e0835a3ed8e5a9114f5d878deafb2f7a6b1c8386ba422d1a307fcc5551d452dc7da468729a43acf75dcfe0b20424cb48f72ed424dfd15f81b1b3624454ed82d

# dlcdn only keeps current releases; archive is the slower permanent fallback.
RUN set -eu; f="hbase-${HBASE_VERSION}-hadoop3-bin.tar.gz"; \
    curl -fSL -o /tmp/hbase.tgz "https://dlcdn.apache.org/hbase/${HBASE_VERSION}/$f" \
      || curl -fSL -o /tmp/hbase.tgz "https://archive.apache.org/dist/hbase/${HBASE_VERSION}/$f"; \
    echo "${HBASE_SHA512}  /tmp/hbase.tgz" | sha512sum -c -; \
    mkdir /opt/hbase; tar -xzf /tmp/hbase.tgz -C /opt/hbase --strip-components=1; \
    rm /tmp/hbase.tgz

ENV HBASE_HOME=/opt/hbase PATH=/opt/hbase/bin:$PATH

# Data dan WAL disimpan di HDFS; metadata ZooKeeper bawaan di volume /data.
COPY <<EOF /opt/hbase/conf/hbase-site.xml
<configuration>
  <property><name>hbase.rootdir</name><value>hdfs://namenode:8020/hbase</value></property>
  <property><name>hbase.cluster.distributed</name><value>false</value></property>
  <property><name>hbase.tmp.dir</name><value>/data/tmp</value></property>
  <property><name>hbase.zookeeper.property.dataDir</name><value>/data/zookeeper</value></property>
  <property><name>dfs.replication</name><value>1</value></property>
</configuration>
EOF

EXPOSE 9090 16010

# Thrift runs unsupervised in the background; split into its own service if it ever dies on its own.
CMD ["sh", "-c", "hbase thrift start & exec hbase master start"]
