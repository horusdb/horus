# Copyright 2026 horusdb
# SPDX-License-Identifier: Apache-2.0

# Runs Vitess with three shards, each of one tablet with a MySQL of its own
# (Percona Server, tables in MyRocks) and without replicas, in one container.
# etcd is at ETCD already.
set -e
export VTDATAROOT=/vt/vtdataroot EXTRA_MY_CNF=/tmp/extra.cnf
topo="--topo-implementation etcd2 --topo-global-server-address $ETCD --topo-global-root /vitess/global"
# TLS between Vitess's servers, which both show a certificate, and with clients.
# (A tablet reaches its MySQL through a Unix socket.)
serve="--grpc-cert /certs/cert.pem --grpc-key /certs/key.pem"
reach() { echo "--$1-grpc-ca /certs/ca.pem --$1-grpc-cert /certs/cert.pem --$1-grpc-key /certs/key.pem"; }
ctl="vtctldclient --server internal $topo $(reach tablet-manager)"
shards="-55 55-aa aa-"

# MyRocks has no gap locks, so it is not used with REPEATABLE READ. "loose", as
# MySQL makes its first files without plugins.
cat > $EXTRA_MY_CNF <<END
plugin-load-add = rocksdb=ha_rocksdb.so
sync_binlog = 1
loose_rocksdb_flush_log_at_trx_commit = 1
loose_rocksdb_block_cache_size = 512M
transaction-isolation = READ-COMMITTED
innodb_flush_log_at_trx_commit = 1
innodb_buffer_pool_size = 64M
innodb_redo_log_capacity = 100M
END

until $ctl GetCellInfoNames > /dev/null 2>&1; do sleep .3; done
$ctl AddCellInfo --root /vitess/zone1 --server-address $ETCD zone1
$ctl CreateKeyspace --durability-policy=none bench
table='{"column_vindexes": [{"column": "id", "name": "hash"}]}'
$ctl ApplyVSchema --vschema '{"sharded": true, "vindexes": {"hash": {"type": "xxhash"}}, "tables":
  {"warm": '"$table"', "warm_plain": '"$table"', "plain": '"$table"', "cdc": '"$table"', "ttl": '"$table"', "cdc_expiring": '"$table"'}}' bench > /dev/null

i=0
for shard in $shards; do
  (
    mysqlctl --tablet-uid 10$i --mysql-port 3360$i init
    exec vttablet $topo $serve --grpc-ca /certs/ca.pem $(reach tablet) $(reach tablet-manager) --tablet-path zone1-10$i --init-keyspace bench --init-shard=$shard --init-tablet-type replica \
      --tablet-hostname 127.0.0.1 --port 3361$i --grpc-port 3362$i --service-map grpc-queryservice,grpc-tabletmanager,grpc-updatestream
  ) > /tmp/tablet$i.log 2>&1 &
  i=$((i + 1))
done
i=0
for shard in $shards; do
  n=0
  until $ctl PlannedReparentShard bench/$shard --new-primary zone1-10$i > /tmp/reparent.log 2>&1; do
    n=$((n + 1))
    if [ $n = 60 ]; then
      tail -n 5 /tmp/reparent.log
      tail -n 20 /tmp/tablet$i.log
      exit 1
    fi
    sleep 1
  done
  i=$((i + 1))
done
exec vtgate $topo $serve $(reach tablet) --mysql-server-ssl-cert /certs/cert.pem --mysql-server-ssl-key /certs/key.pem \
  --mysql-server-require-secure-transport --cell zone1 --cells-to-watch zone1 --tablet-types-to-wait PRIMARY --port $PORT --grpc-port $GRPC_PORT \
  --mysql-server-port $MYSQL_PORT --mysql-auth-server-impl none --service-map grpc-vtgateservice
