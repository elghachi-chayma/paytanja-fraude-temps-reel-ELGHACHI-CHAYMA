CREATE KEYSPACE IF NOT EXISTS paytanja
  WITH replication = {'class': 'NetworkTopologyStrategy', 'dc_tanger': 1};

CREATE TABLE IF NOT EXISTS paytanja.transactions_par_carte (
  carte_id text,
  ts timestamp,
  tx_id text,
  montant double,
  ville text,
  commercant_id text,
  PRIMARY KEY ((carte_id), ts, tx_id)
) WITH CLUSTERING ORDER BY (ts DESC, tx_id ASC)
  AND default_time_to_live = 604800;
