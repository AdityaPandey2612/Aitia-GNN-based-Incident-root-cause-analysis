-- Local three-node experiments: RF=3 in one datacenter (set your real DC name).
CREATE KEYSPACE IF NOT EXISTS sentinel
WITH replication = {'class': 'NetworkTopologyStrategy', 'dc1': 3};

-- Single-node public demo (no replica failure tolerance):
-- CREATE KEYSPACE IF NOT EXISTS sentinel
-- WITH replication = {'class': 'NetworkTopologyStrategy', 'datacenter1': 1};
