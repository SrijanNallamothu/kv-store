const express = require("express");
const axios = require("axios");
const { Pool } = require("pg");
const Redis = require("ioredis");
const crypto = require("crypto");

const app = express();

app.use(express.json());

// RAFT states

const STATES = {
  FOLLOWER: "FOLLOWER",
  CANDIDATE: "CANDIDATE",
  LEADER: "LEADER",
};

const NODE_ID = process.env.NODE_ID;
const PORT = process.env.PORT;

// const peers = [
//   {
//     id: "node1",
//     url: "http://node1:4001",
//   },
//   {
//     id: "node2",
//     url: "http://node2:4002",
//   },
//   {
//     id: "node3",
//     url: "http://node3:4003",
//   },
// ].filter((peer) => peer.id !== NODE_ID);

// const ALL_NODES = [
//   "storage-node-0.storage-node-headless",
//   "storage-node-1.storage-node-headless",
//   "storage-node-2.storage-node-headless",
// ];

// const peers = ALL_NODES.filter((node) => node !== NODE_ID).map((node) => ({
//   id: node,
//   url: `http://${node}:4001`,
// }));

const ALL_NODES = [
  {
    id: "storage-node-0",
    host: "storage-node-0.storage-node-headless",
  },
  {
    id: "storage-node-1",
    host: "storage-node-1.storage-node-headless",
  },
  {
    id: "storage-node-2",
    host: "storage-node-2.storage-node-headless",
  },
];

const peers = ALL_NODES.filter((node) => node.id !== NODE_ID).map((node) => ({
  id: node.id,
  url: `http://${node.host}:4001`,
}));

// RAFT state

let state = STATES.FOLLOWER; // FOLLOWER : "FOLLOWER"

let currentTerm = 0; //

let votedFor = null; //

let currentLeader = null; //

let votesReceived = 0; //

let electionTimeout = null; //

let heartbeatInterval = null; //

// Logs

let logEntries = []; //

let commitIndex = 0; //

let lastApplied = 0; //

// Redis

// const redis = new Redis({
//   host: "clustercfg.distributed-kv-redis.0i5ohp.aps2.cache.amazonaws.com:6379",
//   port: 6379,
// });

// const redis = new Redis.Cluster([
//   {
//     host: process.env.REDIS_HOST,
//     port: 6379,
//   },
// ]);

const redis = new Redis.Cluster(
  [
    {
      host: process.env.REDIS_HOST,
      port: 6379,
    },
  ],
  {
    // === IMPORTANT FOR ELASTICACHE WITH TLS REQUIRED ===
    redisOptions: {
      tls: {}, // This is the key fix
    },

    // Retry settings
    clusterRetryStrategy: (times) => {
      if (times > 8) return null;
      return Math.min(times * 300, 4000);
    },
    retryStrategy: (times) => Math.min(times * 300, 4000),

    maxRedirections: 16,
    enableReadyCheck: true,
    lazyConnect: true,
    dnsLookup: (host, callback) => callback(null, host, 0),
  }
);

// const redis = new Redis.Cluster([
//   {
//     host: "clustercfg.distributed-kv-redis.0i5ohp.aps2.cache.amazonaws.com",
//     port: 6379,
//   },
// ]);

// Postgres

// const DATABASE_MAP = {
//   node1: "kvstore1",
//   node2: "kvstore2",
//   node3: "kvstore3",
// };

const DATABASE_MAP = {
  "storage-node-0": "kvstore0",
  "storage-node-1": "kvstore1",
  "storage-node-2": "kvstore2",
};

// const pool = new Pool({
//   user: "postgres",
//   host: process.env.POSTGRES_HOST,
//   database: process.env.POSTGRES_DB,
//   password: "postgres",
//   port: 5432,
// });

// const pool = new Pool({
//   user: "postgres",
//   host: "distributed-kv-store.chm0622gmjul.ap-south-2.rds.amazonaws.com",
//   database: process.env.POSTGRES_DB,
//   password: "password",
//   port: 5432,
// });

const pool = new Pool({
  user: process.env.POSTGRES_USER,
  host: process.env.POSTGRES_HOST,
  database: DATABASE_MAP[NODE_ID],
  password: process.env.POSTGRES_PASSWORD,
  port: 5432,

  ssl: {
    rejectUnauthorized: false,
  },
});

// Initialise the database

async function initDB() {
  await pool.query(`
    CREATE TABLE IF NOT EXISTS wal (
      id SERIAL PRIMARY KEY,
      term BIGINT,
      log_index BIGINT,
      operation TEXT,
      key TEXT,
      value TEXT,
      committed BOOLEAN DEFAULT FALSE,
      created_at TIMESTAMP DEFAULT NOW()
    )
  `);

  await pool.query(`
    CREATE TABLE IF NOT EXISTS kv_store (
      key TEXT PRIMARY KEY,
      value TEXT,
      version BIGINT,
      updated_at TIMESTAMP DEFAULT NOW()
    )
  `);

  console.log(`${NODE_ID} DB initialized`);
}

initDB();

// Time gap

function randomElectionTimeout() {
  return Math.floor(Math.random() * 3000) + 3000; //Why random To avoid all nodes becoming candidate at same time.
}

function resetElectionTimeout() {
  clearTimeout(electionTimeout);

  if (state === STATES.LEADER) {
    return;
  }

  electionTimeout = setTimeout(() => {
    startElection();
  }, randomElectionTimeout());
}

// gateway knows the leader from this raft state

app.get("/raft-state", (req, res) => {
  return res.json({
    node: NODE_ID,
    state,
    term: currentTerm,
    leader: currentLeader,
    commitIndex,
  });
});

// request vote

app.post("/request-vote", async (req, res) => {
  try {
    const { term, candidateId } = req.body;

    if (term > currentTerm) {
      currentTerm = term;

      votedFor = null;

      state = STATES.FOLLOWER;
    }

    if (votedFor === null && term >= currentTerm) {
      votedFor = candidateId;

      resetElectionTimeout();

      return res.json({
        voteGranted: true,
        term: currentTerm,
      });
    }

    return res.json({
      voteGranted: false,
      term: currentTerm,
    });
  } catch (err) {
    return res.status(500).json({
      error: err.message,
    });
  }
});

// start election

async function startElection() {
  if (state === STATES.LEADER) {
    return;
  }

  state = STATES.CANDIDATE;

  currentTerm++;

  votedFor = NODE_ID;

  votesReceived = 1;

  console.log(`${NODE_ID} starting election`);

  await Promise.all(
    peers.map(async (peer) => {
      try {
        const response = await axios.post(
          `${peer.url}/request-vote`,
          {
            term: currentTerm,
            candidateId: NODE_ID,
          },
          {
            timeout: 3000,
          }
        );

        if (response.data.voteGranted) {
          votesReceived++;
        }
      } catch (err) {
        console.log(`Vote failed from ${peer.id}`);
      }
    })
  );

  const quorum = Math.floor((peers.length + 1) / 2) + 1;

  if (votesReceived >= quorum) {
    becomeLeader();
  } else {
    state = STATES.FOLLOWER;

    resetElectionTimeout();
  }
}

// become leader

function becomeLeader() {
  state = STATES.LEADER;

  currentLeader = NODE_ID;

  clearTimeout(electionTimeout);

  console.log(`${NODE_ID} became LEADER`);

  startHeartbeat();
}

// heart beats

function startHeartbeat() {
  clearInterval(heartbeatInterval);

  heartbeatInterval = setInterval(async () => {
    if (state !== STATES.LEADER) {
      return;
    }

    for (const peer of peers) {
      try {
        await axios.post(
          `${peer.url}/heartbeat`,
          {
            term: currentTerm,
            leaderId: NODE_ID,
          },
          {
            timeout: 3000,
          }
        );
      } catch (err) {
        console.log(`Heartbeat failed: ${peer.id}`);
      }
    }
  }, 1000);
}

// heart beat api

// app.post("/heartbeat", (req, res) => {

//   const { term, leaderId } = req.body;

//   if (term >= currentTerm) {
//     currentTerm = term;

//     currentLeader = leaderId;

//     state = STATES.FOLLOWER;

//     resetElectionTimeout();
//   }

//   return res.json({
//     success: true,
//   });
// });

app.post("/heartbeat", (req, res) => {
  const { term, leaderId } = req.body;

  if (term < currentTerm) {
    return res.json({
      success: false,
    });
  }

  currentTerm = term;

  currentLeader = leaderId;

  state = STATES.FOLLOWER;

  resetElectionTimeout();

  return res.json({
    success: true,
  });
});

// append entries

app.post("/append-entries", async (req, res) => {
  try {
    const { term, leaderId, entries, leaderCommit } = req.body;

    if (term < currentTerm) {
      return res.json({
        success: false,
      });
    }

    currentTerm = term;

    currentLeader = leaderId;

    state = STATES.FOLLOWER;

    resetElectionTimeout();

    for (const entry of entries) {
      logEntries.push(entry);

      await pool.query(
        `
        INSERT INTO wal(
          term,
          log_index,
          operation,
          key,
          value,
          committed
        )
        VALUES($1,$2,$3,$4,$5,FALSE)
        `,
        [
          entry.term,
          entry.index,
          entry.command.operation,
          entry.command.key,
          entry.command.value,
        ]
      );
    }

    if (leaderCommit > commitIndex) {
      commitIndex = leaderCommit;

      await applyLogs();
    }

    return res.json({
      success: true,
    });
  } catch (err) {
    return res.status(500).json({
      error: err.message,
    });
  }
});

// apply logs

async function applyLogs() {
  while (lastApplied < commitIndex) {
    lastApplied++;

    const entry = logEntries[lastApplied - 1];

    if (!entry) continue;

    const key = entry.command.key;

    const value = entry.command.value;

    await redis.set(
      key,
      JSON.stringify({
        value,
        version: entry.index,
      })
    );

    await pool.query(
      `
      INSERT INTO kv_store(
        key,
        value,
        version
      )
      VALUES($1,$2,$3)
      ON CONFLICT(key)
      DO UPDATE
      SET
        value=$2,
        version=$3,
        updated_at=NOW()
      `,
      [key, value, entry.index]
    );

    await pool.query(
      `
      UPDATE wal
      SET committed=TRUE
      WHERE log_index=$1
      `,
      [entry.index]
    );

    console.log(`${NODE_ID} applied log ${entry.index}`);
  }
}

// set api

app.put("/internal/set/:key", async (req, res) => {
  try {
    if (state !== STATES.LEADER) {
      return res.status(403).json({
        success: false,
        message: "Not leader",
        leader: currentLeader,
      });
    }

    const key = req.params.key;

    const value = req.body.value;

    const newEntry = {
      term: currentTerm,
      index: logEntries.length + 1,
      command: {
        operation: "SET",
        key,
        value,
      },
    };

    /*
    APPEND TO LEADER LOG
    */

    logEntries.push(newEntry);

    /*
    WAL
    */

    await pool.query(
      `
      INSERT INTO wal(
        term,
        log_index,
        operation,
        key,
        value,
        committed
      )
      VALUES($1,$2,$3,$4,$5,FALSE)
      `,
      [newEntry.term, newEntry.index, "SET", key, value]
    );

    /*
    REPLICATE TO FOLLOWERS
    */

    let successCount = 1;

    await Promise.all(
      peers.map(async (peer) => {
        try {
          const response = await axios.post(
            `${peer.url}/append-entries`,
            {
              term: currentTerm,
              leaderId: NODE_ID,
              entries: [newEntry],
              leaderCommit: commitIndex,
            },
            {
              timeout: 3000,
            }
          );

          if (response.data.success) {
            successCount++;
          }
        } catch (err) {
          console.log(`Replication failed: ${peer.id}`);
        }
      })
    );

    /*
    QUORUM
    */

    const quorum = Math.floor((peers.length + 1) / 2) + 1;

    if (successCount >= quorum) {
      commitIndex = newEntry.index;

      await applyLogs();

      return res.json({
        success: true,
        committed: true,
        leader: NODE_ID,
        term: currentTerm,
        commitIndex,
      });
    }

    return res.status(500).json({
      success: false,
      quorumFailed: true,
    });
  } catch (err) {
    return res.status(500).json({
      error: err.message,
    });
  }
});

// get api

app.get("/get/:key", async (req, res) => {
  try {
    const key = req.params.key;

    const cached = await redis.get(key);

    if (cached) {
      return res.json({
        source: "redis",
        node: NODE_ID,
        data: JSON.parse(cached),
      });
    }

    const result = await pool.query(
      `
      SELECT *
      FROM kv_store
      WHERE key=$1
      `,
      [key]
    );

    if (result.rows.length === 0) {
      return res.status(404).json({
        success: false,
        message: "Key not found",
      });
    }

    return res.json({
      source: "postgres",
      node: NODE_ID,
      data: result.rows[0],
    });
  } catch (err) {
    return res.status(500).json({
      error: err.message,
    });
  }
});

// nodes listening on their respective port

app.listen(PORT, () => {
  console.log(`${NODE_ID} running on ${PORT}`);

  resetElectionTimeout();
});
