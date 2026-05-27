const express = require("express");
const axios = require("axios");
const crypto = require("crypto");

const app = express();

app.use(express.json());

// const nodes = ["http://node1:4001", "http://node2:4002", "http://node3:4003"];

const nodes = [
  "http://storage-node-0.storage-node-headless:4001",
  "http://storage-node-1.storage-node-headless:4001",
  "http://storage-node-2.storage-node-headless:4001",
];

// Every request made by this http client - custom instance of axios will not wait more than 5 seconds

const httpClient = axios.create({
  timeout: 5000,
});

// current leader

let currentLeader = null;

// resolve inbuilt function for promise, resolve is called after ms

function sleep(ms) {
  return new Promise((resolve) => setTimeout(resolve, ms));
}

// finding leader

async function discoverLeader() {
  for (const node of nodes) {
    try {
      const response = await httpClient.get(`${node}/raft-state`);

      if (response.data.state === "LEADER") {
        currentLeader = node;

        console.log(`Leader discovered: ${node}`);

        return node;
      }
    } catch (err) {
      console.log(`Node unavailable: ${node}`);
    }
  }

  throw new Error("No leader available");
}

// store followers

async function getFollowers() {
  const followers = [];

  for (const node of nodes) {
    try {
      const response = await httpClient.get(`${node}/raft-state`);

      if (response.data.state === "FOLLOWER") {
        followers.push(node);
      }
    } catch (err) {
      console.log(`Follower unavailable: ${node}`);
    }
  }

  return followers;
}

// fault tolerance - retry for three times if functions doesn't work

async function retry(fn, retries = 3) {
  let lastError;

  for (let i = 0; i < retries; i++) {
    try {
      return await fn();
    } catch (err) {
      lastError = err;

      console.log(`Retry attempt ${i + 1}`);

      await sleep(1000 * (i + 1));
    }
  }

  throw lastError;
}

// updating the leader

setInterval(async () => {
  try {
    await discoverLeader();
  } catch (err) {
    console.log("Leader discovery failed");
  }
}, 5000);

// PUT

app.put("/set/:key", async (req, res) => {
  try {
    if (!currentLeader) {
      await discoverLeader();
    }

    // idempotency

    let idempotencyKey = req.headers["idempotency-key"]; // if key given by user

    if (!idempotencyKey) {
      idempotencyKey = crypto.randomUUID(); // not provided create one
    }

    const response = await retry(async () => {
      // retry when there is a temporary failure
      return await httpClient.put(
        `${currentLeader}/internal/set/${req.params.key}`,
        req.body,
        {
          headers: {
            "idempotency-key": idempotencyKey,
          },
        }
      );
    });

    return res.json({
      gateway: true,
      leader: currentLeader,
      data: response.data,
    });
  } catch (err) {
    currentLeader = null;

    return res.status(500).json({
      success: false,
      error: err.message,
    });
  }
});

// GET API

// Reads go to followers first

app.get("/get/:key", async (req, res) => {
  try {
    const followers = await getFollowers();

    // Load balance

    const target =
      followers.length > 0
        ? followers[Math.floor(Math.random() * followers.length)]
        : await discoverLeader();

    const response = await retry(async () => {
      return await httpClient.get(`${target}/get/${req.params.key}`);
    });

    return res.json({
      gateway: true,
      targetNode: target,
      data: response.data,
    });
  } catch (err) {
    return res.status(500).json({
      success: false,
      error: err.message,
    });
  }
});

// health check

app.get("/health", (req, res) => {
  return res.json({
    service: "gateway",
    leader: currentLeader,
    status: "healthy",
  });
});

// server listening on 8080

app.listen(8080, () => {
  console.log("Gateway running on port 8080");
});
