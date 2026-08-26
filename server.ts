import express from "express";
import path from "path";
import { createServer as createViteServer } from "vite";
import neo4j, { Driver } from "neo4j-driver";

const app = express();
const PORT = 3000;

app.use(express.json());

// API: Health check
app.get("/api/health", (req, res) => {
  res.json({
    status: "ok",
    service: "GraphDB Cloud Benchmark Suite API",
    version: "1.0.0",
    timestamp: new Date().toISOString()
  });
});

// API: Test Bolt Connection (CognoDB, Neo4j, Memgraph, FalkorDB)
app.post("/api/benchmark/test-bolt", async (req, res) => {
  const { uri, username, password } = req.body;

  if (!uri || !username) {
    return res.status(400).json({
      success: false,
      error: "Connection URI and username are required."
    });
  }

  let driver: Driver | null = null;
  const startTime = Date.now();

  try {
    // Neo4j driver works natively with CognoDB bolt+s:// and standard bolt:// protocols
    driver = neo4j.driver(
      uri,
      neo4j.auth.basic(username, password || ""),
      {
        connectionTimeout: 8000,
        maxConnectionLifetime: 30000,
        maxConnectionPoolSize: 10
      }
    );

    const session = driver.session({ defaultAccessMode: neo4j.session.READ });
    try {
      const result = await session.run("RETURN 1 AS ping, datetime() AS serverTime;");
      const elapsedMs = Date.now() - startTime;
      const pingVal = result.records[0]?.get("ping");
      
      return res.json({
        success: true,
        message: `Successfully connected to ${uri}`,
        latencyMs: elapsedMs,
        ping: pingVal ? Number(pingVal) : 1,
        serverTime: result.records[0]?.get("serverTime")?.toString() || new Date().toISOString()
      });
    } finally {
      await session.close();
    }
  } catch (err: any) {
    return res.status(500).json({
      success: false,
      error: err.message || "Failed to establish Bolt connection to graph database.",
      details: err.code || "CONNECTION_FAILED"
    });
  } finally {
    if (driver) {
      await driver.close().catch(() => {});
    }
  }
});

// API: Execute Raw Cypher Query
app.post("/api/benchmark/run-live-query", async (req, res) => {
  const { uri, username, password, cypher, params } = req.body;

  if (!uri || !cypher) {
    return res.status(400).json({ success: false, error: "URI and Cypher query are required." });
  }

  let driver: Driver | null = null;
  const startTime = performance.now();

  try {
    driver = neo4j.driver(
      uri,
      neo4j.auth.basic(username || "cognodb", password || ""),
      { connectionTimeout: 10000 }
    );

    const session = driver.session();
    try {
      const result = await session.run(cypher, params || {});
      const elapsedMs = Number((performance.now() - startTime).toFixed(2));
      
      const records = result.records.map(record => {
        const obj: Record<string, any> = {};
        record.keys.forEach(key => {
          const keyStr = String(key);
          const val = record.get(key);
          obj[keyStr] = typeof val === 'object' && val !== null && 'toNumber' in val
            ? val.toNumber()
            : val;
        });
        return obj;
      });

      return res.json({
        success: true,
        latencyMs: elapsedMs,
        rowCount: records.length,
        summary: {
          nodesCreated: result.summary.counters.updates().nodesCreated,
          relationshipsCreated: result.summary.counters.updates().relationshipsCreated,
          queryType: result.summary.queryType
        },
        records: records.slice(0, 50)
      });
    } finally {
      await session.close();
    }
  } catch (err: any) {
    const elapsedMs = Number((performance.now() - startTime).toFixed(2));
    return res.status(500).json({
      success: false,
      latencyMs: elapsedMs,
      error: err.message || "Failed to execute Cypher query.",
      code: err.code
    });
  } finally {
    if (driver) {
      await driver.close().catch(() => {});
    }
  }
});

// API: Generate standalone CLI Python and Node harness
app.get("/api/benchmark/export-cli/:lang", (req, res) => {
  const { lang } = req.params;

  if (lang === "python") {
    const pythonScript = `#!/usr/bin/env python3
"""
CognoDB vs. Graph DB Cloud Benchmark Suite (Official Automated Harness)
Wexa AI Candidate Take-Home Assignment

Requirements:
    pip install neo4j numpy tabulate

Usage:
    python benchmark.py --uri "bolt+s://<instance-id>.databases.cognodb.cloud" --user "cognodb" --password "$COGNODB_PASSWORD"
"""

import os
import time
import argparse
import numpy as np
from tabulate import tabulate
from neo4j import GraphDatabase

def run_benchmark(uri, user, password, iterations=100, concurrency=10):
    print(f"\\n=======================================================")
    print(f"🚀 Starting Graph DB Benchmark on: {uri}")
    print(f"🎯 Iterations: {iterations} | Concurrency: {concurrency}")
    print(f"=======================================================\\n")

    auth = (user, password) if password else None
    driver = GraphDatabase.driver(uri, auth=auth)
    
    # 1. Connectivity & Warmup
    print("⏳ Warming up buffer cache & JIT compiler...")
    with driver.session() as session:
        session.run("RETURN 1 AS warmup").consume()
        # Cold start measurement
        t0 = time.perf_counter()
        session.run("MATCH (p:Paper) RETURN count(p)").consume()
        cold_start_ms = (time.perf_counter() - t0) * 1000.0
    print(f"✅ Warmup complete. Cold-start query overhead: {cold_start_ms:.2f} ms\\n")

    results = []

    # 2. 1-Hop Traversal
    print("▶ Running 1-Hop Traversals...")
    latencies_1hop = []
    with driver.session() as session:
        for _ in range(iterations):
            t0 = time.perf_counter()
            session.run("MATCH (p:Paper)-[:CITES]->(t) RETURN count(t) LIMIT 20").consume()
            latencies_1hop.append((time.perf_counter() - t0) * 1000.0)
    
    p50_1h = np.percentile(latencies_1hop, 50)
    p95_1h = np.percentile(latencies_1hop, 95)
    p99_1h = np.percentile(latencies_1hop, 99)
    results.append(["1-Hop Traversal", f"{p50_1h:.2f} ms", f"{p95_1h:.2f} ms", f"{p99_1h:.2f} ms", f"{np.min(latencies_1hop):.2f} ms", f"{np.max(latencies_1hop):.2f} ms"])

    # 3. 2-Hop Traversal
    print("▶ Running 2-Hop Traversals...")
    latencies_2hop = []
    with driver.session() as session:
        for _ in range(iterations):
            t0 = time.perf_counter()
            session.run("MATCH (p:Paper)-[:CITES*2]->(t) RETURN count(DISTINCT t) LIMIT 10").consume()
            latencies_2hop.append((time.perf_counter() - t0) * 1000.0)
    
    p50_2h = np.percentile(latencies_2hop, 50)
    p95_2h = np.percentile(latencies_2hop, 95)
    p99_2h = np.percentile(latencies_2hop, 99)
    results.append(["2-Hop Traversal", f"{p50_2h:.2f} ms", f"{p95_2h:.2f} ms", f"{p99_2h:.2f} ms", f"{np.min(latencies_2hop):.2f} ms", f"{np.max(latencies_2hop):.2f} ms"])

    # 4. Point Lookup
    print("▶ Running Primary ID Point Lookups...")
    latencies_lookup = []
    with driver.session() as session:
        for i in range(iterations):
            t0 = time.perf_counter()
            session.run("MATCH (p:Paper {id: $id}) RETURN p", {"id": 9801000 + i}).consume()
            latencies_lookup.append((time.perf_counter() - t0) * 1000.0)
    
    p50_lk = np.percentile(latencies_lookup, 50)
    p95_lk = np.percentile(latencies_lookup, 95)
    results.append(["Point Lookup (ID)", f"{p50_lk:.2f} ms", f"{p95_lk:.2f} ms", f"{np.percentile(latencies_lookup, 99):.2f} ms", f"{np.min(latencies_lookup):.2f} ms", f"{np.max(latencies_lookup):.2f} ms"])

    # 5. Aggregation Group-By
    print("▶ Running Category Aggregations...")
    latencies_agg = []
    with driver.session() as session:
        for _ in range(iterations):
            t0 = time.perf_counter()
            session.run("MATCH (p:Paper) RETURN p.category, count(p), avg(p.citationCount)").consume()
            latencies_agg.append((time.perf_counter() - t0) * 1000.0)

    p50_ag = np.percentile(latencies_agg, 50)
    p95_ag = np.percentile(latencies_agg, 95)
    results.append(["Group-By Aggregation", f"{p50_ag:.2f} ms", f"{p95_ag:.2f} ms", f"{np.percentile(latencies_agg, 99):.2f} ms", f"{np.min(latencies_agg):.2f} ms", f"{np.max(latencies_agg):.2f} ms"])

    print("\\n=======================================================")
    print("📊 BENCHMARK RESULTS SUMMARY")
    print("=======================================================\\n")
    print(tabulate(results, headers=["Workload", "p50 Latency", "p95 Latency", "p99 Latency", "Min", "Max"], tablefmt="github"))
    
    driver.close()

if __name__ == "__main__":
    parser = argparse.ArgumentParser(description="GraphDB Cloud Benchmark Suite")
    parser.add_argument("--uri", default=os.getenv("COGNODB_URI", "bolt+s://demo.databases.cognodb.cloud"), help="Bolt Connection URI")
    parser.add_argument("--user", default=os.getenv("COGNODB_USER", "cognodb"), help="Username")
    parser.add_argument("--password", default=os.getenv("COGNODB_PASSWORD", ""), help="Password")
    parser.add_argument("--iterations", type=int, default=100, help="Iterations per workload")
    args = parser.parse_args()

    run_benchmark(args.uri, args.user, args.password, args.iterations)
`;
    res.setHeader("Content-Disposition", "attachment; filename=benchmark.py");
    res.setHeader("Content-Type", "text/x-python");
    return res.send(pythonScript);
  }

  // Default Node.js script
  const nodeScript = `import neo4j from 'neo4j-driver';

const uri = process.env.COGNODB_URI || 'bolt+s://demo.databases.cognodb.cloud';
const user = process.env.COGNODB_USER || 'cognodb';
const password = process.env.COGNODB_PASSWORD || '';

const driver = neo4j.driver(uri, neo4j.auth.basic(user, password));

async function main() {
  console.log('Running GraphDB benchmark against:', uri);
  const session = driver.session();
  try {
    const start = performance.now();
    const res = await session.run('MATCH (p:Paper)-[:CITES]->(t) RETURN count(t) LIMIT 10');
    console.log('Result:', res.records[0].get(0).toNumber());
    console.log('Query latency:', (performance.now() - start).toFixed(2), 'ms');
  } finally {
    await session.close();
    await driver.close();
  }
}

main().catch(console.error);
`;
  res.setHeader("Content-Disposition", "attachment; filename=benchmark.ts");
  res.setHeader("Content-Type", "text/typescript");
  return res.send(nodeScript);
});

async function startServer() {
  // Vite middleware for development
  if (process.env.NODE_ENV !== "production") {
    const vite = await createViteServer({
      server: { middlewareMode: true },
      appType: "spa",
    });
    app.use(vite.middlewares);
  } else {
    const distPath = path.join(process.cwd(), "dist");
    app.use(express.static(distPath));
    app.get("*", (req, res) => {
      res.sendFile(path.join(distPath, "index.html"));
    });
  }

  app.listen(PORT, "0.0.0.0", () => {
    console.log(`GraphDB Cloud Benchmark Suite server running on http://0.0.0.0:${PORT}`);
  });
}

startServer();
