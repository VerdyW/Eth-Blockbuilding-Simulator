import { ethers } from "ethers";
import Database from "better-sqlite3";
import fs from "fs";
import path from "path";

const args = process.argv.slice(2);
const isPC = args.includes("--pc");
const isLaptop = args.includes("--laptop");
const isCollect = args.includes("--collect");
const isReplay = args.includes("--replay");
const isCollectHash = args.includes("--collect-hash");
const policy = args.find(arg => arg.startsWith("--policy="))?.split("=")[1] || "highest_tip";

// === CONFIG ===
const FORK_RPC = "http://127.0.0.1:8545";      // Hardhat local fork
const MAX_TXS = 20;                            // cap bundle size for testing
const RETRY_ATTEMPTS = 3;
const SLOT_INTERVAL = 12000; // ~12s slot + 3s grace
const BATCH_SIZE = 25;       // how many txs to fetch raw in parallel


// Validate arguments
if (!isPC && !isLaptop) {
  console.log("⚠️ Use argument --pc or --laptop");
  process.exit(1);
}

if (!isCollect && !isReplay && !isCollectHash) {
  console.log("⚠️ Use --collect to gather mempool data or --replay to simulate");
  console.log("📖 Examples:");
  console.log("  node script.js --pc --collect                    # Collect mempool data");
  console.log("  node script.js --pc --replay --policy=highest_tip # Replay with highest tip policy");
  console.log("  node script.js --pc --replay --policy=fifo       # Replay with first-in-first-out");
  console.log("  node script.js --pc --replay --policy=random     # Replay with random selection");
  console.log("  node script.js --pc --collect-hash               # Collect mempool data by hash");
  process.exit(1);
}

if (isCollect && process.env.RPC_URL === undefined) {
  console.log("❌ RPC_URL is not set (required for collection mode)");
  process.exit(1);
}

// === Database Setup ===
let dbFile = isPC ? "mempool_pc.db" : "mempool_laptop.db";
const db = new Database(dbFile);

// Enhanced schema
db.exec(`
CREATE TABLE IF NOT EXISTS mempool (
    hash TEXT PRIMARY KEY,
    nonce BIGINT,                      -- store as number instead of text
    fromAddr TEXT,
    toAddr TEXT,
    valueEth TEXT,                     -- keep as TEXT if you want formatted string (e.g. "0.0012"),
                                       -- or switch to REAL/NUMERIC if you want numeric math
    gasLimit BIGINT,
    gasPrice BIGINT,
    maxFeePerGas BIGINT,
    maxPriorityFeePerGas BIGINT,
    input TEXT,
    first_seen_at TEXT,
    raw_tx TEXT,
    block_number BIGINT,                -- 64-bit safe for Ethereum
    block_height BIGINT                -- 64-bit safe for Ethereum
);
`);

db.exec(`
CREATE TABLE IF NOT EXISTS mempool_seen (
    iteration INTEGER,
    hash TEXT,
    seq_in_poll INTEGER,
    timestamp TEXT,
    block_number BIGINT,
    PRIMARY KEY (iteration, hash),
    FOREIGN KEY (hash) REFERENCES mempool(hash)
);
`);

db.exec(`
  CREATE TABLE IF NOT EXISTS mempool_log (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    iteration INTEGER,
    seq_in_poll INTEGER,
    hash TEXT,
    nonce BIGINT,
    fromAddr TEXT,
    toAddr TEXT,
    valueEth TEXT,
    gasLimit BIGINT,
    gasPrice BIGINT,
    maxFeePerGas BIGINT,
    maxPriorityFeePerGas BIGINT,
    input TEXT,
    first_seen_at TEXT,
    raw_tx TEXT,
    block_number BIGINT, 
    block_height BIGINT
);
  `)



db.exec(`
CREATE TABLE IF NOT EXISTS simulation_results (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    policy TEXT,
    iteration INTEGER,
    bundle_size INTEGER,
    timestamp TEXT,
    total_gas_used BIGINT,
    success_count INTEGER,
    failed_count INTEGER,
    avg_tip_gwei REAL,
    total_value_eth REAL
);
`);

db.exec(`
CREATE TABLE IF NOT EXISTS simulation_transactions (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    simulation_id INTEGER,
    hash TEXT,
    position INTEGER,
    success BOOLEAN,
    gas_used BIGINT,
    tip_gwei REAL,
    error_message TEXT,
    FOREIGN KEY (simulation_id) REFERENCES simulation_results(id)
);
`);

// === Helpers ===



// === COLLECTION MODE ===
if (isCollect) {
  const provider = new ethers.JsonRpcProvider(process.env.RPC_URL);

  const insertTx = db.prepare(`
INSERT INTO mempool_log (
    iteration, seq_in_poll, hash, nonce, fromAddr, toAddr, valueEth,
    gasLimit, gasPrice, maxFeePerGas, maxPriorityFeePerGas, input,
    first_seen_at, raw_tx, block_number, block_height
) VALUES (
    @iteration, @seq_in_poll, @hash, @nonce, @from, @to, @valueEth,
    @gasLimit, @gasPrice, @maxFeePerGas, @maxPriorityFeePerGas, @input,
    @first_seen_at, @raw_tx, @block_number, @block_height
)`);

  async function collectMempool() {
    let iteration = 0;
    console.log(`🔄 Starting mempool collection to ${dbFile}...\n`);

    while (true) {
      const timestamp = new Date().toISOString();
      console.log(`📥 Iteration ${iteration} - ${timestamp}`);

      try {
        const block = await provider.send("eth_getBlockByNumber", [
          "pending",
          true,
        ]);

        try {
          const chainHeight = await provider.getBlockNumber();
          console.log(`   Current block height: ${chainHeight}`);

          if (block && chainHeight && block.transactions?.length) {
          console.log(
            `   Found ${block.transactions.length} pending transactions`
          );
          let processed = 0;

          db.transaction(() => {
            block.transactions.forEach((tx, idx) => {
              const row = {
                iteration,
                seq_in_poll: idx,
                hash: tx.hash,
                nonce: parseInt(tx.nonce, 16),
                from: tx.from,
                to: tx.to,
                valueEth: ethers.formatEther(tx.value || 0),
                gasLimit: tx.gas || tx.gasLimit,
                gasPrice: tx.gasPrice?.toString(),
                maxFeePerGas: tx.maxFeePerGas?.toString(),
                maxPriorityFeePerGas: tx.maxPriorityFeePerGas?.toString(),
                input: tx.input,
                first_seen_at: timestamp,
                raw_tx: null, // ❌ skip raw_tx for now
                block_number: block.number ? parseInt(block.number, 16) : null,
                block_height: chainHeight
              };
              insertTx.run(row);
              processed++;
            });
          })();

          console.log(`   ✅ Processed ${processed} transactions`);
        } else {
          console.log("   📭 No pending transactions found");
        }
        } catch (error) {
          console.warn("⚠️ Could not fetch block height:", error.message);
        }

        
      } catch (err) {
        console.error("⚠️ Error fetching:", err.message);
      }

      iteration++;
      await new Promise((r) => setTimeout(r, SLOT_INTERVAL));
    }
  }

  // Start collection
  collectMempool().catch(console.error);
}

// === BACKFILL RAW_TX MODE ===
if (isCollectHash) {
  const provider = new ethers.JsonRpcProvider(process.env.RPC_URL);

  const updateRaw = db.prepare(`
    UPDATE mempool_log SET raw_tx = @raw_tx WHERE hash = @hash
  `);

  async function backfillRawTx() {
    console.log("🔄 Starting backfill for missing raw_tx...\n");

    while (true) {
      // Grab up to 15 missing hashes
      const missing = db
        .prepare("SELECT hash FROM mempool_log WHERE raw_tx IS NULL LIMIT 15")
        .all();

      if (!missing.length) {
        console.log("✅ No missing raw_tx entries, exiting...");
        process.exit(0);
      }

      const hashes = missing.map((row) => row.hash);
      console.log(`📥 Fetching raw_tx for ${hashes.length} hashes`);

      try {
        // Send batch RPC request
        const batch = hashes.map((h, i) => ({
          jsonrpc: "2.0",
          id: i,
          method: "eth_getRawTransactionByHash",
          params: [h],
        }));

        const results = await provider.send("rpc_batch", batch).catch(async () => {
          // ethers v6 doesn't expose batch directly, but you can call raw `provider.send`
          // fallback: do Promise.all instead
          return await Promise.all(
            hashes.map((h) =>
              provider.send("eth_getRawTransactionByHash", [h]).catch(() => null)
            )
          );
        });

        // If results is from fallback (array of raws)
        if (Array.isArray(results)) {
          results.forEach((raw, i) => {
            if (raw) {
              updateRaw.run({ hash: hashes[i], raw_tx: raw });
              console.log(`   ✅ Updated raw_tx for ${hashes[i]}`);
            } else {
              console.log(`   ⚠️ No raw_tx returned for ${hashes[i]}`);
            }
          });
        } else {
          // If results is JSON-RPC array response
          results.forEach((res, i) => {
            const raw = res?.result;
            if (raw) {
              updateRaw.run({ hash: hashes[i], raw_tx: raw });
              console.log(`   ✅ Updated raw_tx for ${hashes[i]}`);
            } else {
              console.log(`   ⚠️ No raw_tx returned for ${hashes[i]}`);
            }
          });
        }
      } catch (err) {
        console.error(`   ⚠️ Batch error: ${err.message}`);
        console.log("   ⏳ Waiting 15s before retry...");
        await new Promise((r) => setTimeout(r, 15_000));
      }
    }
  }

  backfillRawTx().catch(console.error);
}





// === REPLAY MODE ===
if (isReplay) {


  // Block building policies
  // === Fork RPC ===
  const fork = new ethers.JsonRpcProvider(FORK_RPC);

// === Helpers ===
function bigIntOrZero(val) {
  try { return BigInt(val || 0); } catch { return 0n; }
}

function formatGwei(wei) {
  try {
    return parseFloat(ethers.formatUnits(wei, "gwei"));
  } catch {
    return 0;
  }
}

function calculateEffectiveTip(tx, baseFee = 0n) {
  const baseFeeWei = bigIntOrZero(baseFee);

  // EIP-1559
  if (tx.maxFeePerGas != null && tx.maxPriorityFeePerGas != null) {
    const maxFee = bigIntOrZero(tx.maxFeePerGas);
    const maxPriorityFee = bigIntOrZero(tx.maxPriorityFeePerGas);

    if (maxFee < baseFeeWei) return 0n;

    const maxPossibleTip = maxFee - baseFeeWei;
    return maxPriorityFee < maxPossibleTip ? maxPriorityFee : maxPossibleTip;
  }

  // Legacy
  if (tx.gasPrice != null) {
    const gasPrice = bigIntOrZero(tx.gasPrice);
    if (gasPrice < baseFeeWei) return 0n;
    return gasPrice - baseFeeWei;
  }

  // Fallback
  return 0n;
}


async function getCurrentBaseFee(provider) {
  try {
    const block = await provider.getBlock("latest");
    console.log(block.baseFeePerGas)
    return block.baseFeePerGas || 0n;
  } catch (error) {
    console.warn("⚠️ Could not fetch base fee, using 0:", error.message);
    return 0n;
  }
}

// === Bundle Selection with Nonce Ordering ===
function selectValidBundle(txs, maxSize) {
  const selected = [];
  const nonceTracker = {}; // Track expected nonce per address
  
  for (const tx of txs) {
    if (selected.length >= maxSize) break;
    
    // Get the current nonce for this address
    const currentNonce = nonceTracker[tx.fromAddr];
    
    // If we haven't seen this address yet, accept any nonce
    // If we have, only accept the next sequential nonce
    if (currentNonce === undefined) {
      // First transaction from this address
      selected.push(tx);
      nonceTracker[tx.fromAddr] = tx.nonce + 1;
    } else if (tx.nonce === currentNonce) {
      // Correct next nonce
      selected.push(tx);
      nonceTracker[tx.fromAddr] = tx.nonce + 1;
    }
    // Otherwise skip this transaction (out of order nonce)
  }
  
  return selected;
}

// === Policies ===
const POLICIES = {
  highest_tip: (txs, baseFee) => {
    return txs
      .map(tx => ({ ...tx, tip: calculateEffectiveTip(tx, baseFee) }))
      .sort((a, b) => (b.tip > a.tip ? 1 : -1));
  },

  highest_gas_price: (txs) => {
    return txs.sort((a, b) => {
      const gasA = bigIntOrZero(a.gasPrice || a.maxFeePerGas);
      const gasB = bigIntOrZero(b.gasPrice || b.maxFeePerGas);
      return gasB > gasA ? 1 : -1;
    });
  },

  fifo: (txs) => {
    // First-in-first-out: maintain original order from mempool_seen
    return txs; // Already ordered by seq_in_poll from your SQL query
  },

  random: (txs) => {
    return [...txs].sort(() => Math.random() - 0.5); // Create a copy first
  },

  largest_value: (txs) => {
    return txs.sort((a, b) => {
      const valueA = parseFloat(a.valueEth || 0);
      const valueB = parseFloat(b.valueEth || 0);
      return valueB - valueA;
    });
  }
};

// === Test fork connection ===
async function testForkConnection() {
  try {
    await fork.getBlockNumber();
    console.log("✅ Fork connection successful");
  } catch (error) {
    console.error("❌ Cannot connect to fork:", error.message);
    console.log("💡 Make sure Hardhat fork is running: npx hardhat node --fork $RPC_URL");
    process.exit(1);
  }
}

// === Simulation of one transaction ===
async function simulateTransaction(tx) {
  const result = {
    success: false,
    gasUsed: 0,
    error: null
  };

  try {
    const callData = {
        from: tx.fromAddr,
        to: tx.toAddr,
        data: tx.input,

        // ✅ convert ETH string → wei BigInt → hex
        value: ethers.toBeHex(ethers.parseEther(tx.valueEth || "0")),

        gas: ethers.toBeHex(BigInt(tx.gasLimit || 21000)),
        maxFeePerGas: ethers.toBeHex(BigInt(tx.maxFeePerGas || 0)),
        maxPriorityFeePerGas: ethers.toBeHex(BigInt(tx.maxPriorityFeePerGas || 0)),
        nonce: ethers.toBeHex(BigInt(tx.nonce || 0)),
    };

    try {
      // First attempt: simulate execution
      await fork.send("eth_call", [callData, "latest"]);
      result.success = true;

      // Try to estimate gas used
      const gasEstimate = await fork.send("eth_estimateGas", [callData]);
      result.gasUsed = parseInt(gasEstimate, 16);
    } catch (err) {
      result.success = false;

      // Some RPCs include the gas consumed in the error data
      if (err?.error?.data) {
        try {
          result.gasUsed = parseInt(err.error.data, 16);
        } catch {
          result.gasUsed = parseInt(tx.gasLimit || "0x0", 16);
        }
      } else {
        // Last fallback: assume gasLimit
        result.gasUsed = parseInt(tx.gasLimit || "0x0", 16);
      }

      result.error = err.message;
    }
  } catch (error) {
    result.error = error.message;
  }

  return result;
}


  const timestamp = new Date().toLocaleString("sv-SE", { timeZone: "Asia/Jakarta" }).replace(/[: ]/g, "-");

  const dir = path.join("simulation_result", timestamp, policy);

    if (!fs.existsSync(dir)) {
    fs.mkdirSync(dir, { recursive: true });
    }

    // Build file paths relative to `dir`
    const summaryFile = path.join(dir, `simulation_summary_${policy}.csv`);
    const detailsFile = path.join(dir, `simulation_details_${policy}.csv`);
    const comparisonFile = path.join(dir, `bundle_comparison_${policy}.csv`);


  // Initialize CSV files
  fs.writeFileSync(summaryFile, 
    "iteration,policy,bundle_size,timestamp,total_gas_used,success_count,failed_count,success_rate,avg_tip_gwei,total_value_eth,simulation_duration_ms\n"
  );

  fs.writeFileSync(detailsFile,
    "iteration,policy,position,hash,from_addr,to_addr,nonce,gas_limit,gas_price_gwei,max_fee_gwei,max_priority_fee_gwei,tip_gwei,value_eth,success,gas_used,error_message\n"
  );

  fs.writeFileSync(comparisonFile,
    "iteration,policy,original_position,selected_position,hash,tip_gwei,was_selected,selection_reason\n"
  );

  async function replaySimulation() {
    console.log(`🎮 Starting replay simulation with policy: ${policy}\n`);
    console.log(`📄 CSV files will be generated:`);
    console.log(`   📊 Summary: ${summaryFile}`);
    console.log(`   📋 Details: ${detailsFile}`);
    console.log(`   🔄 Comparison: ${comparisonFile}\n`);
    
    await testForkConnection();

    if (!POLICIES[policy]) {
      console.error(`❌ Unknown policy: ${policy}`);
      console.log(`Available policies: ${Object.keys(POLICIES).join(", ")}`);
      process.exit(1);
    }

    // Get unique iterations from database
    const iterations = db.prepare(`
      SELECT DISTINCT iteration 
      FROM mempool_log 
      ORDER BY iteration
    `).all();

    console.log(`📊 Found ${iterations.length} iterations in database`);

     // 🔥 GET CURRENT BASE FEE FROM FORK
    


    const insertSimResult = db.prepare(`
      INSERT INTO simulation_results (
        policy, iteration, bundle_size, timestamp, total_gas_used,
        success_count, failed_count, avg_tip_gwei, total_value_eth
      ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)
    `);

    const insertSimTx = db.prepare(`
      INSERT INTO simulation_transactions (
        simulation_id, hash, position, success, gas_used, tip_gwei, error_message
      ) VALUES (?, ?, ?, ?, ?, ?, ?)
    `);

    for (const { iteration } of iterations) {

        const { block_height } = db.prepare(`
        SELECT distinct block_height
        FROM mempool_log m
        WHERE m.iteration = ?
        `).get(iteration);

        await fork.send("hardhat_reset", [{
        forking: {
            jsonRpcUrl: process.env.RPC_URL,
            blockNumber: block_height 
        }
        }]);

      const iterationStart = Date.now();
      const currentBaseFee = await getCurrentBaseFee(fork);
      console.log(`   ⛽ Current base fee: ${formatGwei(currentBaseFee).toFixed(10)} Gwei`);
      try {
        console.log(`\n🔄 Simulating iteration ${iteration}`);
        
        // Get transactions from this iteration
        const txs = db.prepare(`
          SELECT * FROM mempool_log
          WHERE iteration = ?
          ORDER BY seq_in_poll
        `).all(iteration).map((tx, i) => ({ ...tx, originalPosition: i }));;

        if (txs.length === 0) {
          console.log("   📭 No transactions in this iteration");
          continue;
        }

        console.log(`   📥 Loaded ${txs.length} transactions from database`);

        // Apply policy and track original positions
        //const originalTxs = txs.map((tx, index) => ({ ...tx, originalPosition: index }));
        const orderedTxs = POLICIES[policy](txs, currentBaseFee);
        const selectedTxs = selectValidBundle(orderedTxs, MAX_TXS);

        console.log(`   🎯 Selected ${selectedTxs.length} transactions using ${policy} policy`);

        // Write bundle comparison data
        orderedTxs.forEach((tx, selectedIndex) => {
          const tip = formatGwei(calculateEffectiveTip(tx, currentBaseFee));
          const wasSelected = selectedIndex < MAX_TXS;
          const reason = selectedIndex < MAX_TXS ? "selected" : "excluded_by_limit";
          
          const compRow = [
            iteration,
            policy,
            tx.originalPosition,
            selectedIndex,
            tx.hash,
            tip.toFixed(6),
            wasSelected,
            reason
          ].map(field => `"${field}"`).join(",");
          
          fs.appendFileSync(comparisonFile, compRow + "\n");
        });

        // Simulate transactions
        const results = [];
        let successCount = 0;
        let failedCount = 0;
        let totalGasUsed = 0;
        let totalValue = 0;
        let totalTip = 0;

        for (const [position, tx] of selectedTxs.entries()) {
          const simResult = await simulateTransaction(tx);
          const tip = formatGwei(calculateEffectiveTip(tx, currentBaseFee));
          
          results.push({
            ...simResult,
            hash: tx.hash,
            position,
            tip,
            tx
          });

          if (simResult.success) {
            successCount++;
            totalTip += tip;
          } else {
            failedCount++;
          }

          totalGasUsed += simResult.gasUsed;
          totalValue += parseFloat(tx.valueEth || 0);

          const status = simResult.success ? "✅" : "❌";
          console.log(`     ${status} ${tx.hash.slice(0, 10)}... | Gas: ${simResult.gasUsed.toLocaleString()} | Tip: ${tip.toFixed(2)} Gwei`);

          // Write detailed transaction results to CSV
          const detailRow = [
            iteration,
            policy,
            position,
            tx.hash,
            tx.fromAddr,
            tx.toAddr || "",
            tx.nonce,
            tx.gasLimit,
            formatGwei(tx.gasPrice || 0).toFixed(6),
            formatGwei(tx.maxFeePerGas || 0).toFixed(6),
            formatGwei(tx.maxPriorityFeePerGas || 0).toFixed(6),
            tip.toFixed(6),
            tx.valueEth || "0",
            simResult.success,
            simResult.gasUsed,
            (simResult.error || "").replace(/"/g, '""') // Escape quotes
          ].map(field => `"${field}"`).join(",");
          
          fs.appendFileSync(detailsFile, detailRow + "\n");
        }

        // Calculate metrics
        const avgTip = selectedTxs.length > 0 ? totalTip / selectedTxs.length : 0;
        const successRate = selectedTxs.length > 0 ? (successCount / selectedTxs.length * 100) : 0;
        const iterationDuration = Date.now() - iterationStart;
        const iterationTimestamp = new Date().toISOString();

        // Save to database
        const simResult = insertSimResult.run(
        String(policy),
        Number(iteration),
        Number(selectedTxs.length),
        String(iterationTimestamp),
        Number(totalGasUsed) || 0,
        Number(successCount) || 0,
        Number(failedCount) || 0,
        Number(avgTip) || 0,
        Number(totalValue) || 0
        );


        // Save individual transaction results to database
        for (const result of results) {
        insertSimTx.run(
            Number(simResult.lastInsertRowid),       // row id
            String(result.hash),                     // tx hash
            Number(result.position),                 // position
            result.success ? 1 : 0,                  // boolean → int
            Number(result.gasUsed) || 0,             // ensure number
            Number(result.tip) || 0,                 // ensure number
            result.error ? String(result.error) : "" // ensure string
        );
        }


        // Write summary results to CSV
        const summaryRow = [
          iteration,
          policy,
          selectedTxs.length,
          iterationTimestamp,
          totalGasUsed,
          successCount,
          failedCount,
          successRate.toFixed(2),
          avgTip.toFixed(6),
          totalValue.toFixed(8),
          iterationDuration
        ].map(field => `"${field}"`).join(",");
        
        fs.appendFileSync(summaryFile, summaryRow + "\n");

        console.log(`   📊 Results: ${successCount}/${selectedTxs.length} successful (${successRate.toFixed(1)}%) | Total Gas: ${totalGasUsed.toLocaleString()} | Avg Tip: ${avgTip.toFixed(2)} Gwei`);

      } catch (error) {
        console.error(`❌ Error simulating iteration ${iteration}:`, error.message);
        
        // Write error to summary CSV
        const errorRow = [
          iteration,
          policy,
          0,
          new Date().toISOString(),
          0,
          0,
          0,
          0,
          0,
          0,
          Date.now() - iterationStart
        ].map(field => `"${field}"`).join(",");
        
        fs.appendFileSync(summaryFile, errorRow + "\n");
      }

      // Small delay between iterations
      await new Promise(resolve => setTimeout(resolve, 1000));
    }

    // Generate final summary report
    const summary = db.prepare(`
      SELECT 
        policy,
        COUNT(*) as total_simulations,
        AVG(bundle_size) as avg_bundle_size,
        SUM(total_gas_used) as total_gas,
        SUM(success_count) as total_successes,
        SUM(failed_count) as total_failures,
        AVG(avg_tip_gwei) as overall_avg_tip,
        AVG(success_count * 100.0 / NULLIF(bundle_size, 0)) as avg_success_rate,
        SUM(total_value_eth) as total_value_processed
      FROM simulation_results 
      WHERE policy = ?
      GROUP BY policy
    `).get(policy);

    console.log(`\n📊 SIMULATION SUMMARY - ${policy.toUpperCase()} POLICY`);
    console.log(`=====================================`);
    console.log(`Total Iterations: ${summary.total_simulations}`);
    console.log(`Avg Bundle Size: ${summary.avg_bundle_size.toFixed(1)}`);
    console.log(`Total Gas Used: ${summary.total_gas.toLocaleString()}`);
    console.log(`Success Rate: ${summary.avg_success_rate.toFixed(1)}%`);
    console.log(`Average Tip: ${summary.overall_avg_tip.toFixed(2)} Gwei`);
    console.log(`Total Value: ${summary.total_value_processed.toFixed(4)} ETH`);

    console.log(`\n📄 CSV FILES GENERATED:`);
    console.log(`📊 Summary Report: ${summaryFile}`);
    console.log(`📋 Detailed Results: ${detailsFile}`);
    console.log(`🔄 Bundle Comparison: ${comparisonFile}`);
    
    console.log(`\n💾 Results also saved to database: ${dbFile}`);
    console.log(`🔍 Query results with: SELECT * FROM simulation_results WHERE policy = '${policy}';`);

    // Generate a quick analysis CSV comparing all policies
    const allPolicies = db.prepare(`
      SELECT 
        policy,
        COUNT(*) as simulations,
        AVG(bundle_size) as avg_bundle_size,
        AVG(success_count * 100.0 / NULLIF(bundle_size, 0)) as success_rate,
        AVG(avg_tip_gwei) as avg_tip,
        SUM(total_gas_used) as total_gas,
        SUM(total_value_eth) as total_value
      FROM simulation_results 
      GROUP BY policy
      ORDER BY avg_tip DESC
    `).all();

    if (allPolicies.length > 1) {
    const timestamp = new Date().toLocaleString("sv-SE", { timeZone: "Asia/Jakarta" }).replace(/[: ]/g, "-");

    const dir = path.join("simulation_result", timestamp, policy);

    if (!fs.existsSync(dir)) {
    fs.mkdirSync(dir, { recursive: true });
    }

    // Build file paths relative to `dir`
      const policyComparisonFile = path.join(dir, `policy_comparison_${timestamp}.csv`);
      const comparisonHeader = "policy,simulations,avg_bundle_size,success_rate,avg_tip_gwei,total_gas_used,total_value_eth\n";
      fs.writeFileSync(policyComparisonFile, comparisonHeader);
      
      allPolicies.forEach(policy => {
        const row = [
          policy.policy,
          policy.simulations,
          policy.avg_bundle_size.toFixed(1),
          policy.success_rate.toFixed(2),
          policy.avg_tip.toFixed(6),
          policy.total_gas,
          policy.total_value.toFixed(8)
        ].map(field => `"${field}"`).join(",");
        fs.appendFileSync(policyComparisonFile, row + "\n");
      });
      
      console.log(`📈 Policy Comparison: ${policyComparisonFile}`);
    }
  }

  // Start replay
  replaySimulation().catch(console.error);
}

// Graceful shutdown
process.on('SIGINT', () => {
  console.log('\n🛑 Shutting down gracefully...');
  db.close();
  process.exit(0);
});