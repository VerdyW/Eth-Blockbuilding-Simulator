const Database = require("better-sqlite3");
const hre = require("hardhat");
const { ethers } = hre;

async function main() {
  await hre.network.provider.request({
    method: "hardhat_reset",
    params: [{
      forking: {
        jsonRpcUrl: process.env.RPC_URL,
        blockNumber: 9245743,
      },
      mining: { auto: false },
    }]
  });
  console.log("🔄 Hardhat fork reset at block 9245743");

  const db = new Database("mempool_pc.db");
  const snapshot = db.prepare("SELECT * FROM mempool_log where iteration = 1 order by seq_in_poll LIMIT 50").all();

  let gasUsed = 0n;
  const BLOCK_GAS_LIMIT = 30_000_000n;

  for (let i = 0; i < snapshot.length; i++) {
    const tx = snapshot[i];

    try {
      const txReq = {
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

      await ethers.provider.send("eth_call", [txReq, "latest"]);

      gasUsed += BigInt(tx.gasLimit || 0);
      console.log(`✅ Tx ${tx.hash} ok`);

      if (gasUsed > BLOCK_GAS_LIMIT) break;
    } catch (e) {
      console.log(`❌ Tx ${tx.hash} failed: ${e.message}`);
    }
  }

  await hre.network.provider.request({ method: "evm_mine", params: [] });
  console.log("⛏️  Block mined with simulated txs");
}

main().catch(console.error);
