require("@nomicfoundation/hardhat-toolbox");
require("dotenv").config({ path: "testnet.env" });

const chainId = Number(process.env.CHAIN_ID) || 31337;

task("show-chainid", "Prints the configured chainId", async (_, hre) => {
  console.log("Configured hardhat.chainId =", hre.network.config.chainId);
});

/**
 * @type import('hardhat/config').HardhatUserConfig
 */
module.exports = {
  solidity: "0.8.24",
  networks: {
    sepolia: {
      url: process.env.RPC_URL,
      accounts: [], // add private keys if you need funded accounts
      chainId: 11155111, // explicit for Sepolia network
    },
    hardhat: {
      chainId, // 🔑 read directly from env
      forking: {
        url: process.env.RPC_URL,
        blockNumber: undefined, // or fix a block for reproducibility
      },
    },
  },
};
