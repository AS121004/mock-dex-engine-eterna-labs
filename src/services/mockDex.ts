// Helper function to simulate network delay
const sleep = (ms: number) => new Promise((resolve) => setTimeout(resolve, ms));

export class MockDexRouter {
  // Mock base price for calculation (e.g., 1 SOL = 150 USDC)
  private basePrices: Record<string, number> = {
    "SOL-USDC": 150,
    "USDC-SOL": 0.0066,
  };

  /**
   * Simulates fetching a quote from Raydium
   * Returns price with slight variance (+/- 1%)
   */
  async getRaydiumQuote(pair: string, amount: number) {
    await sleep(500); // Simulate network latency
    const base = this.basePrices[pair] || 100; // Default to 100 if pair unknown

    // Raydium price logic: Base * (0.99 to 1.01 variance)
    const variance = 0.99 + Math.random() * 0.02;
    const pricePerToken = base * variance;

    return {
      dex: "Raydium",
      price: pricePerToken * amount, // Total value
      pricePerToken,
      fee: 0.003,
    };
  }

  /**
   * Simulates fetching a quote from Meteora
   * Returns price with slightly higher variance (+/- 2%)
   */
  async getMeteoraQuote(pair: string, amount: number) {
    await sleep(500);
    const base = this.basePrices[pair] || 100;

    // Meteora price logic: Base * (0.98 to 1.02 variance)
    const variance = 0.98 + Math.random() * 0.04;
    const pricePerToken = base * variance;

    return {
      dex: "Meteora",
      price: pricePerToken * amount,
      pricePerToken,
      fee: 0.002,
    };
  }

  /**
   * Simulates executing the trade on the blockchain
   */
  async executeSwap(dex: string, amount: number) {
    await sleep(2000); // Simulate 2s block time

    // 10% chance of failure to test error handling logic
    if (Math.random() < 0.1) {
      throw new Error("Slippage Exceeded: Transaction Reverted");
    }

    return {
      txHash: "sol_" + Math.random().toString(36).substring(7),
      status: "confirmed",
    };
  }
}
