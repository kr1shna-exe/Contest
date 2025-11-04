import { createClient } from "redis";
import { Server } from "socket.io";
import { createServer } from "http";

const publisher = createClient({
  url: "redis://localhost:6379",
});
const PORT = 3001;
const payload = {
  method: "SUBSCRIBE",
  params: [
    "bookTicker.SOL_USDC_PERP",
    "bookTicker.BTC_USDC_PERP",
    "bookTicker.ETH_USDC_PERP",
  ],
};

const decimal: any = {
  SOL_USDC_PERP: 4,
  BTC_USDC_PERP: 6,
};
function transformData(latestPrices: any, decimal: any) {
  const res = [];
  for (const [symbol, priceStr] of Object.entries(latestPrices)) {
    const asset = symbol.split("_")[0];
    const dec = decimal[symbol] || 6;
    const price = Math.floor(
      parseFloat(priceStr as string) * Math.pow(10, dec),
    );
    res.push({
      asset: asset,
      price: price,
      decimal: dec,
    });
  }
  return res;
}

async function connectRedis() {
  await publisher.connect();
  console.log("Redis Connected");

  const httpServer = createServer();
  const io = new Server(httpServer, {
    cors: {
      origin: "*",
      methods: ["GET", "POST"],
    },
  });
  const latestPrices: any = {};

  io.on("connection", async (socket) => {
    console.log("Client connected");
    socket.on("subscribe", () => {
      console.log("Subscribed");
    });
  });

  httpServer.listen(PORT, () => {
    console.log(`Socket.IO server running on port ${PORT}`);
  });

  const subscribeToBackpack = async () => {
    const ws = new WebSocket("wss://ws.backpack.exchange/");

    ws.onopen = () => {
      console.log("Connected To Websocket");
      ws.send(JSON.stringify(payload));
    };

    ws.onmessage = async (event: any) => {
      try {
        const response = JSON.parse(event.data as string);
        const marketData = response?.data;
        if (marketData) {
          const symbol = marketData.s;
          const price = marketData.a;
          if (latestPrices[symbol] !== price) {
            latestPrices[symbol] = price;
            const transformedData = transformData(latestPrices, decimal);
            console.log(transformedData);
            for (const trade of transformedData) {
              await publisher.xAdd("price-updates-stream", "*", {
                asset: trade.asset ?? "",
                price: trade.price.toString(),
                decimal: trade.decimal.toString(),
                timestamp: Date.now().toString(),
              });
              io.emit("priceUpdate", trade);
            }
          }
        }
      } catch (e) {
        console.error("Failed to parse message", e);
      }
    };

    ws.onclose = () => {
      console.log("Disconnected");
    };

    ws.onerror = (error: any) => {
      console.error("WebSocket error:", error);
    };
  };

  subscribeToBackpack();
}

connectRedis();
