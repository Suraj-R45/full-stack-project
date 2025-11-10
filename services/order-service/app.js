import express from "express";
import mongoose from "mongoose";
import { Kafka } from "kafkajs";
import cors from "cors";

// Initialize app
const app = express();
app.use(cors());
app.use(express.json());

// MongoDB connection
await mongoose.connect("mongodb://localhost:27017/ecommerce");

// Define Order schema
const OrderSchema = new mongoose.Schema({
  orderId: { type: String, unique: true },
  items: [String],
  amount: Number,
  status: String,
  events: [Object],
});

const Order = mongoose.model("Order", OrderSchema);

// Kafka setup
const kafka = new Kafka({ clientId: "order-service", brokers: ["host.docker.internal:9092"] });
const producer = kafka.producer();

// Create a new order (POST /order)
app.post("/order", async (req, res) => {
  const { orderId, items, amount } = req.body;

  try {
    // Idempotency: if already exists, skip
    const existing = await Order.findOne({ orderId });
    if (existing) return res.status(400).json({ message: "Order already exists" });

    // Save to DB
    const order = await Order.create({
      orderId,
      items,
      amount,
      status: "CREATED",
      events: [{ type: "ORDER_CREATED", timestamp: new Date() }],
    });

    // Publish event to Kafka
    await producer.send({
      topic: "order_created",
      messages: [{ key: orderId, value: JSON.stringify({ orderId, items, amount }) }],
    });

    res.json({ message: "✅ Order created", order });
  } catch (error) {
    console.error("Error:", error);
    res.status(500).json({ message: "❌ Failed to create order", error: error.message });
  }
});

// Get all orders (GET /orders)
app.get("/orders", async (req, res) => {
  const orders = await Order.find();
  res.json(orders);
});

// Get a specific order by orderId (GET /orders/:orderId)
app.get("/orders/:orderId", async (req, res) => {
  const { orderId } = req.params;
  try {
    const order = await Order.findOne({ orderId });
    if (!order) return res.status(404).json({ message: "Order not found" });
    res.json(order);
  } catch (error) {
    console.error("Error fetching order:", error);
    res.status(500).json({ message: "Failed to fetch order", error: error.message });
  }
});

app.listen(4000, () => console.log("🛒 Order Service running on port 4000"));
