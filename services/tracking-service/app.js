import express from "express";
import mongoose from "mongoose";
import cors from "cors";

const app = express();
app.use(cors());
app.use(express.json());

// MongoDB connection
await mongoose.connect("mongodb://localhost:27017/ecommerce", {
  useNewUrlParser: true,
  useUnifiedTopology: true,
});

// Order model
const Order = mongoose.model(
  "Order",
  new mongoose.Schema({
    orderId: String,
    items: [String],
    amount: Number,
    status: String,
    events: [Object],
  })
);

// Get all orders
app.get("/orders", async (req, res) => {
  const orders = await Order.find().sort({ _id: -1 });
  res.json(orders);
});

// Get order by ID
app.get("/orders/:id", async (req, res) => {
  const order = await Order.findOne({ orderId: req.params.id });
  if (!order) return res.status(404).json({ error: "Order not found" });
  res.json(order);
});

app.listen(4004, () => console.log("📊 Tracking API running on port 4004"));
