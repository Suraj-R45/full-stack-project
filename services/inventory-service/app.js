import express from "express";
import mongoose from "mongoose";
import { Kafka } from "kafkajs";

const app = express();
app.use(express.json());

// Connect to MongoDB
await mongoose.connect("mongodb://localhost:27017/ecommerce");


// Define Order model (same schema as in order-service)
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

// Kafka setup
const kafka = new Kafka({ clientId: "inventory-service", brokers: ["localhost:9092"] });
const consumer = kafka.consumer({ groupId: "inventory-group" });
const producer = kafka.producer();

await consumer.connect();
await producer.connect();

// Subscribe to order_created topic
await consumer.subscribe({ topic: "order_created", fromBeginning: true });

await consumer.run({
  eachMessage: async ({ topic, partition, message }) => {
    const { orderId, items } = JSON.parse(message.value.toString());
    console.log(`📦 Processing inventory for order: ${orderId}`);

    try {
      // Update order status in DB
      const order = await Order.findOneAndUpdate(
        { orderId },
        {
          $set: { status: "INVENTORY_RESERVED" },
          $push: { events: { type: "INVENTORY_RESERVED", timestamp: new Date() } },
        },
        { new: true }
      );

      // Publish inventory_reserved event
      await producer.send({
        topic: "inventory_reserved",
        messages: [{ key: orderId, value: JSON.stringify({ orderId }) }],
      });

      console.log(`✅ Inventory reserved for order: ${orderId}`);
    } catch (error) {
      console.error("❌ Inventory service error:", error);
    }
  },
});

app.listen(4001, () => console.log("📦 Inventory Service running on port 4001"));
